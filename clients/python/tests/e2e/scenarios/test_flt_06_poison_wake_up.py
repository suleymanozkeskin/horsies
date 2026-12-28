# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-06: a wake-up that kills its own child process until the crash limit quarantines its run."""

from __future__ import annotations

from collections import Counter
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, describe_run, wait_for_end
from tests.e2e.scenarios.mix import start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import WAKE_UP_CRASH_LIMIT, Mode
from tests.e2e.scenarios.programs.poison_wake_up import (
    NEIGHBOUR_GATE,
    NEIGHBOUR_LABEL,
    POISON_LABEL,
    Done,
    Label,
    Program,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC, Mode.SHARED_THREAD)]
SIGKILL_NUMBER: Final = 9
"""The signal number that `ChildProcessExitKind.OS_SIGNAL` carries for a child that killed itself with SIGKILL."""
CERTAIN_CULPRIT: Final = perennial.WakeUpEndCode.CRASHED_ALONE_IN_FRESH_CHILD_PROCESS
"""A wake-up whose child process died with this wake-up alone in it: the run is the culprit, and it is counted."""
SHARED_CHILD_LOSS: Final = perennial.WakeUpEndCode.LOST_WITH_SHARED_CHILD_PROCESS
"""A wake-up whose shared child process died with other occupants: it is not the culprit and is not counted."""
REUSED_CHILD_LOSS: Final = perennial.WakeUpEndCode.LOST_IN_REUSED_CHILD_PROCESS
"""A wake-up lost in a reused child process that held only it: not blamed; the next wake-up runs alone in a fresh child."""
UNCERTAIN_ENDS: Final = frozenset({SHARED_CHILD_LOSS, REUSED_CHILD_LOSS})


async def quarantine_of(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> perennial.Quarantine | None:
    state = await app.state(run)
    # guarantee: D60p
    assert isinstance(state, perennial.Found), state
    held = state.value.state
    return held.quarantine if isinstance(held, perennial.WorkflowRunQuarantined) else None


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_06_a_wake_up_that_kills_its_child_is_quarantined_at_the_crash_limit_and_spares_its_neighbour(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.poison_wake_up:app_{mode.value}'
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        feed_start = await watch_feed(app, 'flt06')
        neighbour = await start_run(app, prog.neighbour, Label(label=NEIGHBOUR_LABEL))
        await wait_body_starts(scenario.url, 'neighbour', NEIGHBOUR_LABEL, 1)  # its wake-up stands in its child process
        poison = await start_run(app, prog.poison, Label(label=POISON_LABEL))

        async def quarantined() -> perennial.Quarantine | None:
            return await quarantine_of(app, poison)

        held = await wait_until(quarantined, bound=STEP_BOUND, what='the poison run quarantined')
        # guarantee: G19
        assert held.reason is perennial.QuarantineReason.WAKE_UP_CRASH_LIMIT_REACHED, held

        # crash_traceable: the limit counts the wake-ups that were certain culprits; each names this worker and SIGKILL.
        poison_events = await inv.history(app, poison)
        wake_ups = inv.events_of(poison_events, perennial.WakeUpEndedEvent)
        ends = [w.ended_how for w in wake_ups]
        counted = Counter(ends)
        # guarantee: R14
        assert counted[CERTAIN_CULPRIT] == WAKE_UP_CRASH_LIMIT, f'wake-up ends {ends}'
        # guarantee: D58p
        assert set(ends) <= {CERTAIN_CULPRIT, *UNCERTAIN_ENDS}, f'wake-up ends {ends}'
        for earlier, later in zip(ends, ends[1:], strict=False):
            assert earlier not in UNCERTAIN_ENDS or later is CERTAIN_CULPRIT, (
                f'the wake-up after an uncertain loss does not run alone in a fresh child: {ends}'
            )
        assert ends[-1] is CERTAIN_CULPRIT, f'the last wake-up before the quarantine is not a certain culprit: {ends}'
        for wake_up in wake_ups:
            assert wake_up.worker == worker_id and wake_up.exit_kind is perennial.ChildProcessExitKind.OS_SIGNAL, wake_up
            assert wake_up.exit_value == SIGKILL_NUMBER, wake_up
        incidents = [e for e in await feed_since(app, 'flt06', feed_start) if isinstance(e, perennial.ChildProcessIncidentEvent)]
        for incident in incidents:
            assert perennial.ChildProcessIncidentId.parse(incident.incident_id.to_text()) == perennial.Ok(incident.incident_id)
        suspected = [
            (e.worker, e.execution, e.exit_value, sorted(run.to_text() for group in e.suspects for run in group.runs))
            for e in incidents
            if not isinstance(e.suspects, perennial.DroppedByRetention)
        ]
        # An incident is the death of a shared child process with two or more occupants and no certain culprit. Here that is
        # the first crash on a shared seat, with the neighbour in the same child; after it the poison wake-up runs alone.
        both = sorted([poison.id.to_text(), neighbour.id.to_text()])
        shared_kind = perennial.ExecutionKind(mode.value.upper())
        expected = [] if mode is Mode.ISOLATED else [(worker_id, shared_kind, SIGKILL_NUMBER, both)]
        # guarantee: E11p
        assert suspected == expected, f'feed child process incidents: {incidents}'
        quarantines = inv.events_of(poison_events, perennial.WorkflowRunQuarantinedEvent)
        assert [(q.reason, q.quarantine_id) for q in quarantines] == [(held.reason, held.id)], quarantines
        # On an isolated seat the child process is the wake-up's own, so no end is an uncertain loss.
        if mode is Mode.ISOLATED:
            assert not (set(ends) & UNCERTAIN_ENDS), f'wake-up ends {ends}'
        assert worker.alive(), 'the worker died with the poison child process'

        # The neighbour: not blamed, not quarantined; its wake-up lost with the shared child (if it shared one) reads
        # LOST_WITH_SHARED_CHILD_PROCESS; it finishes once its gate opens.
        assert await quarantine_of(app, neighbour) is None, 'the neighbour was quarantined'
        neighbour_events = await inv.history(app, neighbour)
        neighbour_ends = [w.ended_how for w in inv.events_of(neighbour_events, perennial.WakeUpEndedEvent)]
        match mode:
            case Mode.ISOLATED:
                assert SHARED_CHILD_LOSS not in neighbour_ends, f'an isolated neighbour lost a wake-up: {neighbour_ends}'
                assert len(ledger.body_starts(scenario.url, 'neighbour')) == 1
                assert neighbour_ends.count(perennial.WakeUpEndCode.WORKER_LOST) == 0
            case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                assert neighbour_ends.count(SHARED_CHILD_LOSS) == 1, f'the neighbour shared the poison child: {neighbour_ends}'
        assert CERTAIN_CULPRIT not in neighbour_ends, f'the neighbour was blamed: {neighbour_ends}'
        expected_neighbour_starts = 1 if mode is Mode.ISOLATED else 2
        await wait_body_starts(scenario.url, 'neighbour', NEIGHBOUR_LABEL, expected_neighbour_starts)
        ledger.open_gate(scenario.url, NEIGHBOUR_GATE)
        neighbour_end = await wait_for_end(app, neighbour, bound=STEP_BOUND)
        assert neighbour_end == perennial.Completed(Done(label=NEIGHBOUR_LABEL)), (
            f'{neighbour_end}: {await describe_run(app, neighbour)}'
        )
        await inv.check_workflow_end(app, neighbour, perennial.RunEndKind.COMPLETED, neighbour_end)

        # The operator cancels the quarantined poison run: it ends cancelled by the operator.
        cancelled = await app.cancel(
            poison, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='flt06: cancel the poison run'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        poison_end = await wait_for_end(app, poison, bound=STEP_BOUND)

        def cancelled_by_operator(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
            return (
                isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.Cancelled)
                and outcome.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR
            )

        assert cancelled_by_operator(poison_end), f'{poison_end}: {await describe_run(app, poison)}'
        await inv.check_end_reads(app, poison, perennial.RunEndKind.CANCELLED, cancelled_by_operator, subject='poison')
        causes = await inv.state_causes(app, poison)
        assert perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL in causes, causes
        # The cancel, the end of the run and the later records leave each record of the crashed wake-ups as it was read.
        final_wake_ups = inv.events_of(await inv.history(app, poison), perennial.WakeUpEndedEvent)
        # guarantee: D58p
        assert final_wake_ups[: len(wake_ups)] == wake_ups, (wake_ups, final_wake_ups)

        # effects_once, bodies_bounded: the poison step applied nothing and started once per crashed wake-up; the
        # neighbour applied its inline effect and its queued step once each.
        inv.check_effects_once(scenario.url, {'neighbour': {NEIGHBOUR_LABEL}, 'finish': {NEIGHBOUR_LABEL}})
        inv.check_body_starts(scenario.url, {('neighbour', NEIGHBOUR_LABEL): expected_neighbour_starts, ('finish', NEIGHBOUR_LABEL): 1, ('poison', POISON_LABEL): len(wake_ups)})
        poison_starts = [s for s in ledger.body_starts(scenario.url, 'poison') if s.key == POISON_LABEL]
        assert len(poison_starts) == len(wake_ups), f'{len(poison_starts)} poison starts, {len(wake_ups)} crashed wake-ups'
        await inv.check_no_stuck_run(app)
        await check_fresh_app_reads(
            prog.definitions, scenario.url, [(neighbour, neighbour_end), (poison, poison_end)]
        )
