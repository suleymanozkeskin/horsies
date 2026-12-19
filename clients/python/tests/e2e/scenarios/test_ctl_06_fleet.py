# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-06: a fleet supervisor. A durable function starts three durable members and commands them through
recorded calls (pause, signal, resume, request an end, read a state, read a published value, cancel); the worker is
killed while its inline step stands between two commands. Each command is applied once, and the steps read shows the
recorded step of every call."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND, check_fresh_app_reads, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_f import STEP_BOUND, child_ref, start_workflow, wait_body_started, wait_state
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.fleet import MEMBER_STEP_NUMBERS, Supervised, Wake, locator_name, program
from tests.e2e.scenarios.programs.gated import Done, Label

MODE_PARAMS: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
LABEL: Final = 'S1'
SWEEPER: Final = f'{LABEL}:sweeper'
LISTENER: Final = f'{LABEL}:listener'
IDLER: Final = f'{LABEL}:idler'

# The specification of CTL-06: the steps of the supervisor, in order, by call (the signal call is absent when the
# caller sends the signal).
# The recorded signal of the supervisor mints its request id with `ctx.new_id`, a recorded value step before the
# signal.
STEP_KINDS_AFTER_THE_STARTS: Final = [
    horsies.StepKind.RECORDED_COMMAND,  # pause the sweeper
    horsies.StepKind.RECORDED_VALUE,  # ctx.new_id, the request id of the signal (only when the supervisor signals)
    horsies.StepKind.SIGNAL,  # signal the listener (only when the supervisor signals)
    horsies.StepKind.INLINE_TASK,  # the checkpoint (a TASK step when the checkpoint is queued)
    horsies.StepKind.RECORDED_COMMAND,  # resume the sweeper
    horsies.StepKind.RECORDED_COMMAND,  # request the end of the idler
    horsies.StepKind.RECORDED_READ,  # the state of the sweeper
    horsies.StepKind.RECORDED_READ,  # the published value of the listener
    horsies.StepKind.RECORDED_COMMAND,  # cancel the listener
]


SIGNAL_REQUEST_ID_STEPS: Final = frozenset({horsies.StepKind.RECORDED_VALUE, horsies.StepKind.SIGNAL})


def expected_step_kinds(*, supervisor_signals: bool, inline_checkpoint: bool) -> list[horsies.StepKind]:
    after = [
        k for k in STEP_KINDS_AFTER_THE_STARTS if supervisor_signals or k not in SIGNAL_REQUEST_ID_STEPS
    ]
    if not inline_checkpoint:
        after = [horsies.StepKind.TASK if k is horsies.StepKind.INLINE_TASK else k for k in after]
    return [horsies.StepKind.START] * 3 + after


async def check_cancelled_by_reads(app: horsies.AsyncHorsies, listener: Any, cause: horsies.CancelCause) -> None:
    """outcome_everywhere for a run that the supervisor commanded, by the reads that do not need its history: `app.wait`
    and `app.state`."""
    waited = await app.wait(listener, max_wait=timedelta(0))
    assert isinstance(waited, horsies.NotCompleted) and isinstance(waited.reason, horsies.Cancelled), waited
    assert waited.reason.code is cause, waited
    state = await app.state(listener)
    assert isinstance(state, horsies.Found), state
    assert state.value.state == horsies.RunEnded(end=horsies.RunEndKind.CANCELLED), state


async def count_events(app: horsies.AsyncHorsies, run: Any, kind: type) -> int:
    return len(inv.events_of(await inv.history(app, run), kind))


async def wait_for_checkpoint(app: horsies.AsyncHorsies, url: str, root: Any) -> None:
    """Wait until the inline step stands at its gate; a supervisor that ends first fails the wait at once."""

    async def read() -> bool | None:
        if any(s.key == LABEL for s in ledger.body_starts(url, 'checkpoint')):
            return True
        outcome = await app.wait(root, max_wait=timedelta(0))
        if not isinstance(outcome, horsies.StillOpen):
            raise AssertionError(f'the supervisor ended before its checkpoint: {outcome}')
        return None

    await wait_until(read, bound=STEP_BOUND, what='the checkpoint standing at its gate')


async def run_fleet(scenario: Scenario, mode: Mode, *, supervisor_signals: bool, inline_checkpoint: bool) -> None:
    prog = program(mode, supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint)
    name = locator_name(mode, supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint)
    locator = f'tests.e2e.scenarios.programs.fleet:{name}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        url = scenario.url
        root = await start_workflow(app, prog.supervisor, Label(label=LABEL))
        # The supervisor stands in its inline step, after its pause and its signal; the listener holds its step.
        sweeper = await child_ref(app, root, MEMBER_STEP_NUMBERS['sweeper'], prog.sweeper)
        listener = await child_ref(app, root, MEMBER_STEP_NUMBERS['listener'], prog.listener)
        idler = await child_ref(app, root, MEMBER_STEP_NUMBERS['idler'], prog.idler)
        if not supervisor_signals:
            sent = await app.signal(listener, Wake(note='caller'))
            assert isinstance(sent, horsies.Signaled), sent
        await wait_for_checkpoint(app, url, root)
        await wait_body_started(url, 'hold', {LISTENER}, what='the listener step standing at its gate')
        await wait_state(app, sweeper, horsies.WorkflowRunPaused(pause_reason=horsies.PauseReason.RUN), 'the sweeper paused by the supervisor')
        assert not any(s.key == SWEEPER for s in ledger.body_starts(url, 'tidy')), 'tidy started while paused'

        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        await wait_for_starts(app, root, url, 'checkpoint', LABEL, 2)
        await wait_for_starts(app, root, url, 'hold', LISTENER, 2)
        ledger.open_gate(url, f'checkpoint:{LABEL}')

        end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
        assert isinstance(end, horsies.Completed) and isinstance(end.value, Supervised), end
        supervised = end.value
        assert (supervised.label, supervised.listener_status) == (LABEL, 'woken'), supervised
        assert supervised.pause_result == 'APPLIED', supervised
        assert supervised.signal_result == ('SIGNALED' if supervisor_signals else 'ABSENT'), supervised
        assert supervised.resume_result == 'APPLIED', supervised
        assert supervised.end_request_result == 'END_REQUEST_RECORDED', supervised
        assert supervised.sweeper_state in {'OPEN ACTIVE', 'OPEN ENDING', 'ENDED COMPLETED'}, supervised
        assert supervised.cancel_result == 'APPLIED', supervised
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)
        swept = await wait_for_end(app, sweeper, bound=RECOVERY_BOUND)
        assert swept == horsies.Completed(Done(stage='tidy', label=SWEEPER)), swept
        await inv.check_workflow_end(app, sweeper, horsies.RunEndKind.COMPLETED, swept)
        listener_waited = await wait_for_end(app, listener, bound=RECOVERY_BOUND)
        await check_cancelled_by_reads(app, listener, horsies.CancelCause.CANCELLED_BY_RUN)
        listener_causes = await inv.state_causes(app, listener)
        assert listener_causes.count(horsies.StateChangeCause.ENDING_BY_RUN_CANCEL) == 1, f'listener: {listener_causes}'
        listener_accepted = inv.events_of(await inv.history(app, listener), horsies.SignalAcceptedEvent)
        assert len(listener_accepted) == 1 and listener_accepted[0].delivery in (
            horsies.SignalDelivery.DELIVERED, horsies.SignalDelivery.BUFFERED,
        ), listener_accepted
        await inv.check_signals_once(app, listener, [(listener_accepted[0].delivery, inv.SignalResolution.CONSUMED)])
        ledger.open_gate(url, f'hold:{LISTENER}')
        idler_waited = await wait_for_end(app, idler, bound=RECOVERY_BOUND)
        await check_cancelled_by_reads(app, idler, horsies.CancelCause.END_WINDOW_PASSED)
        idler_causes = await inv.state_causes(app, idler)
        assert idler_causes.count(horsies.StateChangeCause.ENDING_BY_END_WINDOW) == 1, f'idler: {idler_causes}'
        assert len(inv.events_of(await inv.history(app, idler), horsies.EndRequestedEvent)) == 1, 'the end request was recorded twice'

        # Each command appears once in the history of its target, with the cause of a command of a run.
        sweeper_causes = await inv.state_causes(app, sweeper)
        wanted = [horsies.StateChangeCause.PAUSED_BY_RUN, horsies.StateChangeCause.RESUMED_BY_RUN]
        assert [c for c in sweeper_causes if c in wanted] == wanted, f'sweeper: {sweeper_causes}'
        assert await count_events(app, sweeper, horsies.CommandAppliedEvent) == 0, 'a command that changed state'

        # The steps read of the supervisor: one step of each recorded kind, all ended; the read decodes every step.
        facts = await inv.steps(app, root)
        expected_kinds = expected_step_kinds(supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint)
        assert [f.kind for f in facts] == expected_kinds, [(f.number, f.kind.value) for f in facts]
        assert [f.number for f in facts] == list(range(1, len(expected_kinds) + 1))
        for step in facts:
            assert isinstance(step, horsies.StepEnded) and step.end is horsies.RunEndKind.COMPLETED, step

        # crash_traceable: the wake-up that held the inline step was lost with the killed worker; the held step of the
        # listener lost its attempt once and was retried.
        lost = [
            e for e in inv.events_of(await inv.history(app, root), horsies.WakeUpEndedEvent)
            if e.ended_how is horsies.WakeUpEndCode.WORKER_LOST
        ]
        assert len(lost) == 1, f'the supervisor lost {len(lost)} wake-ups, expected 1: {lost}'
        await inv.check_lost_wake_ups(app, root, killed_worker, require_loss=True)
        hold_step = next(s for s in await inv.steps(app, listener) if s.kind is horsies.StepKind.TASK)
        hold_run = prog.hold.ref(hold_step.run.run)
        attempts = await inv.attempts(app, hold_run)
        assert len(attempts) == 2, attempts
        assert inv.check_lost_then_retried(
            attempts, worker=killed_worker, subject='hold', last_completed=False
        ) == 1
        tidy_step = next(s for s in await inv.steps(app, sweeper) if s.kind is horsies.StepKind.TASK)
        tidy_read = await app.step(sweeper, tidy_step.number, prog.tidy)
        assert isinstance(tidy_read, horsies.Found) and isinstance(tidy_read.value.facts.run, horsies.StepHasRun)
        tidy_run = prog.tidy.ref(tidy_read.value.facts.run.run)
        checkpoint_steps = [
            s for s in await inv.steps(app, root)
            if s.kind in (horsies.StepKind.INLINE_TASK, horsies.StepKind.TASK)
        ]
        assert len(checkpoint_steps) == 1, checkpoint_steps
        checkpoint_read = await app.step(root, checkpoint_steps[0].number, prog.checkpoint)
        assert isinstance(checkpoint_read, horsies.Found) and isinstance(checkpoint_read.value.facts.run, horsies.StepHasRun)
        checkpoint_run = prog.checkpoint.ref(checkpoint_read.value.facts.run.run)
        task_origins = {
            ('tidy', SWEEPER): (tidy_run, horsies.SentByRun(run=sweeper.id, step=tidy_step.number)),
            ('checkpoint', LABEL): (
                checkpoint_run,
                horsies.SentByRun(run=root.id, step=checkpoint_steps[0].number),
            ),
            ('hold', LISTENER): (
                hold_run,
                horsies.SentByRun(run=listener.id, step=hold_step.number),
            ),
        }
        for (body, key), (run, origin) in task_origins.items():
            await inv.check_origin(app, run, origin)

        # effects_once, bodies_bounded, no_overlap, lineage, outcome_everywhere on a fresh app, no_stuck_run.
        inv.check_effects_once(url, {'tidy': {SWEEPER}, 'checkpoint': {LABEL}})
        inv.check_body_starts(url, {('tidy', SWEEPER): 1, ('checkpoint', LABEL): 2, ('hold', LISTENER): 2})
        inv.check_tokens_grow(
            url, 'hold', attempts_by_key={LISTENER: tuple(attempts)},
        )
        inv.check_tokens_grow(
            url, 'checkpoint', attempts_by_key={LABEL: await inv.attempts(app, checkpoint_run)},
        )
        await inv.check_origin(app, root, horsies.SentByCaller())
        for role, member in (('sweeper', sweeper), ('listener', listener), ('idler', idler)):
            await inv.check_origin(app, member, horsies.SentByRun(run=root.id, step=MEMBER_STEP_NUMBERS[role]))
        await check_fresh_app_reads(
            prog.definitions, url,
            [(root, end), (sweeper, swept), (listener, listener_waited), (idler, idler_waited)],
        )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill(
    scenario: Scenario, mode: Mode
) -> None:
    """The caller signals the listener and the checkpoint is a queued step; every other call of the scenario is a
    recorded call of the supervisor, and the worker is killed while the checkpoint attempt stands at its gate."""
    await run_fleet(scenario, mode, supervisor_signals=False, inline_checkpoint=False)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_ctl_06_bug_the_supervisor_signals_the_listener_through_a_recorded_call(
    scenario: Scenario, mode: Mode
) -> None:
    """The supervisor itself signals the listener (a recorded call) before the kill."""
    await run_fleet(scenario, mode, supervisor_signals=True, inline_checkpoint=False)


BUG_INLINE_CHECKPOINT_ATTEMPT_ORDER: Final = (
    'BUG: the inline step checkpoint, whose attempt 1 was lost with the killed worker, has attempt 2 claimed before '
    'attempt 1 ended: the end of a lost inline step attempt is written after the wake-up that retries it claimed the '
    'retry. invariants.check_attempt_sequence (no_overlap, README rule 5) rejects it. Smallest reproduction: this '
    'test (a worker killed while an inline checkpoint step that retries on the loss codes stands at its gate).'
)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
@pytest.mark.xfail(strict=True, reason=BUG_INLINE_CHECKPOINT_ATTEMPT_ORDER)
async def test_ctl_06_bug_the_worker_dies_while_the_checkpoint_is_an_inline_step(scenario: Scenario, mode: Mode) -> None:
    """The scenario as stated: the checkpoint is an inline step that stands at its gate when the worker is killed."""
    await run_fleet(scenario, mode, supervisor_signals=False, inline_checkpoint=True)


async def wait_for_starts(app: horsies.AsyncHorsies, root: Any, url: str, body: str, key: str, count: int) -> None:
    """Wait until `body` started `count` times for `key`; a supervisor that ends first fails the wait at once."""

    async def read() -> bool | None:
        if len([s for s in ledger.body_starts(url, body) if s.key == key]) >= count:
            return True
        outcome = await app.wait(root, max_wait=timedelta(0))
        if not isinstance(outcome, horsies.StillOpen):
            raise AssertionError(f'the supervisor ended before {count} starts of {body} {key}: {outcome}')
        return None

    await wait_until(read, bound=RECOVERY_BOUND, what=f'{count} starts of {body} {key}')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_06_bug_the_history_of_a_run_that_another_run_commanded_is_readable(scenario: Scenario) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode, supervisor_signals=False, inline_checkpoint=False)
    name = locator_name(mode, supervisor_signals=False, inline_checkpoint=False)
    scenario.workers.start(f'tests.e2e.scenarios.programs.fleet:{name}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        root = await start_workflow(app, prog.supervisor, Label(label=LABEL))
        listener = await child_ref(app, root, MEMBER_STEP_NUMBERS['listener'], prog.listener)
        idler = await child_ref(app, root, MEMBER_STEP_NUMBERS['idler'], prog.idler)
        sent = await app.signal(listener, Wake(note='caller'))
        assert isinstance(sent, horsies.Signaled), sent
        await wait_for_checkpoint(app, url, root)
        ledger.open_gate(url, f'checkpoint:{LABEL}')
        await wait_for_end(app, root, bound=RECOVERY_BOUND)
        await wait_for_end(app, listener, bound=RECOVERY_BOUND)
        await wait_for_end(app, idler, bound=RECOVERY_BOUND)
        ledger.open_gate(url, f'hold:{LISTENER}')
        causes = await inv.state_causes(app, listener)
        assert causes.count(horsies.StateChangeCause.ENDING_BY_RUN_CANCEL) == 1, f'listener: {causes}'
        assert await count_events(app, listener, horsies.SignalAcceptedEvent) == 1
        assert await count_events(app, listener, horsies.SignalConsumedEvent) == 1
        assert await count_events(app, idler, horsies.EndRequestedEvent) == 1, 'the end request was recorded twice'
        assert (await inv.state_causes(app, idler)).count(horsies.StateChangeCause.ENDING_BY_END_WINDOW) == 1
