# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-04 (composition): account settlement. A durable parent starts durable and graph children that end every
way, a worker is killed while some run and some wait, and the parent reads each end typed."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    check_fresh_app_reads,
    live_worker_id,
    suspended_in_step_of_kind,
)
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, known_worker_panic, wait_body_keys
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import gate_name
from tests.e2e.scenarios.programs.settlement import (
    ACCOUNTS,
    BATCH_ID,
    FROZEN_REASON,
    LEDGERS,
    AccountFrozen,
    Accounts,
    Program,
    Settlement,
    program,
)

MODES: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
END_BOUND: Final = RECOVERY_BOUND + timedelta(seconds=60)
"""From the kill to the end of the parent: recovery, the retry of the step of a1, the end of the late children."""

# The specification of CMP-04: how each child ends (end kind, text of the end), written out from the scenario.
SPEC: Final = {
    'a1': (horsies.RunEndKind.COMPLETED, 'COMPLETED'),
    'a2': (horsies.RunEndKind.FAILED, f'DECLARED ACCOUNT_FROZEN {FROZEN_REASON}'),
    'a3': (horsies.RunEndKind.FAILED, 'FAILED FAILED_OUTCOME_RETURNED'),
    'a4': (horsies.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'a5': (horsies.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
    'l1': (horsies.RunEndKind.FAILED, 'FAILED FAILED_BY_OPERATOR'),
    'l2': (horsies.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'l3': (horsies.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
}
SPEC_SETTLEMENT: Final = Settlement(batch_id=BATCH_ID, ends=tuple((name, SPEC[name][1]) for name in (*ACCOUNTS, *LEDGERS)))
CHILD_STEP: Final = {name: number for number, name in enumerate((*ACCOUNTS, *LEDGERS), start=1)}
"""The step number of each child in the parent: the eight children start in this order."""


def end_text(outcome: object) -> str:
    """The text of a child outcome as a reader of `app.wait` states it: kind and exact code."""
    match outcome:
        case horsies.Completed():
            return 'COMPLETED'
        case AccountFrozen(reason=reason):
            return f'DECLARED ACCOUNT_FROZEN {reason}'
        case horsies.NotCompleted(horsies.SystemFailure() as reason):
            return f'FAILED {reason.code.value}'
        case horsies.NotCompleted(horsies.Cancelled() as reason):
            return f'CANCELLED {reason.code.value}'
        case horsies.NotCompleted(horsies.DeadlinePassed() as reason):
            return f'DEADLINE_PASSED {reason.code.value}'
        case _:
            raise AssertionError(f'an outcome that no child of the settlement has: {outcome!r}')


def definition_of(prog: Program, child: str) -> Any:
    return prog.settle_account if child in ACCOUNTS else prog.ledger_check


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill(
    scenario: Scenario, mode: Mode
) -> None:
    with known_worker_panic(scenario.workers):
        await run_settlement(scenario, mode)


async def run_settlement(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.settlement:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.settle_accounts, Accounts(batch_id=BATCH_ID)))
        assert isinstance(started, horsies.Started), started
        root = started.run
        children: dict[str, Any] = {}
        for name in (*ACCOUNTS, *LEDGERS):
            children[name] = await child_run(
                app, root, CHILD_STEP[name], definition_of(prog, name), what=f'the run of child {name}'
            )

        # Deterministic kill place: the step of a1 and the nodes of l1 and l2 stand at their gates, a4 waits for its
        # signal, the parent waits for all eight children.
        await wait_body_keys(scenario.url, 'settle', {'a1'})
        await wait_body_keys(scenario.url, 'ledger', {'l1', 'l2'})

        async def waiting() -> bool | None:
            if not await suspended_in_step_of_kind(app, children['a4'], horsies.StepKind.WAIT_FOR_FIRST):
                return None
            return True if await suspended_in_step_of_kind(app, root, horsies.StepKind.WAIT_FOR_ALL) else None

        await wait_until(waiting, bound=STEP_BOUND, what='a4 waiting for its signal and the parent waiting for the children')
        first.kill_tree()

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        for name, call in (('a4', 'cancel'), ('l1', 'fail'), ('l2', 'cancel')):
            command = app.fail if call == 'fail' else app.cancel
            applied = await command(
                children[name], running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason=f'settlement: {call} {name}'
            )
            assert isinstance(applied, horsies.Applied), f'{call} {name}: {applied}'
        # The late children end by their deadline (shorter than the recovery); only then does a1 get its gate.
        for name in ('a5', 'l3'):
            late = await app.wait(children[name], max_wait=END_BOUND)
            assert end_text(late) == SPEC[name][1], f'{name}: {late}'
        ledger.open_gate(scenario.url, gate_name('settle', 'a1'))
        end = await app.wait(root, max_wait=END_BOUND)
        assert end == horsies.Completed(SPEC_SETTLEMENT), end

        # outcome_everywhere: each child's wait, state, end event, the parent's step and the entry that the record step
        # received all read the spec.
        outcomes: list[tuple[Any, object]] = [(root, end)]
        for name, child in children.items():
            kind, text = SPEC[name]
            waited = await app.wait(child, max_wait=timedelta(0))
            assert end_text(waited) == text, f'{name}: wait read {waited}'
            state = await app.state(child)
            assert isinstance(state, horsies.Found) and state.value.state == horsies.RunEnded(end=kind), f'{name}: {state}'
            event = await inv.end_event(app, child)
            assert event.end is kind, f'{name}: end event {event}'
            step = await app.step(root, CHILD_STEP[name], definition_of(prog, name))
            assert isinstance(step, horsies.Found), step
            assert end_text(step.value.outcome) == text, f'{name}: step outcome {step.value.outcome}'
            assert isinstance(step.value.facts, horsies.StepEnded) and step.value.facts.end is kind, f'{name}: {step.value.facts}'
            outcomes.append((child, waited))
        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)

        # The typed declared error carries its data (a2), not a flattened failure.
        frozen = await app.wait(children['a2'], max_wait=timedelta(0))
        assert frozen == AccountFrozen(name='a2', reason=FROZEN_REASON), frozen

        # effects_once and bodies_bounded: a1's step started twice (the kill ended the first attempt), a3's step twice
        # (both attempts raise), the record step once. A ledger node started once or twice: a retry after the kill
        # starts only if the operator or the deadline had not ended the child first.
        inv.check_effects_once(scenario.url, {'settle': {'a1'}, 'settlement': {BATCH_ID}})
        counted = Counter((s.body, s.key) for s in ledger.body_starts(scenario.url))
        expected: dict[tuple[str, str], int] = {('settle', 'a1'): 2, ('flaky', 'a3'): 2, ('settlement', BATCH_ID): 1}
        for name in LEDGERS:
            assert 1 <= counted[('ledger', name)] <= 2, f'ledger {name}: {counted[("ledger", name)]} starts'
            expected[('ledger', name)] = counted[('ledger', name)]
        inv.check_body_starts(scenario.url, expected)
        inv.check_tokens_grow(scenario.url, 'settle')
        inv.check_tokens_grow(scenario.url, 'ledger')

        # history_matches_effects and crash_traceable.
        settle_run = await child_run(app, children['a1'], 1, prog.settle_step, what='the run of the step of a1')
        lost = inv.check_lost_then_retried(await inv.attempts(app, settle_run), worker=killed_worker, subject='a1 step')
        assert lost == 1, f'the step of a1 lost {lost} attempts'
        flaky_run = await child_run(app, children['a3'], 1, prog.flaky_step, what='the run of the step of a3')
        flaky_attempts = await inv.attempts(app, flaky_run)
        assert len(flaky_attempts) == 2, flaky_attempts
        for attempt in flaky_attempts:
            assert isinstance(attempt, horsies.AttemptEnded) and isinstance(attempt.end, horsies.AttemptEndedByHorsies), attempt
            assert attempt.end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, attempt
        for name in LEDGERS:
            node_run = await child_run(app, children[name], 'check', prog.ledger_step, what=f'the run of the node of {name}')
            for attempt in await inv.attempts(app, node_run):
                if isinstance(attempt, horsies.AttemptEnded) and isinstance(attempt.end, horsies.AttemptEndedByHorsies):
                    if attempt.end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER:
                        assert attempt.worker == killed_worker, f'{name}: loss on {attempt.worker}'
        for run in (root, *children.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker)

        # signals_once: no signal was sent; the holding children end without one. Lineage: each child names its step.
        for name in ('a4', 'a5'):
            await inv.check_signals_once(app, children[name], [])
        await inv.check_origin(app, root, horsies.SentByCaller())
        for name, child in children.items():
            await inv.check_origin(app, child, horsies.SentByRun(run=root.id, step=CHILD_STEP[name]))
        await inv.check_no_stuck_run(app)
