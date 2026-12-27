# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-04 (composition): account settlement. A durable parent starts durable and graph children that end every
way, a worker is killed while some run and some wait, and the parent reads each end typed."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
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
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, wait_body_keys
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
    'a1': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
    'a2': (perennial.RunEndKind.FAILED, f'DECLARED ACCOUNT_FROZEN {FROZEN_REASON}'),
    'a3': (perennial.RunEndKind.FAILED, 'FAILED FAILED_OUTCOME_RETURNED'),
    'a4': (perennial.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'a5': (perennial.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
    'l1': (perennial.RunEndKind.FAILED, 'FAILED FAILED_BY_OPERATOR'),
    'l2': (perennial.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'l3': (perennial.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
}
SPEC_SETTLEMENT: Final = Settlement(batch_id=BATCH_ID, ends=tuple((name, SPEC[name][1]) for name in (*ACCOUNTS, *LEDGERS)))
CHILD_STEP: Final = {name: number for number, name in enumerate((*ACCOUNTS, *LEDGERS), start=1)}
"""The step number of each child in the parent: the eight children start in this order."""


def end_text(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The text of a child outcome as a reader of `app.wait` states it: kind and exact code."""
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case AccountFrozen(reason=reason):
            return f'DECLARED ACCOUNT_FROZEN {reason}'
        case perennial.NotCompleted(perennial.BuiltInFailure() as reason):
            return f'FAILED {reason.code.value}'
        case perennial.NotCompleted(perennial.FailedOutcomeReturned() as returned):
            return f'FAILED {returned.code.value}'
        case perennial.NotCompleted(perennial.Cancelled() as reason):
            return f'CANCELLED {reason.code.value}'
        case perennial.NotCompleted(perennial.DeadlinePassed() as reason):
            return f'DEADLINE_PASSED {reason.code.value}'
        case _:
            raise AssertionError(f'an outcome that no child of the settlement has: {outcome!r}')


def definition_of(prog: Program, child: str) -> perennial.AnyWorkflow:
    return prog.settle_account if child in ACCOUNTS else prog.ledger_check


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill(
    scenario: Scenario, mode: Mode
) -> None:
    await run_settlement(scenario, mode)


async def run_settlement(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.settlement:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.settle_accounts, Accounts(batch_id=BATCH_ID)))
        # guarantee: W2
        assert isinstance(started, perennial.Started), started
        root = started.run
        children: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for name in (*ACCOUNTS, *LEDGERS):
            children[name] = await child_run(
                app, root, CHILD_STEP[name], definition_of(prog, name), what=f'the run of child {name}'
            )

        # Deterministic kill place: the step of a1 and the nodes of l1 and l2 stand at their gates, a4 waits for its
        # signal, the parent waits for all eight children.
        await wait_body_keys(scenario.url, 'settle', {'a1'})
        await wait_body_keys(scenario.url, 'ledger', {'l1', 'l2'})

        async def waiting() -> bool | None:
            if not await suspended_in_step_of_kind(app, children['a4'], perennial.StepKind.WAIT_FOR_FIRST):
                return None
            return True if await suspended_in_step_of_kind(app, root, perennial.StepKind.WAIT_FOR_ALL) else None

        await wait_until(waiting, bound=STEP_BOUND, what='a4 waiting for its signal and the parent waiting for the children')
        killed_pids = {p.pid for p in first.descendants()} | {first.pid}
        ledger_at_kill = {s.key: s.pid for s in ledger.body_starts(scenario.url, 'ledger') if s.key in ('l1', 'l2')}
        # guarantee: R48p
        assert set(ledger_at_kill) == {'l1', 'l2'}, f'l1 and l2 must stand at their gates at the kill: {ledger_at_kill}'
        # guarantee: D18p
        assert all(pid in killed_pids for pid in ledger_at_kill.values()), (ledger_at_kill, killed_pids)
        first.kill_tree()

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        for name, call in (('a4', 'cancel'), ('l1', 'fail'), ('l2', 'cancel')):
            command = app.fail if call == 'fail' else app.cancel
            applied = await command(
                children[name], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=f'settlement: {call} {name}'
            )
            # guarantee: W8
            assert isinstance(applied, perennial.Applied), f'{call} {name}: {applied}'
        # The late children end by their deadline (shorter than the recovery); only then does a1 get its gate.
        for name in ('a5', 'l3'):
            late = await app.wait(children[name], max_wait=END_BOUND)
            # guarantee: D13p
            assert end_text(late) == SPEC[name][1], f'{name}: {late}'
        ledger.open_gate(scenario.url, gate_name('settle', 'a1'))
        end = await app.wait(root, max_wait=END_BOUND)
        # guarantee: D57p
        assert end == perennial.Completed(SPEC_SETTLEMENT), end

        # outcome_everywhere: each child's wait, state, end event, the parent's step and the entry that the record step
        # received all read the spec.
        outcomes: list[tuple[Any, object]] = [(root, end)]
        for name, child in children.items():
            kind, text = SPEC[name]
            waited = await app.wait(child, max_wait=timedelta(0))
            # guarantee: R52p
            assert end_text(waited) == text, f'{name}: wait read {waited}'
            state = await app.state(child)
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=kind), f'{name}: {state}'
            event = await inv.end_event(app, child)
            assert event.end is kind, f'{name}: end event {event}'
            step = await app.step(root, CHILD_STEP[name], definition_of(prog, name))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
            assert isinstance(step, perennial.Found), step
            assert end_text(step.value.outcome) == text, f'{name}: step outcome {step.value.outcome}'
            assert isinstance(step.value.facts, perennial.StepEnded) and step.value.facts.end is kind, f'{name}: {step.value.facts}'
            outcomes.append((child, waited))
        await check_fresh_app_reads(prog.definitions, scenario.url, outcomes)
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        # The typed declared error carries its data (a2), not a flattened failure.
        frozen = await app.wait(children['a2'], max_wait=timedelta(0))
        assert frozen == AccountFrozen(name='a2', reason=FROZEN_REASON), frozen

        # effects_once and bodies_bounded: a1's step started twice (the kill ended the first attempt), a3's step twice
        # (both attempts raise), the record step once. A ledger node starts once, or twice when a retry follows the
        # loss before the operator or the deadline ends the child; its starts equal its attempts (each terminal).
        inv.check_effects_once(scenario.url, {'settle': {'a1'}, 'settlement': {BATCH_ID}})
        counted = Counter((s.body, s.key) for s in ledger.body_starts(scenario.url))
        expected: dict[tuple[str, str], int] = {('settle', 'a1'): 2, ('flaky', 'a3'): 2, ('settlement', BATCH_ID): 1}
        ledger_attempts: dict[str, tuple[Any, ...]] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for name in LEDGERS:
            node_run = await child_run(app, children[name], 'check', prog.ledger_step, what=f'the run of the node of {name}')
            facts = await inv.attempts(app, node_run)
            ledger_attempts[name] = facts
            assert 1 <= len(facts) <= 2, f'ledger {name}: {len(facts)} attempts'
            assert all(isinstance(a, perennial.AttemptEnded) for a in facts), f'ledger {name}: {facts}'
            lost_here = sum(
                1 for a in facts
                if isinstance(a.end, perennial.AttemptEndedByEngine)
                and a.end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
            )
            assert lost_here <= 1, f'ledger {name}: {lost_here} lost attempts: {facts}'
            starts = counted[('ledger', name)]
            # The kill place does not wait for l3: its child deadline can end an attempt before the body starts.
            assert starts == len(facts) or (name == 'l3' and starts < len(facts)), f'ledger {name}: {starts} starts, {len(facts)} attempts'
            assert starts <= 1 or lost_here == 1, f'ledger {name}: {starts} starts without a lost attempt: {facts}'
            if starts > 0:
                expected[('ledger', name)] = starts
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
            assert isinstance(attempt, perennial.AttemptEnded) and isinstance(attempt.end, perennial.AttemptEndedByEngine), attempt
            assert attempt.end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, attempt
        for name in LEDGERS:
            node_run = await child_run(app, children[name], 'check', prog.ledger_step, what=f'the run of the node of {name}')
            for attempt in ledger_attempts[name]:
                if isinstance(attempt, perennial.AttemptEnded) and isinstance(attempt.end, perennial.AttemptEndedByEngine):
                    if attempt.end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER:
                        assert attempt.worker == killed_worker, f'{name}: loss on {attempt.worker}'
                        assert attempt.end.ended_by is perennial.EndedBy.RECOVERY, f'{name}: loss not ended by recovery: {attempt}'
        for run in (root, *children.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)

        # The parent woke once for the end of wait_all_list, after the last child ended.
        child_histories = {name: await inv.history(app, child) for name, child in children.items()}
        last_child_end = max(
            at for events in child_histories.values() for at, event in events
            if isinstance(event, perennial.WorkflowRunEndedEvent)
        )
        parent_events = await inv.history(app, root)
        wait_ends = [
            at for at, event in parent_events
            if isinstance(event, perennial.StepRecordedEvent) and event.kind is perennial.StepKind.WAIT_FOR_ALL
            and event.state is perennial.StepStateCode.SUCCEEDED
        ]
        assert len(wait_ends) == 1 and wait_ends[0] >= last_child_end, (wait_ends, last_child_end)
        assert any(
            isinstance(event, perennial.WakeUpEndedEvent) and event.ended_at >= last_child_end
            for _, event in parent_events
        ), 'the parent had no wake-up after the last child ended'

        # signals_once: no signal was sent; the holding children end without one. Lineage: each child names its step.
        for name in ('a4', 'a5'):
            await inv.check_signals_once(app, children[name], [])
        await inv.check_origin(app, root, perennial.SentByCaller())
        for name, child in children.items():
            await inv.check_origin(app, child, perennial.SentByRun(run_id=root.id, step=CHILD_STEP[name]))
        await inv.check_origin(app, settle_run, perennial.SentByRun(run_id=children['a1'].id, step=1))
        await inv.check_origin(app, flaky_run, perennial.SentByRun(run_id=children['a3'].id, step=1))
        for name in LEDGERS:
            node_run = await child_run(app, children[name], 'check', prog.ledger_step, what=f'the run of the node of {name}')
            await inv.check_origin(app, node_run, perennial.SentByRun(run_id=children[name].id, step=1))
        await inv.check_no_stuck_run(app)
