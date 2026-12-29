# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-03 (composition): a graph whose child graphs and child durable functions end every way, read through
every surface."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    STEP_BOUND,
    check_fresh_app_reads,
    live_worker_id,
    open_step_of_kind,
    wait_for_end,
    wait_for_open_step,
)
from tests.e2e.scenarios.programs.audit import (
    AUDIT_ID,
    DURABLE_CHILDREN,
    GRAPH_CHILDREN,
    AuditIn,
    Program,
    Tally,
    program,
)
from tests.e2e.scenarios.programs.common import Mode

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
END_BOUND: Final = STEP_BOUND
"""From the operator commands to the end of the audit: the deadline of the late children (3 s) and the tally node."""

# The specification of CMP-03: how each child ends (end kind, text of the end), written out from the scenario.
SPEC: Final = {
    'g_ok': (perennial.RunEndKind.COMPLETED, 'COMPLETED'),
    'g_join': (perennial.RunEndKind.FAILED, 'FAILED EndJoinNotMet'),
    'g_failed': (perennial.RunEndKind.FAILED, 'FAILED FAILED_BY_OPERATOR'),
    'g_cancel': (perennial.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'g_late': (perennial.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
    'd_failed': (perennial.RunEndKind.FAILED, 'FAILED FAILED_OUTCOME_RETURNED'),
    'd_cancel': (perennial.RunEndKind.CANCELLED, 'CANCELLED CANCELLED_BY_OPERATOR'),
    'd_late': (perennial.RunEndKind.DEADLINE_PASSED, 'DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED'),
}
SPEC_TALLY: Final = Tally(audit_id=AUDIT_ID, ends=tuple((name, SPEC[name][1]) for name in (*GRAPH_CHILDREN, *DURABLE_CHILDREN)))


def definition_of(prog: Program, child: str) -> inv.AnyDefinition:
    """The definition that the node `child` of the audit runs."""
    return {
        'g_ok': prog.ok_graph, 'g_join': prog.join_graph, 'g_failed': prog.hold_graph, 'g_cancel': prog.hold_graph,
        'g_late': prog.nap_graph, 'd_failed': prog.fail_durable, 'd_cancel': prog.hold_durable, 'd_late': prog.hold_durable,
    }[child]


def end_text(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The text of a child outcome, as a reader of `app.wait` or `app.step` states it: kind and exact code."""
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return 'FAILED EndJoinNotMet'
        case perennial.NotCompleted(perennial.BuiltInFailure() as reason):
            return f'FAILED {reason.code.value}'
        case perennial.NotCompleted(perennial.FailedOutcomeReturned() as reason):
            return f'FAILED {reason.code.value}'
        case perennial.NotCompleted(perennial.Cancelled() as reason):
            return f'CANCELLED {reason.code.value}'
        case perennial.NotCompleted(perennial.DeadlinePassed() as reason):
            return f'DEADLINE_PASSED {reason.code.value}'
        case _:
            raise AssertionError(f'an outcome that no child of the audit has: {outcome!r}')


def outcome_signature(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The exact outcome form: Completed, or NotCompleted with its reason class and code."""
    match outcome:
        case perennial.Completed():
            return 'Completed'
        case perennial.NotCompleted(reason):
            return f'NotCompleted({type(reason).__name__}, {reason.code.value})'
        case _:
            raise AssertionError(f'an outcome that no child of the audit has: {outcome!r}')


def end_event_cause(outcome: object) -> object:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The cause that the run's WorkflowRunEndedEvent carries for this outcome."""
    match outcome:
        case perennial.Completed():
            return None
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return perennial.WorkflowFailureCause.END_JOIN_NOT_MET
        case perennial.NotCompleted(reason):
            return reason.code
        case _:
            raise AssertionError(f'an outcome that no child of the audit has: {outcome!r}')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_cmp_03_audit_graph_reads_every_end_of_child_graphs_and_child_durables(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.audit:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.audit_suppliers, AuditIn(audit_id=AUDIT_ID)))
        # guarantee: W2
        assert isinstance(started, perennial.Started), started
        root = started.run

        children: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for name in (*GRAPH_CHILDREN, *DURABLE_CHILDREN):
            definition = definition_of(prog, name)

            async def read(node: str = name, definition: inv.AnyDefinition = definition) -> perennial.TaskRunId | perennial.WorkflowRunId | None:
                return await inv.step_run_id(app, root, node, definition)

            made = await wait_until(read, bound=STEP_BOUND, what=f'the run of node {name}')
            children[name] = inv.ref_of_definition(definition, made)

        # The three children that hold for a signal are waiting in it before the operator acts.
        for name in ('g_failed', 'g_cancel'):
            await wait_for_open_step(app, children[name], perennial.StepKind.SIGNAL_WAIT, what=f'{name} waiting for its signal')
        await wait_for_open_step(app, children['d_cancel'], perennial.StepKind.WAIT_FOR_FIRST, what='d_cancel waiting for its signal')
        failed = await app.fail(children['g_failed'], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='audit: fail g_failed')
        # guarantee: G3
        assert isinstance(failed, perennial.Applied), failed
        for name in ('g_cancel', 'd_cancel'):
            cancelled = await app.cancel(
                children[name], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=f'audit: cancel {name}'
            )
            # guarantee: G06p
            assert isinstance(cancelled, perennial.Applied), f'{name}: {cancelled}'

        end = await wait_for_end(app, root, bound=END_BOUND)
        # guarantee: G07p
        assert end == perennial.Completed(SPEC_TALLY), end

        # A second cancel of a child that ended: RunAlreadyEnded, and it writes no event.
        events_before = len(await inv.history(app, children['g_ok']))
        again = await app.cancel(
            children['g_ok'], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='audit: cancel g_ok again'
        )
        # guarantee: R48p
        assert isinstance(again, perennial.NotApplied) and isinstance(again.reason, perennial.RunAlreadyEnded), again
        # guarantee: R52p
        assert len(await inv.history(app, children['g_ok'])) == events_before

        # outcome_everywhere: for each child, its wait, its state, its end event, the node outcome in the parent and
        # the entry that tally received all read the spec.
        child_outcomes: list[tuple[Any, object]] = []
        for name, child in children.items():
            kind, text = SPEC[name]
            waited = await app.wait(child, max_wait=timedelta(0))
            # guarantee: B25
            assert end_text(waited) == text, f'{name}: wait read {waited}'
            state = await app.state(child)
            # guarantee: E8
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=kind), f'{name}: {state}'
            event = await inv.end_event(app, child)
            # guarantee: W9
            assert event.end is kind, f'{name}: end event {event}'
            # guarantee: W12
            assert event.cause == end_event_cause(waited), f'{name}: end event cause {event.cause!r}, wait {waited}'
            node = await app.step(root, name, definition_of(prog, name))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
            assert isinstance(node, perennial.Found), node
            assert end_text(node.value.outcome) == text, f'{name}: node outcome {node.value.outcome}'
            assert outcome_signature(node.value.outcome) == outcome_signature(waited), (
                f'{name}: node outcome {node.value.outcome}, wait {waited}'
            )
            assert isinstance(node.value.facts, perennial.StepEnded) and node.value.facts.end is kind, f'{name}: {node.value.facts}'
            child_outcomes.append((child, waited))
        join_node = await app.step(root, 'g_join', prog.join_graph)
        assert isinstance(join_node, perennial.Found), join_node
        join_end = join_node.value.outcome
        assert isinstance(join_end, perennial.NotCompleted) and isinstance(join_end.reason, perennial.EndJoinNotMet), join_end
        assert join_end.reason.not_completed == ('seal',) and join_end.reason.total == 1, join_end
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end), *child_outcomes])
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        # effects_once: tally ran once; no other body wrote an effect.
        inv.check_effects_once(scenario.url, {'tally': {AUDIT_ID}})
        inv.check_body_starts(scenario.url, {('tally', AUDIT_ID): 1})

        # history_matches_effects: each task run of a child names its one attempt and its end; a skipped task node
        # made no run. The ok and bad nodes of the child graphs, the raising step of d_failed and tally.
        task_runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_ends: dict[str, perennial.RunEndKind] = {}
        task_origins: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for child_name, graph, node_id, task in (
            ('g_ok', children['g_ok'], 'work', prog.ok_work),
            ('g_join', children['g_join'], 'bad', prog.bad_work),
        ):
            step = await app.step(graph, node_id, task)
            assert isinstance(step, perennial.Found) and isinstance(step.value.facts, perennial.StepEnded), step
            task_runs[child_name] = task.ref(inv.task_run_id_of_step(step.value.facts))
            task_ends[child_name] = perennial.RunEndKind.COMPLETED if child_name == 'g_ok' else perennial.RunEndKind.FAILED
            task_origins[child_name] = perennial.SentByRun(run_id=graph.id, step=step.value.facts.number)
        d_failed_node = await app.step(children['d_failed'], 1, prog.explode)
        assert isinstance(d_failed_node, perennial.Found) and isinstance(d_failed_node.value.facts, perennial.StepEnded), d_failed_node
        task_runs['d_failed'] = prog.explode.ref(inv.task_run_id_of_step(d_failed_node.value.facts))
        task_ends['d_failed'] = perennial.RunEndKind.FAILED
        task_origins['d_failed'] = perennial.SentByRun(run_id=children['d_failed'].id, step=1)
        tally_node = await app.step(root, 'tally', prog.tally_task)
        assert isinstance(tally_node, perennial.Found) and isinstance(tally_node.value.facts, perennial.StepEnded), tally_node
        task_runs['tally'] = prog.tally_task.ref(inv.task_run_id_of_step(tally_node.value.facts))
        task_ends['tally'] = perennial.RunEndKind.COMPLETED
        task_origins['tally'] = perennial.SentByRun(run_id=root.id, step=tally_node.value.facts.number)
        task_expected: dict[str, tuple[int, str | None]] = {
            'g_ok': (1, None), 'g_join': (1, 'BAD_WORK'), 'd_failed': (1, 'UNHANDLED_EXCEPTION'), 'tally': (1, None),
        }
        for name, run in task_runs.items():
            attempts = await inv.attempts(app, run)
            expected_count, expected_code = task_expected[name]
            assert len(attempts) == expected_count and isinstance(attempts[0], perennial.AttemptEnded), (name, attempts)
            attempt = attempts[0]
            if expected_code is None:
                # guarantee: E5
                assert isinstance(attempt.end, perennial.AttemptCompleted), (name, attempt)
            elif expected_code == 'BAD_WORK':
                # guarantee: E5
                assert isinstance(attempt.end, perennial.AttemptFailed) and attempt.end.error.code == 'BAD_WORK', (name, attempt)
            else:
                assert isinstance(attempt.end, perennial.AttemptEndedByEngine), (name, attempt)
                # guarantee: E5
                assert attempt.end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, (name, attempt)
            state = await app.state(run)
            # guarantee: E5
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=task_ends[name]), (
                name, state,
            )
            await inv.check_origin(app, run, task_origins[name])
        for name in ('g_failed', 'g_cancel', 'g_late'):
            graph = children[name]
            skipped_finish = await app.step(graph, 'finish', prog.ok_work)
            assert isinstance(skipped_finish, perennial.Found) and isinstance(skipped_finish.value.facts, perennial.StepSkipped), skipped_finish
            assert await inv.step_run_id(app, graph, 'finish', prog.ok_work) is None

        # lineage and no_stuck_run: every child names its node as its origin.
        for position, (name, child) in enumerate(children.items(), start=1):
            node = await app.step(root, name, definition_of(prog, name))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and outcomes
            assert isinstance(node, perennial.Found), node
            assert node.value.facts.number == position, f'{name}: step number {node.value.facts.number}, declared {position}th'
            await inv.check_origin(app, child, perennial.SentByRun(run_id=root.id, step=position))
        await inv.check_origin(app, root, perennial.SentByCaller())
        for name in ('g_ok', 'g_join', 'g_failed', 'g_cancel', 'g_late', 'd_failed', 'd_cancel', 'd_late'):
            assert not await open_step_of_kind(app, children[name], perennial.StepKind.SIGNAL_WAIT)
        await inv.check_no_stuck_run(app)
