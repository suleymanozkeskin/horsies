# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario GRF-02 (graphs): join edge cases on live workers."""

from __future__ import annotations

from typing import Final, cast

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_fresh_app_reads, describe_run, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_e import wait_body_keys
from tests.e2e.scenarios.programs import siblings
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.joins import (
    FAN_WIDTH,
    GraphIn,
    Late,
    NodeOut,
    Program,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]

LATE, QUORUM, ANY, END_ANY, END_QUORUM, RETRY, FAN = 'L', 'Q', 'A', 'EA', 'EQ', 'R', 'F'
"""The labels of the graph runs; every effect key is `<label>:<node>`."""

# The specification of GRF-02 (the catalog entry), written from the scenario.
EXPECTED_OK: Final = (
    {f'{END_ANY}:b', f'{END_ANY}:out', f'{END_QUORUM}:b', f'{END_QUORUM}:c', f'{END_QUORUM}:out', f'{FAN}:final'}
    | {f'{FAN}:p{n}' for n in range(FAN_WIDTH)}
)
EXPECTED_BOOM: Final = {f'{QUORUM}:p1', f'{QUORUM}:p2', f'{ANY}:a1', f'{ANY}:a2', f'{ANY}:a3', f'{END_ANY}:a', f'{END_QUORUM}:a'}


def is_skipped(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.NodeSkipped)


def is_end_join_not_met(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.EndJoinNotMet)


def assert_end_join_names(outcome: object, expected: tuple[str, ...]) -> None:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    # guarantee: G1
    assert is_end_join_not_met(outcome), outcome
    # guarantee: G2
    assert isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.EndJoinNotMet), outcome
    # guarantee: G11
    assert outcome.reason.not_completed == expected, outcome.reason
    # guarantee: C11
    assert outcome.reason.total == len(expected), outcome.reason


def is_unhandled_exception(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.SystemFailure)
        and outcome.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    )


async def node(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, node_id: str, definition: inv.AnyDefinition
) -> horsies.StepState[object, object, object]:
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    found = cast(
        'horsies.NodeReadOutcome[horsies.StepState[object, object, object]] | horsies.StepReadOutcome[horsies.StepState[object, object, object]]',
        await app.step(run, node_id, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
    )
    # guarantee: C13
    assert isinstance(found, horsies.Found), f'node {node_id}: {found}'
    return found.value


async def start_graph(app: horsies.AsyncHorsies, graph: horsies.Graph[GraphIn, object], label: str) -> horsies.AnyGraphRunRef:
    started = await when_range_open(lambda: app.start(graph, GraphIn(label=label)))
    # guarantee: G13p
    assert isinstance(started, horsies.Started), started
    return started.run


async def check_node_skipped(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, node_id: str, definition: inv.AnyDefinition
) -> None:
    read = await node(app, run, node_id, definition)
    assert is_skipped(read.outcome) and isinstance(read.facts, horsies.StepSkipped), (node_id, read)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_grf_02_join_edge_cases_skip_fail_and_complete_as_the_joins_say(scenario: Scenario, mode: Mode) -> None:
    prog: Program = program(mode)
    one_seat_locator = f'tests.e2e.scenarios.programs.joins:app_one_seat_{mode.value}'
    locator = f'tests.e2e.scenarios.programs.joins:app_{mode.value}'
    one_seat = scenario.workers.start(one_seat_locator, name='w-one-seat')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, one_seat.pid)

        # compose_end graph>task|deadline_passed: the node `late` waits behind `blocker`, which holds the only seat
        # longer than the start-by time of `late`: its deadline passes before any attempt.
        late_run = await start_graph(app, prog.late_graph, LATE)
        late_end = await wait_for_end(app, late_run, bound=STEP_BOUND)
        assert_end_join_names(late_end, ('late',))
        blocker = await node(app, late_run, 'blocker', prog.blocker_node)
        assert blocker.outcome == horsies.Completed(NodeOut(node='blocker')), blocker
        late = await node(app, late_run, 'late', prog.late_node)
        assert isinstance(late.outcome, horsies.NotCompleted), late
        assert isinstance(late.outcome.reason, horsies.DeadlinePassed), late.outcome
        assert late.outcome.reason.code is horsies.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, late.outcome
        assert isinstance(late.facts, horsies.StepEnded) and late.facts.end is horsies.RunEndKind.DEADLINE_PASSED, late.facts
        assert isinstance(late.facts.run, horsies.StepHasRun), late.facts
        one_seat.terminate()

        many = scenario.workers.start(locator, name='w-many')
        await live_worker_id(app, many.pid)

        # G2 quorum: after two failed parents, QuorumOf(3, p1, p2, p3) cannot hold: `after` is skipped while p3 is
        # still at its gate, and the run is still open.
        quorum_run = await start_graph(app, prog.quorum_graph, QUORUM)

        async def after_skipped() -> bool | None:
            found = await app.step(quorum_run, 'after', prog.ok_node)
            return True if isinstance(found, horsies.Found) and isinstance(found.value.facts, horsies.StepSkipped) else None

        await wait_until(after_skipped, bound=STEP_BOUND, what='the quorum node skipped before its third parent ended')
        assert any(s.key == f'{QUORUM}:p3' for s in ledger.body_starts(scenario.url, 'slow')), 'p3 is not at its gate'
        assert not any(e.effect == 'slow' for e in ledger.effects(scenario.url)), 'p3 ended before the skip'
        quorum_end = await wait_for_end(app, quorum_run, bound=STEP_BOUND)
        assert_end_join_names(quorum_end, ('after',))
        await check_node_skipped(app, quorum_run, 'after', prog.ok_node)
        for node_id in ('p1', 'p2'):
            assert is_unhandled_exception((await node(app, quorum_run, node_id, prog.boom_node)).outcome), node_id
        # The ending graph starts only after the join skipped, and stops the running parent: p3 reads cancelled by
        # the ending workflow and applied nothing. A live open read can miss that window because the run can end
        # before the read; the cancelled-by-ending outcome keeps the order as a durable fact.
        stopped = (await node(app, quorum_run, 'p3', prog.slow_node)).outcome
        assert isinstance(stopped, horsies.NotCompleted) and isinstance(stopped.reason, horsies.Cancelled), stopped
        # guarantee: R32p
        assert stopped.reason.code is horsies.CancelCause.CANCELLED_BY_WORKFLOW_ENDING, stopped

        # Any-of whose members all fail: the node is skipped and the graph fails.
        any_run = await start_graph(app, prog.any_graph, ANY)
        any_end = await wait_for_end(app, any_run, bound=STEP_BOUND)
        assert_end_join_names(any_end, ('after',))
        for node_id in ('a1', 'a2', 'a3'):
            assert is_unhandled_exception((await node(app, any_run, node_id, prog.boom_node)).outcome), node_id
        await check_node_skipped(app, any_run, 'after', prog.ok_node)

        # End joins with AnyOf and QuorumOf complete the graph although one member failed.
        end_any_run = await start_graph(app, prog.end_any_graph, END_ANY)
        end_quorum_run = await start_graph(app, prog.end_quorum_graph, END_QUORUM)
        end_any = await wait_for_end(app, end_any_run, bound=STEP_BOUND)
        end_quorum = await wait_for_end(app, end_quorum_run, bound=STEP_BOUND)
        assert end_any == horsies.Completed(NodeOut(node='out')), end_any
        assert end_quorum == horsies.Completed(NodeOut(node='out')), end_quorum
        assert is_unhandled_exception((await node(app, end_any_run, 'a', prog.boom_node)).outcome)
        assert is_unhandled_exception((await node(app, end_quorum_run, 'a', prog.boom_node)).outcome)

        # A retry that the every-attempt deadline stops: the node ends with its declared error, its dependent is skipped.
        retry_run = await start_graph(app, prog.retry_graph, RETRY)
        retry_end = await wait_for_end(app, retry_run, bound=STEP_BOUND)
        assert_end_join_names(retry_end, ('after',))
        assert (await node(app, retry_run, 'flaky', prog.flaky_node)).outcome == Late(node='flaky')
        await check_node_skipped(app, retry_run, 'after', prog.ok_node)
        flaky_state = await node(app, retry_run, 'flaky', prog.flaky_node)
        assert isinstance(flaky_state.facts, horsies.StepEnded), flaky_state
        flaky_attempts = await inv.attempts(app, prog.flaky_node.ref(inv.task_run_id_of_step(flaky_state.facts)))
        assert len(flaky_attempts) == 1, flaky_attempts

        # A fan-in of fifty parents into one join step.
        fan_run = await start_graph(app, prog.fan_graph, FAN)
        fan_end = await wait_for_end(app, fan_run, bound=STEP_BOUND * 2)
        assert fan_end == horsies.Completed(NodeOut(node='final')), f'{fan_end}: {await describe_run(app, fan_run)}'
        fan_steps = await inv.steps(app, fan_run)
        assert sum(1 for s in fan_steps if s.kind is horsies.StepKind.JOIN) == 1, [s.kind for s in fan_steps if s.kind is not horsies.StepKind.TASK]
        assert sum(1 for s in fan_steps if s.kind is horsies.StepKind.TASK) == FAN_WIDTH + 1

        # outcome_everywhere for every run, and a fresh app.
        for run, end_kind, outcome in (
            (late_run, horsies.RunEndKind.FAILED, late_end), (quorum_run, horsies.RunEndKind.FAILED, quorum_end),
            (any_run, horsies.RunEndKind.FAILED, any_end), (retry_run, horsies.RunEndKind.FAILED, retry_end),
        ):
            await inv.check_end_reads(app, run, end_kind, is_end_join_not_met, subject=str(run.id))
        for run, outcome in ((end_any_run, end_any), (end_quorum_run, end_quorum), (fan_run, fan_end)):
            await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, outcome)
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(end_any_run, end_any), (end_quorum_run, end_quorum), (fan_run, fan_end)],
        )
        async with open_app(prog.definitions, scenario.url) as fresh:
            for run in (late_run, quorum_run, any_run, retry_run):
                await inv.check_end_reads(fresh, run, horsies.RunEndKind.FAILED, is_end_join_not_met, subject=str(run.id))

        # effects_once and bodies_bounded.
        inv.check_effects_once(
            scenario.url,
            {'ok': EXPECTED_OK, 'blocker': {f'{LATE}:blocker'}},
        )
        starts: dict[tuple[str, str], int] = {('ok', key): 1 for key in EXPECTED_OK}
        starts.update({('boom', key): 1 for key in EXPECTED_BOOM})
        starts.update({('slow', f'{QUORUM}:p3'): 1, ('blocker', f'{LATE}:blocker'): 1, ('flaky', f'{RETRY}:flaky'): 1})
        inv.check_body_starts(scenario.url, starts)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_grf_02_repro_a_node_that_misses_its_start_by_time_reads_deadline_passed(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.joins:app_one_seat_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_graph(app, prog.late_graph, LATE)
        await wait_for_end(app, run, bound=STEP_BOUND)
        late = await node(app, run, 'late', prog.late_node)
        assert isinstance(late.outcome, horsies.NotCompleted), late
        assert isinstance(late.outcome.reason, horsies.DeadlinePassed), late.outcome
        assert late.outcome.reason.code is horsies.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, late.outcome
        assert isinstance(late.facts, horsies.StepEnded) and late.facts.end is horsies.RunEndKind.DEADLINE_PASSED, late.facts


async def _line_of_turns(app: horsies.AsyncHorsies) -> list[horsies.TaskRunId | horsies.WorkflowRunId]:
    """The runs of the run limit of `siblings`: the holder of its one place, then the runs that wait, in their order."""
    line: list[horsies.TaskRunId | horsies.WorkflowRunId] = []
    for role in (horsies.LimitPlace.HOLDS_PLACE, horsies.LimitPlace.WAITS_FOR_PLACE):
        found = await app.limits.list_runs(siblings.TURNS_LIMIT_NAME, role=role, page_size=inv.PAGE_SIZE)
        assert isinstance(found, horsies.Found), found
        line.extend(row.run for row in found.value.items)
    return line


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_grf_02_siblings_of_every_kind_that_one_wake_up_makes_ready_are_dispatched_in_declaration_order(
    scenario: Scenario,
) -> None:
    """The end of one node makes every sibling ready. The line of the run limit that the tasks and the child runs
    share, and the records of the nodes that make no task run, both have the order of the declaration."""
    prog = siblings.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.siblings:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.siblings, siblings.SiblingsIn(label='s1')))
        assert isinstance(started, horsies.Started), started
        run = started.run

        # No sibling is ready while the body of `gate` runs; its end makes them ready together.
        await wait_body_keys(scenario.url, 'gate', {'s1'})
        assert await _line_of_turns(app) == []
        ledger.open_gate(scenario.url, siblings.READY_GATE)
        await wait_body_keys(scenario.url, 'turn', {siblings.DECLARED[0]})

        node_of_run = {await inv.step_run_id(app, run, name, prog.definition_of(name)): name for name in siblings.LIMITED}
        line = [node_of_run.get(made) for made in await _line_of_turns(app)]
        # guarantee: G1
        assert line == list(siblings.LIMITED), f'the line of the run limit: {line}'
        numbers = {step.number: step.node for step in await inv.steps(app, run)}
        recorded = list(dict.fromkeys(
            numbers[event.step] for event in inv.events_of(await inv.history(app, run), horsies.StepRecordedEvent)
        ))
        # guarantee: G1
        assert recorded == [name for name in siblings.DECLARED if not name.startswith('task_')], (
            f'the records of the siblings that make no task run: {recorded}'
        )

        ledger.open_gate(scenario.url, siblings.TURNS_GATE)
        signaled = await app.signal(run, siblings.Go(note='go'))
        assert isinstance(signaled, horsies.Signaled), signaled
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert end == horsies.Completed(siblings.Turn(node='flow_last')), end
        await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, {'turn': set(siblings.LIMITED)})
        inv.check_body_starts(
            scenario.url, {('gate', 's1'): 1, **{('turn', name): 1 for name in siblings.LIMITED}}
        )
        await inv.check_no_stuck_run(app)
