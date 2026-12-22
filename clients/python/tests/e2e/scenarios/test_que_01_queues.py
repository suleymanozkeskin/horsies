# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario QUE-01 (queues): workflow steps claimed by queue priority and step priority on one seat, a paused queue that
lets a step's deadline pass, a queue cap over wake-ups and steps, a cluster cap, and the queue of a child graph's tasks."""

from __future__ import annotations

import signal
from datetime import timedelta
from typing import Any, Final

import psutil
import pytest

import horsies
from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    wait_for_end,
)
from tests.e2e.scenarios.helpers_g import max_overlap, pass_database_time
from tests.e2e.scenarios.programs import queue_claims as qc
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.queues import (
    BLOCKER_GATE,
    BULK_CAP,
    CAPPED_FAN_STEPS,
    CLUSTER_CAP,
    CLUSTER_FAN_BULK,
    CLUSTER_FAN_URGENT,
    CLUSTER_GATE,
    FAN_GATE,
    SINGLE_HOLD_GATE,
    SWEEP_PRIORITIES,
    URGENT_STEPS,
    Program,
    RunIn,
    StepIn,
    Stepped,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]

# The specification of QUE-01 (the catalog entry): the queues, by name and priority, and the claim order that follows.
URGENT_QUEUE: Final = 'que01_urgent'
REPORTS_QUEUE: Final = 'que01_reports'
BULK_QUEUE: Final = 'que01_bulk'
EXPECTED_CLAIM_GROUPS: Final = (
    ('urgent', {f'u{n}' for n in range(1, URGENT_STEPS + 1)}),
    ('report', {'rush-1', 'rush-2'}),
)
"""The first claims, by group: one seat claims by queue priority (urgent 1, reports 5, bulk 9). Steps of one queue with
one priority were made together, so the order inside such a group is not specified."""
EXPECTED_BULK_ORDER: Final = [('bulk', f'p{priority}') for priority in sorted(SWEEP_PRIORITIES)]
"""Inside the bulk queue the step priority decides: priority 1 first."""


async def queued_task_steps(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, count: int) -> bool | None:
    open_tasks = [s for s in await inv.steps(app, run) if s.kind is horsies.StepKind.TASK]
    return True if len(open_tasks) >= count else None


async def queue_of(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, number: int, definition: horsies.Task[object, object, object]
) -> str:
    made = await inv.step_run_id(app, run, number, definition)
    # guarantee: C2
    assert made is not None, f'{run.id} step {number} made no run'
    state = await app.state(definition.ref(made))
    # guarantee: C4
    assert isinstance(state, horsies.Found), state
    queue = state.value.queue
    # guarantee: D62p
    assert isinstance(queue, horsies.OnQueue), queue
    return str(queue.name)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_que_01_queues_claim_by_priority_pause_past_a_deadline_and_cap_wake_ups_steps_and_the_cluster(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    one_seat = scenario.workers.start(f'tests.e2e.scenarios.programs.queues:app_one_seat_{mode.value}', name='w-one-seat')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, one_seat.pid)

        # queue_priority, step_priority, child_queue_binding: the one task seat is held; every step is queued; then the
        # seat is freed and claims in order.
        blocker = await when_range_open(lambda: app.send(prog.tasks['blocker'], StepIn(key='blocker', gate=BLOCKER_GATE)))
        # guarantee: C11
        assert isinstance(blocker, horsies.Sent), blocker

        async def blocker_holds() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'blocker') else None

        await wait_until(blocker_holds, bound=STEP_BOUND, what='the blocker holding the only task seat')
        sweep = await app.start(prog.sweep, RunIn(label='sweep'))
        rush = await app.start(prog.rush, RunIn(label='rush'))
        # guarantee: D12p
        assert isinstance(sweep, horsies.Started) and isinstance(rush, horsies.Started), (sweep, rush)

        async def everything_queued() -> bool | None:
            if not await queued_task_steps(app, sweep.run, len(SWEEP_PRIORITIES)):
                return None
            if not await queued_task_steps(app, rush.run, URGENT_STEPS):
                return None
            graphs = await app.ops.list_runs(
                horsies.RunFilter.workflow_runs(workflow=prog.report_graph), page_size=inv.PAGE_SIZE
            )
            assert isinstance(graphs, horsies.Found), graphs
            if len(graphs.value.items) != 1:
                return None
            child_run = graphs.value.items[0].run
            assert isinstance(child_run, horsies.WorkflowRunId), graphs
            nodes = [
                s for s in await inv.steps(app, prog.report_graph.ref(child_run))
                if s.kind is horsies.StepKind.TASK
            ]
            return True if len(nodes) >= 2 else None

        try:
            await wait_until(everything_queued, bound=STEP_BOUND, what='every step and node queued behind the blocker')
        except AssertionError as failure:
            raise AssertionError(
                f'{failure}: graphs {await _graphs(app, prog)}'
            ) from failure
        assert [s.key for s in ledger.body_starts(scenario.url) if s.body != 'blocker'] == [], 'a step began on the held seat'
        ledger.open_gate(scenario.url, BLOCKER_GATE)
        sweep_end = await wait_for_end(app, sweep.run, bound=STEP_BOUND * 2)
        rush_end = await wait_for_end(app, rush.run, bound=STEP_BOUND * 2)
        assert isinstance(sweep_end, horsies.Completed), f'{sweep_end}: {await describe_run(app, sweep.run)}'
        assert isinstance(rush_end, horsies.Completed), f'{rush_end}: {await describe_run(app, rush.run)}'
        order = [(s.body, s.key) for s in ledger.body_starts(scenario.url) if s.body != 'blocker']
        position = 0
        for body, keys in EXPECTED_CLAIM_GROUPS:
            group = order[position : position + len(keys)]
            assert {key for _, key in group} == keys and all(name == body for name, _ in group), f'claim order {order}'
            position += len(keys)
        assert order[position:] == EXPECTED_BULK_ORDER, f'claim order {order}'
        assert sweep_end.value.detail == ','.join(['COMPLETED'] * len(SWEEP_PRIORITIES)), sweep_end
        assert rush_end.value.detail == ','.join(['COMPLETED'] * (URGENT_STEPS + 1)), rush_end

        # TaskRunState.queue names each step's queue, the child graph's tasks on their own queue.
        sweep_numbers = [s.number for s in await inv.steps(app, sweep.run) if s.kind is horsies.StepKind.TASK]
        for number in sweep_numbers:
            assert await queue_of(app, sweep.run, number, prog.tasks['bulk_step']) == BULK_QUEUE
        urgent_numbers = [s.number for s in await inv.steps(app, rush.run) if s.kind is horsies.StepKind.TASK]
        for number in urgent_numbers:
            assert await queue_of(app, rush.run, number, prog.tasks['urgent_step']) == URGENT_QUEUE
        graphs = await app.ops.list_runs(horsies.RunFilter.workflow_runs(workflow=prog.report_graph), page_size=inv.PAGE_SIZE)
        assert isinstance(graphs, horsies.Found) and len(graphs.value.items) == 1, graphs
        child_run = graphs.value.items[0].run
        assert isinstance(child_run, horsies.WorkflowRunId), graphs
        child = prog.report_graph.ref(child_run)
        for node_id in ('first', 'second'):
            made = await inv.step_run_id(app, child, node_id, prog.tasks['report_task'])
            assert made is not None
            state = await app.state(prog.tasks['report_task'].ref(made))
            assert isinstance(state, horsies.Found) and str(state.value.queue.name) == REPORTS_QUEUE, state

        # queue_pause, compose_end durable>task|deadline_passed: a paused queue lets the deadline of a waiting step
        # pass; the bulk work that was running goes on and finishes.
        single = await app.send(
            prog.tasks['hold_bulk'], StepIn(key='single', gate=SINGLE_HOLD_GATE)
        )
        assert isinstance(single, horsies.Sent), single

        async def single_holds() -> bool | None:
            return True if any(s.key == 'single' for s in ledger.body_starts(scenario.url, 'hold_bulk')) else None

        await wait_until(single_holds, bound=STEP_BOUND, what='the running bulk task at its gate')
        paused = await app.queues.pause(BULK_QUEUE, reason='scenario')
        assert isinstance(paused, horsies.Applied), paused
        watch = await app.start(prog.pause_watch, RunIn(label='watch'))
        assert isinstance(watch, horsies.Started), watch
        watch_end = await wait_for_end(app, watch.run, bound=STEP_BOUND)
        assert isinstance(watch_end, horsies.Completed), f'{watch_end}: {await describe_run(app, watch.run)}'
        assert watch_end.value.detail == 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED', watch_end
        assert not any(s.key == 'paused' for s in ledger.body_starts(scenario.url, 'bulk')), 'a paused queue began a step'
        assert not any(e.key == 'single' for e in ledger.effects(scenario.url)), 'the running task ended before its gate'
        ledger.open_gate(scenario.url, SINGLE_HOLD_GATE)
        assert await app.wait(single.run, max_wait=STEP_BOUND) == horsies.Completed(prog_stepped('single'))
        resumed = await app.queues.resume(BULK_QUEUE, reason='scenario')
        assert isinstance(resumed, horsies.Applied), resumed
        one_seat.terminate()

        # queue_cap_wake_ups: the wake-ups and the steps of a bulk durable together never exceed the bulk cap.
        many = scenario.workers.start(f'tests.e2e.scenarios.programs.queues:app_{mode.value}', name='w-many')
        await live_worker_id(app, many.pid)
        capped = await app.start(prog.capped_fan, RunIn(label='capped'))
        assert isinstance(capped, horsies.Started), capped

        async def standing(body: str, keys: set[str]) -> int:
            return sum(1 for s in ledger.body_starts(scenario.url, body) if s.key in keys)

        c_keys = {f'c{n}' for n in range(1, CAPPED_FAN_STEPS + 1)}

        async def bulk_cap_reached() -> bool | None:
            return True if await standing('hold_bulk', c_keys) >= BULK_CAP else None

        await wait_until(bulk_cap_reached, bound=STEP_BOUND, what='the bulk cap reached')
        await pass_database_time(app, timedelta(seconds=2), 'the bulk cap held')
        assert await standing('hold_bulk', c_keys) == BULK_CAP, 'more bulk steps than the bulk cap run at once'
        ledger.open_gate(scenario.url, FAN_GATE)
        capped_end = await wait_for_end(app, capped.run, bound=STEP_BOUND * 2)
        assert isinstance(capped_end, horsies.Completed), f'{capped_end}: {await describe_run(app, capped.run)}'
        # The bulk cap bounds wake-ups and steps together: overlay the wake-up intervals of the root with the spans of
        # its four gated steps.
        capped_wake_ups = [
            (e.began_at, e.ended_at)
            for e in inv.events_of(await inv.history(app, capped.run), horsies.WakeUpEndedEvent)
        ]
        capped_effects = ledger.effect_times(scenario.url, 'hold_bulk')
        capped_spans = [
            (s.started_at, capped_effects[s.key]) for s in ledger.body_starts(scenario.url, 'hold_bulk')
            if s.key in c_keys and s.key in capped_effects
        ]
        assert len(capped_spans) == CAPPED_FAN_STEPS, capped_spans
        assert max_overlap(capped_wake_ups + capped_spans) <= BULK_CAP, (
            f'{max_overlap(capped_wake_ups + capped_spans)} bulk wake-ups and steps ran at once: '
            f'wake-ups {capped_wake_ups}, steps {capped_spans}'
        )

        # cluster_cap_steps: with the gate closed, three steps run in the whole cluster, two of them bulk at most.
        fan = await app.start(prog.cluster_fan, RunIn(label='cluster'))
        assert isinstance(fan, horsies.Started), fan
        fan_keys = {f'h{n}' for n in range(1, CLUSTER_FAN_URGENT + 1)} | {f'b{n}' for n in range(1, CLUSTER_FAN_BULK + 1)}

        async def standing_fan() -> int:
            return sum(
                1 for body in ('hold_urgent', 'hold_bulk') for s in ledger.body_starts(scenario.url, body) if s.key in fan_keys
            )

        async def cluster_cap_reached() -> bool | None:
            return True if await standing_fan() >= CLUSTER_CAP else None

        await wait_until(cluster_cap_reached, bound=STEP_BOUND, what='the cluster cap reached')
        await pass_database_time(app, timedelta(seconds=2), 'the cluster cap held')
        assert await standing_fan() == CLUSTER_CAP, 'more steps than the cluster cap run at once'
        assert sum(1 for s in ledger.body_starts(scenario.url, 'hold_bulk') if s.key.startswith('b')) <= BULK_CAP
        ledger.open_gate(scenario.url, CLUSTER_GATE)
        fan_end = await wait_for_end(app, fan.run, bound=STEP_BOUND * 3)
        assert isinstance(fan_end, horsies.Completed), f'{fan_end}: {await describe_run(app, fan.run)}'
        fan_wake_ups = [
            (e.began_at, e.ended_at)
            for e in inv.events_of(await inv.history(app, fan.run), horsies.WakeUpEndedEvent)
        ]
        fan_spans: list[tuple[Any, Any]] = []
        for body in ('hold_urgent', 'hold_bulk'):
            ended_body = ledger.effect_times(scenario.url, body)
            fan_spans.extend(
                (s.started_at, ended_body[s.key]) for s in ledger.body_starts(scenario.url, body)
                if s.key in fan_keys and s.key in ended_body
            )
        assert len(fan_spans) == CLUSTER_FAN_URGENT + CLUSTER_FAN_BULK, fan_spans
        assert max_overlap(fan_wake_ups + fan_spans) <= CLUSTER_CAP, (
            f'{max_overlap(fan_wake_ups + fan_spans)} cluster wake-ups and steps ran at once: '
            f'wake-ups {fan_wake_ups}, steps {fan_spans}'
        )

        # No moment had more steps running than a cap allows (from the ledger's start and end times).
        starts = {body: ledger.start_times(scenario.url, body) for body in ('hold_bulk', 'hold_urgent')}
        ended = {body: ledger.effect_times(scenario.url, body) for body in ('hold_bulk', 'hold_urgent')}
        bulk_spans = [(starts['hold_bulk'][key][0], ended['hold_bulk'][key]) for key in ended['hold_bulk'] if key in c_keys]
        assert max_overlap(bulk_spans) == BULK_CAP, f'{max_overlap(bulk_spans)} bulk steps ran at once'
        cluster_spans = [
            (starts[body][key][0], ended[body][key]) for body in starts for key in ended[body] if key in fan_keys
        ]
        assert max_overlap(cluster_spans) == CLUSTER_CAP, f'{max_overlap(cluster_spans)} steps ran at once in the cluster'

        # effects_once and bodies_bounded.
        expected_effects = {
            'blocker': {'blocker'}, 'urgent': {f'u{n}' for n in range(1, URGENT_STEPS + 1)},
            'report': {'rush-1', 'rush-2'}, 'bulk': {f'p{priority}' for priority in SWEEP_PRIORITIES},
            'hold_urgent': {f'h{n}' for n in range(1, CLUSTER_FAN_URGENT + 1)},
            'hold_bulk': {'single', *c_keys, *{f'b{n}' for n in range(1, CLUSTER_FAN_BULK + 1)}},
        }
        inv.check_effects_once(scenario.url, expected_effects)
        starts_expected: dict[tuple[str, str], int] = {
            (body, key): 1 for body, keys in expected_effects.items() for key in keys
        }
        inv.check_body_starts(scenario.url, starts_expected)
        child_end = await app.wait(child, max_wait=STEP_BOUND)
        assert child_end == completion_of('rush-2'), child_end
        for run, outcome in (
            (sweep.run, sweep_end), (rush.run, rush_end), (watch.run, watch_end),
            (capped.run, capped_end), (fan.run, fan_end), (child, child_end),
        ):
            await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, outcome)
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(sweep.run, sweep_end), (rush.run, rush_end), (watch.run, watch_end), (capped.run, capped_end),
             (fan.run, fan_end), (child, child_end)],
        )
        await inv.check_no_stuck_run(app)


def prog_stepped(key: str) -> Stepped:
    return Stepped(key=key)


def completion_of(key: str) -> horsies.Completed[Stepped]:
    return horsies.Completed(prog_stepped(key))


async def _graphs(app: horsies.AsyncHorsies, prog: Program) -> str:
    graphs = await app.ops.list_runs(horsies.RunFilter.workflow_runs(workflow=prog.report_graph), page_size=inv.PAGE_SIZE)
    assert isinstance(graphs, horsies.Found), graphs
    descriptions: list[str] = []
    for item in graphs.value.items:
        child_run = item.run
        assert isinstance(child_run, horsies.WorkflowRunId), item
        descriptions.append(await describe_run(app, prog.report_graph.ref(child_run)))
    return '; '.join(descriptions)[:1500]


async def wait_worker_exit(worker: WorkerProcess, *, bound: timedelta) -> int:
    async def read() -> int | None:
        return worker.process.poll()

    return await wait_until(read, bound=bound, what=f'the exit of worker {worker.name}')


async def wait_task_state(
    app: horsies.AsyncHorsies, run: horsies.AnyTaskRunRef, code: horsies.TaskRunStateCode, *, what: str
) -> None:
    async def read() -> bool | None:
        found = await app.state(run)
        if isinstance(found, horsies.Found) and isinstance(found.value.state, horsies.TaskRunOpen):
            return True if found.value.state.code is code else None
        return None

    await wait_until(read, bound=STEP_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_retry_joins_the_claim_order_at_its_new_due_time(scenario: Scenario) -> None:
    prog = qc.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.queue_claims:app_one_seat', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        first = await when_range_open(lambda: app.send(prog.ordered_retry, qc.ClaimIn(key='a')))
        assert isinstance(first, horsies.Sent), first

        async def first_at_gate() -> bool | None:
            starts = ledger.body_starts(scenario.url, 'claim_order')
            return True if any(s.key == 'a' and s.attempt == 1 for s in starts) else None

        await wait_until(first_at_gate, bound=STEP_BOUND, what='the first attempt of task a at its gate')
        second = await app.send(prog.ordered_ok, qc.ClaimIn(key='b'))
        assert isinstance(second, horsies.Sent), second
        await wait_task_state(app, second.run, horsies.TaskRunStateCode.WAITING, what='task b waiting behind the one seat')
        ledger.open_gate(scenario.url, qc.RETRY_GATE)
        first_end = await wait_for_end(app, first.run, bound=STEP_BOUND)
        second_end = await wait_for_end(app, second.run, bound=STEP_BOUND)
        assert first_end == horsies.Completed(qc.Claimed(key='a')), first_end
        assert second_end == horsies.Completed(qc.Claimed(key='b')), second_end
        starts = ledger.body_starts(scenario.url, 'claim_order')
        order = [(start.key, start.attempt) for start in starts]
        # guarantee: R5
        assert order == [('a', 1), ('b', 1), ('a', 2)], order
        inv.check_effects_once(scenario.url, {'claim_order': {'a', 'b'}})
        inv.check_body_starts(scenario.url, {('claim_order', 'a'): 2, ('claim_order', 'b'): 1})
        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_claimed_task_of_a_killed_child_runs_once_with_no_lost_attempt(scenario: Scenario) -> None:
    prog = qc.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.queue_claims:app_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        hold = await when_range_open(lambda: app.send(prog.hold, qc.HoldIn(key='h')))
        assert isinstance(hold, horsies.Sent), hold

        async def hold_started() -> list[ledger.BodyStart] | None:
            starts = ledger.body_starts(scenario.url, 'hold')
            return starts if len(starts) >= 1 else None

        hold_starts = await wait_until(hold_started, bound=STEP_BOUND, what='the hold body on the only child')
        quick = await app.send(prog.quick, qc.ClaimIn(key='q'))
        assert isinstance(quick, horsies.Sent), quick
        await wait_task_state(
            app, quick.run, horsies.TaskRunStateCode.CLAIMED, what='the quick task claimed ahead behind the busy seat'
        )
        before = await app.attempts(quick.run)
        assert isinstance(before, horsies.Found) and len(before.value) == 1, before
        assert isinstance(before.value[0], horsies.AttemptOpen) and before.value[0].began_at is None, before
        psutil.Process(hold_starts[0].pid).kill()
        quick_end = await app.wait(quick.run, max_wait=STEP_BOUND)
        assert quick_end == horsies.Completed(qc.Claimed(key='q')), quick_end
        assert worker.alive(), 'the worker parent died with its isolated child'
        attempts = await inv.attempts(app, quick.run)
        assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded), attempts
        # guarantee: R8
        assert isinstance(attempts[0].end, horsies.AttemptCompleted), attempts
        quick_starts = ledger.body_starts(scenario.url, 'quick')
        assert [(s.key, s.attempt) for s in quick_starts] == [('q', 1)], quick_starts
        inv.check_effects_once(scenario.url, {'quick': {'q'}})
        ledger.open_gate(scenario.url, qc.hold_gate('h'))
        hold_end = await app.wait(hold.run, max_wait=STEP_BOUND)
        assert hold_end == horsies.Completed(qc.Held(key='h')), hold_end
        inv.check_effects_once(scenario.url, {'quick': {'q'}, 'hold': {'h'}})
        inv.check_body_starts(scenario.url, {('quick', 'q'): 1, ('hold', 'h'): 2})
        worker_exit = worker.terminate()
        assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_stale_release_does_not_touch_a_reclaimed_and_completed_row(scenario: Scenario) -> None:
    prog = qc.program()
    w1 = scenario.workers.start('tests.e2e.scenarios.programs.queue_claims:app_prefetch', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        hold = await when_range_open(lambda: app.send(prog.hold, qc.HoldIn(key='h')))
        assert isinstance(hold, horsies.Sent), hold

        async def hold_started() -> list[ledger.BodyStart] | None:
            starts = ledger.body_starts(scenario.url, 'hold')
            return starts if len(starts) >= 1 else None

        hold_starts = await wait_until(hold_started, bound=STEP_BOUND, what='the hold body of W1 on the only child')
        quick = await app.send(prog.quick, qc.ClaimIn(key='t'))
        assert isinstance(quick, horsies.Sent), quick
        await wait_task_state(app, quick.run, horsies.TaskRunStateCode.CLAIMED, what='task t claimed ahead by W1')
        w1.stop_signal(signal.SIGSTOP)
        w2 = scenario.workers.start('tests.e2e.scenarios.programs.queue_claims:app_one_seat', name='w2')
        w2_id = await live_worker_id(app, w2.pid)
        quick_end = await app.wait(quick.run, max_wait=RECOVERY_BOUND)
        assert quick_end == horsies.Completed(qc.Claimed(key='t')), quick_end
        attempts = await inv.attempts(app, quick.run)
        # guarantee: R7
        assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded), attempts
        assert isinstance(attempts[0].end, horsies.AttemptCompleted) and attempts[0].worker == w2_id, attempts
        quick_starts = ledger.body_starts(scenario.url, 'quick')
        assert len(quick_starts) == 1 and quick_starts[0].pid in {p.pid for p in w2.descendants()} | {w2.pid}, quick_starts
        psutil.Process(hold_starts[0].pid).kill()
        state_before = await app.state(quick.run)
        attempts_before = await inv.attempts(app, quick.run)
        effects_before = ledger.effects(scenario.url)
        starts_before = ledger.body_starts(scenario.url)
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_worker_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        assert await app.state(quick.run) == state_before, 'the stale release changed the re-claimed row'
        # guarantee: R9
        assert await inv.attempts(app, quick.run) == attempts_before, 'the stale release changed its attempt'
        assert ledger.effects(scenario.url) == effects_before, 'the stale release applied an effect'
        assert ledger.body_starts(scenario.url) == starts_before, 'the stale release started a body'
        ledger.open_gate(scenario.url, qc.hold_gate('h'))
        hold_end = await app.wait(hold.run, max_wait=RECOVERY_BOUND)
        assert hold_end == horsies.Completed(qc.Held(key='h')), hold_end
        inv.check_effects_once(scenario.url, {'quick': {'t'}, 'hold': {'h'}})
        inv.check_body_starts(scenario.url, {('quick', 't'): 1, ('hold', 'h'): 2})
        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        _ = w1_id
