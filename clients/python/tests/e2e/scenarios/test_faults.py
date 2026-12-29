# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Fault scenarios of the catalog (FLT-...). FLT-07 runs on the test runtime, the others on live workers."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario

from tests.e2e.scenarios.programs.fulfilment import Approved, Batch, BatchReport, Order, PackFailed, Shipment
from tests.e2e.scenarios.programs.sweep import DB_ROWS_SCHEMA, DB_ROWS_TABLE, Program, program

IDLE_STEPS: Final = 5_000
"""The most engine steps of one `run_until_idle`: far above the steps of the program (about 150); a run that needs
more is a defect that the call reports as `ItemLimitReached`."""

DRIVE_ROUNDS: Final = 12
"""The most rounds of the drive loop (run until idle, send due signals, advance the clock). One crash needs one
advance past the death span and one past the retry delay, and the signals need one round: 12 is far above that, so a
run that is not ended after 12 rounds is stuck."""

RECOVERY_ADVANCE: Final = timedelta(seconds=60)
"""One advance of the test clock between two rounds: above the death span of a worker and the retry delay of a task
(1 s) and far below the approval window (1 h)."""


@dataclass(frozen=True)
class Effect:
    """What a crash at one point must leave in the history of the flagship program, from the meaning of the point."""

    worker_replaced: bool
    """The engine died and a fresh worker took over (the test runtime replaces the dead worker)."""
    lost_attempts: int
    """Task attempts that a loss code ended: the attempt that was begun or running when the engine died."""
    lost_wake_ups: int
    """Wake-ups of workflow runs that ended WORKER_LOST: the wake-up that was begun when the engine died."""
    start_reply_lost: bool = False
    """The caller's `start` committed and its reply was lost: the outcome is `MaybeStarted`."""
    extra_database_steps: int = 0
    """Starts of the database step body beyond one per order: the step that died before its commit runs again."""


@dataclass(frozen=True)
class NotReached:
    """The program never does the work of the point. A test that arms it gets the defect of an armed fault that never
    happened, so the sweep leaves it out."""


EFFECT_OF_POINT: Final[dict[str, Effect | NotReached]] = {
    # The start of the batch commits; the engine dies before the caller reads the reply.
    'AFTER_SEND_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0, start_reply_lost=True),
    # A claim is released and made again; nothing ran.
    'AFTER_CLAIM_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0),
    # An attempt that began and never ran is lost.
    'AFTER_BEGIN_COMMIT': Effect(worker_replaced=True, lost_attempts=1, lost_wake_ups=0),
    # The child process of the body dies: the attempt is lost, the worker lives on.
    'CHILD_PROCESS_DIES_IN_BODY': Effect(worker_replaced=False, lost_attempts=1, lost_wake_ups=0),
    # The body ran; its end was not written: the attempt is lost.
    'BEFORE_END_COMMIT': Effect(worker_replaced=True, lost_attempts=1, lost_wake_ups=0),
    # The end is written: nothing is lost.
    'AFTER_END_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0),
    # A claimed wake-up is released and made again; it never began.
    'AFTER_WAKE_UP_CLAIM_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0),
    # A wake-up that began dies: it ends WORKER_LOST.
    'AFTER_WAKE_UP_BEGIN_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=1),
    # The child process of a wake-up dies: the wake-up ends as a crash of its run, and the worker lives on.
    'CHILD_PROCESS_DIES_IN_WAKE_UP': Effect(worker_replaced=False, lost_attempts=0, lost_wake_ups=0),
    'BEFORE_WAKE_UP_SLICE_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=1),
    # The slice and its wake-up end are written: nothing is lost.
    'AFTER_WAKE_UP_SLICE_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0),
    # The frontier of a wake-up is written; its wake-up did not end.
    'AFTER_FRONTIER_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=1),
    # The database step dies before its commit, inside a wake-up: that wake-up is lost, the step runs again, and its row
    # is committed once.
    'BEFORE_DATABASE_STEP_COMMIT': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=1, extra_database_steps=1),
    # No run of the program is quarantined, calls another run, or starts a new segment.
    'AFTER_QUARANTINE_COMMIT': NotReached(),
    'AFTER_RECORDED_CALL_COMMIT': NotReached(),
    'AFTER_SEGMENT_COMMIT': NotReached(),
    # The end of a run is written; the engine dies before it tells anyone: the end stands.
    'AFTER_RUN_END_BEFORE_NOTICE': Effect(worker_replaced=True, lost_attempts=0, lost_wake_ups=0),
}

APPROVER: Final = 'ops'

BATCH: Final = Batch(
    batch_id='b1',
    orders=(
        Order(order_id='o1', items=('a', 'b', 'c'), damaged_item=None),
        Order(order_id='o2', items=('d', 'e'), damaged_item=None),
        Order(order_id='o3', items=('f', 'g', 'h'), damaged_item='g'),
    ),
)
EXPECTED_REPORT: Final = BatchReport(batch_id='b1', shipped=('o1', 'o2'), failed=(('o3', 'PACK_FAILED'),))
EXPECTED_EFFECTS: Final = {
    'price': {'b1'},
    'reserve': {'o1', 'o2', 'o3'},
    'pack': {'o1:a', 'o1:b', 'o1:c', 'o2:d', 'o2:e', 'o3:f', 'o3:h'},
    'seal': {'o1', 'o2'},
    'ship': {'o1', 'o2'},
    'summary': {'b1'},
}
NORMAL_STARTS: Final = {
    ('price', 'b1'): 2,
    **{('reserve', o): 1 for o in ('o1', 'o2', 'o3')},
    **{('dbstep', o): 1 for o in ('o1', 'o2', 'o3')},
    **{('pack', k): 1 for k in ('o1:a', 'o1:b', 'o1:c', 'o2:d', 'o2:e', 'o3:f', 'o3:g', 'o3:h')},
    ('seal', 'o1'): 1,
    ('seal', 'o2'): 1,
    ('ship', 'o1'): 1,
    ('ship', 'o2'): 1,
    ('summary', 'b1'): 1,
}
"""The body starts of a run without a crash: the price body twice (a declared error, then the prices), the damaged
item's body once (it fails before it applies an effect), and one start for every other body."""
ORDER_STEP_RESERVE: Final = 1
ORDER_STEP_PACK_CHILD: Final = 3
ORDER_STEP_SHIP: Final = 5
"""The step numbers in the durable fulfil_order: reserve (1), the database step (2), the child graph (3), the
approval wait (4), ship (5)."""


async def order_ref(
    app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef, order_id: str
) -> perennial.AnyWorkflowRunRef | None:
    run_id = await inv.step_run_id(app, root, f'order_{order_id}', prog.fulfil_order)
    return None if run_id is None else prog.fulfil_order.ref(run_id)


async def drive(rt: perennial.TestRuntime, prog: Program, root: perennial.AnyWorkflowRunRef) -> inv.WorkflowWaitOutcome:
    """Run the engine until idle, send each sound order its approval once its run exists, and advance the clock past
    the death span, until the batch ends. Gives the end of the batch."""
    signaled: set[str] = set()
    for _ in range(DRIVE_ROUNDS):
        idle = await rt.run_until_idle(max_items=IDLE_STEPS)
        # guarantee: P8-11
        assert isinstance(idle, perennial.Ok), idle
        for order in BATCH.orders:
            if order.damaged_item is not None or order.order_id in signaled:
                continue
            ref = await order_ref(rt.app, prog, root, order.order_id)
            if ref is None:
                continue
            sent = await rt.app.signal(ref, Approved(approver=APPROVER), match_key=order.order_id)
            # guarantee: D04p
            assert isinstance(sent, perennial.Signaled), f'signal to {order.order_id}: {sent}'
            signaled.add(order.order_id)
        end = await rt.app.wait(root, max_wait=timedelta(0))
        if not isinstance(end, perennial.StillOpen):
            return end
        advanced = await rt.clock.advance(RECOVERY_ADVANCE)
        # guarantee: D56p
        assert isinstance(advanced, perennial.Ok), advanced
    raise AssertionError(f'the batch is not ended after {DRIVE_ROUNDS} rounds')


async def task_runs_of(app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The task run of every body of the program, by `<body>:<key>`."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key

    async def add(
        label: str, run_id: perennial.TaskRunId | perennial.WorkflowRunId | None, definition: inv.AnyDefinition
    ) -> None:
        # guarantee: W8
        assert run_id is not None, f'{label}: no run'
        runs[label] = inv.ref_of_definition(definition, run_id)

    await add('price:b1', await inv.step_run_id(app, root, 'price', prog.price_batch), prog.price_batch)
    await add('summary:b1', await inv.step_run_id(app, root, 'report', prog.summarize), prog.summarize)
    for order in BATCH.orders:
        ref = await order_ref(app, prog, root, order.order_id)
        assert ref is not None
        await add(f'reserve:{order.order_id}', await inv.step_run_id(app, ref, ORDER_STEP_RESERVE, prog.reserve_stock), prog.reserve_stock)
        graph_id = await inv.step_run_id(app, ref, ORDER_STEP_PACK_CHILD, prog.pack_order)
        # guarantee: RR1
        assert graph_id is not None
        graph = prog.pack_order.ref(graph_id)
        for item in order.items:
            await add(f'pack:{order.order_id}:{item}', await inv.step_run_id(app, graph, f'pack_{item}', prog.pack_item), prog.pack_item)
        if order.damaged_item is None:
            await add(f'seal:{order.order_id}', await inv.step_run_id(app, graph, 'seal', prog.seal_box), prog.seal_box)
            await add(f'ship:{order.order_id}', await inv.step_run_id(app, ref, ORDER_STEP_SHIP, prog.ship_order), prog.ship_order)
    return runs


async def count_lost_attempts(
    app: perennial.AsyncPerennial, runs: dict[str, Any], *, expected_code: perennial.BuiltInCode,  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    expected_ended_by: perennial.EndedBy,
) -> tuple[int, dict[str, set[int]]]:
    """history_matches_effects: every attempt before the last of a run ended by the exact expected loss code and
    ended_by (or is the declared pricing error of attempt 1); the last attempt completed (or is the damaged item's
    declared error). Gives the number of attempts that a loss ended and the lost attempt numbers by `<body>:<key>`."""
    lost = 0
    lost_by_label: dict[str, set[int]] = {}
    for label, run in runs.items():
        facts = await inv.attempts(app, run)
        assert all(isinstance(a, perennial.AttemptEnded) for a in facts), f'{label}: {facts}'
        for attempt in facts[:-1]:
            end = attempt.end
            if isinstance(end, perennial.AttemptFailed):
                assert label == 'price:b1' and attempt.number == 1, f'{label}: attempt {attempt.number} failed before the last'
            else:
                assert isinstance(end, perennial.AttemptEndedByEngine), f'{label}: {attempt}'
                assert end.code is expected_code, f'{label}: {attempt}'
                assert end.ended_by is expected_ended_by, f'{label}: {attempt}'
                lost += 1
                lost_by_label.setdefault(label, set()).add(attempt.number)
        last = facts[-1].end
        if label == 'pack:o3:g':
            assert isinstance(last, perennial.AttemptFailed), f'{label}: {facts[-1]}'
        else:
            assert isinstance(last, perennial.AttemptCompleted), f'{label}: {facts[-1]}'
    return lost, lost_by_label


def db_rows(url: str) -> dict[str, int]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(f'SELECT key, count(*) FROM {DB_ROWS_TABLE} GROUP BY key').fetchall()
    return {key: count for key, count in rows}


def point_params() -> list[pytest.ParameterSet]:
    """One test per crash point that the program reaches, with what the crash leaves."""
    return [
        pytest.param(perennial.CrashPoint[name], effect, id=name)
        for name, effect in EFFECT_OF_POINT.items()
        if isinstance(effect, Effect)
    ]


async def live_worker_ids(app: perennial.AsyncPerennial) -> set[perennial.WorkerId]:
    health = await app.ops.health()
    assert isinstance(health, perennial.Found), health
    return {w.id for w in health.value.workers if w.state is perennial.WorkerStateCode.LIVE}


async def workflow_runs_of(
    app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef
) -> list[perennial.AnyWorkflowRunRef]:
    """The batch, each order, and each order's child graph."""
    runs: list[perennial.AnyWorkflowRunRef] = [root]
    for order in BATCH.orders:
        ref = await order_ref(app, prog, root, order.order_id)
        assert ref is not None
        runs.append(ref)
        graph_id = await inv.step_run_id(app, ref, ORDER_STEP_PACK_CHILD, prog.pack_order)
        assert graph_id is not None
        runs.append(prog.pack_order.ref(graph_id))
    return runs


def test_flt_07_the_specification_names_every_crash_point() -> None:
    """A new crash point must get a row in the table of what it leaves behind, so that no point goes unswept."""
    assert {point.name for point in perennial.CrashPoint} == set(EFFECT_OF_POINT)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('point', 'effect'), point_params())
async def test_flt_07_the_engine_dies_at_each_commit_point_and_the_batch_ends_the_same(
    scenario: Scenario, point: perennial.CrashPoint, effect: Effect, monkeypatch: pytest.MonkeyPatch
) -> None:
    prog = program()
    monkeypatch.setenv('DATABASE_URL', scenario.url)
    with psycopg.connect(scenario.url, autocommit=True) as connection:
        connection.execute(DB_ROWS_SCHEMA)
    created = await perennial.TestRuntime.create(prog.definitions, url=scenario.url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        workers_before = await live_worker_ids(rt.app)
        rt.crash_at(point)
        started = await rt.app.start(prog.fulfil_batch, BATCH)
        match started:
            case perennial.Started():
                assert not effect.start_reply_lost, f'{point.name}: the reply of the start was not lost: {started}'
            case perennial.MaybeStarted(reason=perennial.LostReply()):
                assert effect.start_reply_lost, f'{point.name}: the reply of the start was lost: {started}'
            case _:
                raise AssertionError(f'{point.name}: start answered {started}')
        root = started.run
        end = await drive(rt, prog, root)
        workers_after = await live_worker_ids(rt.app)

        # outcome_everywhere: the batch and each order read their specified end on every surface.
        assert end == perennial.Completed(EXPECTED_REPORT), end
        await inv.check_workflow_end(rt.app, root, perennial.RunEndKind.COMPLETED, end)
        for order_id in ('o1', 'o2'):
            ref = await order_ref(rt.app, prog, root, order_id)
            assert ref is not None, f'{order_id}: no run'
            await inv.check_workflow_end(
                rt.app, ref, perennial.RunEndKind.COMPLETED, perennial.Completed(Shipment(order_id=order_id, approver=APPROVER))
            )
        o3 = await order_ref(rt.app, prog, root, 'o3')
        assert o3 is not None, 'o3: no run'
        await inv.check_workflow_end(rt.app, o3, perennial.RunEndKind.FAILED, PackFailed(order_id='o3'))

        # The crash fired where the point says: a fresh worker took over (or the child process died).
        replaced = await live_worker_ids(rt.app) != workers_before
        assert replaced == effect.worker_replaced, f'{point.name}: worker replaced {replaced}, expected {effect.worker_replaced}'

        # history_matches_effects: the attempts that a loss ended.
        runs = await task_runs_of(rt.app, prog, root)
        expected_loss_code = (
            perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
            if effect.worker_replaced else perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS
        )
        expected_ended_by = perennial.EndedBy.RECOVERY if effect.worker_replaced else perennial.EndedBy.WORKER
        lost, lost_by_label = await count_lost_attempts(
            rt.app, runs, expected_code=expected_loss_code, expected_ended_by=expected_ended_by
        )
        assert lost == effect.lost_attempts, f'{point.name}: {lost} lost attempts, expected {effect.lost_attempts}'

        # effects_once, bodies_bounded: the specified effects once; each repeated effect and each extra task body start
        # belongs to a lost attempt of its own key. The database step body has no attempt: its starts are counted here,
        # and only the point that kills it before its commit runs it again.
        repeats = inv.check_effects_once_after_crash(scenario.url, EXPECTED_EFFECTS, lost_by_label=lost_by_label)
        extra = inv.check_body_starts_after_crash(
            scenario.url, NORMAL_STARTS, lost_by_label=lost_by_label,
            may_start_fewer=frozenset({('price', 'b1')}), attemptless_bodies=frozenset({'dbstep'}),
        )
        db_extra = sum(count - 1 for count in Counter(s.key for s in ledger.body_starts(scenario.url, 'dbstep')).values())
        assert db_extra == effect.extra_database_steps, f'{point.name}: {db_extra} extra database step starts'
        assert repeats <= extra, f'{repeats} repeated effects but {extra} extra task body starts'

        # The workers of the lost attempts.
        assert extra <= lost, f'{extra} extra task body starts but {lost} lost attempts'
        for label, run in runs.items():
            for attempt in (await inv.attempts(rt.app, run))[:-1]:
                if isinstance(attempt.end, perennial.AttemptFailed):
                    continue
                if effect.worker_replaced:
                    assert attempt.worker in workers_before and attempt.worker not in workers_after, (
                        f'{point.name}: {label} lost on worker {attempt.worker}, before {workers_before}, after {workers_after}'
                    )
                else:
                    assert attempt.worker in workers_after, (
                        f'{point.name}: {label} lost on worker {attempt.worker}, live {workers_after}'
                    )

        # Each extra body start belongs to the exact task run key and attempt whose earlier attempt a loss ended at
        # this crash point; a retry after a lost body start starts that same key; a missing price start is attempt 1.
        starts = ledger.body_starts(scenario.url)
        for label in runs:
            body, key = label.split(':', 1)
            facts = await inv.attempts(rt.app, runs[label])
            attempt_numbers = {a.number for a in facts}
            starts_here = [s for s in starts if s.body == body and s.key == key]
            assert len({s.attempt for s in starts_here}) == len(starts_here), f'{point.name}: {label} started twice in one attempt: {starts_here}'
            assert all(s.attempt in attempt_numbers for s in starts_here), f'{point.name}: {label} start attempt not in attempts: {starts_here}'
            for lost_number in lost_by_label.get(label, set()):
                if any(s.attempt == lost_number for s in starts_here):
                    assert any(s.attempt == lost_number + 1 for s in starts_here), (
                        f'{point.name}: {label} attempt {lost_number} started its body and was lost, but attempt '
                        f'{lost_number + 1} has no body start: {starts_here}'
                    )
            normal = NORMAL_STARTS[(body, key)]
            if len(starts_here) < normal:
                assert (body, key) in frozenset({('price', 'b1')}) and len(starts_here) == normal - 1, (
                    f'{point.name}: {label} started {len(starts_here)}, expected {normal}: {starts_here}'
                )
                assert {s.attempt for s in starts_here} == {2}, f'{point.name}: {label} missing start is attempt 1: {starts_here}'
            elif len(starts_here) > normal:
                explained = [
                    num for num in lost_by_label.get(label, set())
                    if any(s.attempt == num for s in starts_here)
                ]
                assert len(starts_here) - normal == len(explained), (
                    f'{point.name}: {label} has {len(starts_here) - normal} extra starts without a lost body attempt: '
                    f'{starts_here}, lost {lost_by_label.get(label, set())}'
                )
        first_effects = {(e.effect, e.key): e for e in ledger.effects(scenario.url)}
        for repeat in ledger.repeats(scenario.url):
            label = f'{repeat.effect}:{repeat.key}'
            assert repeat.attempt - 1 in lost_by_label.get(label, set()), (
                f'{point.name}: repeat of {label} in attempt {repeat.attempt} does not repeat a lost attempt'
            )
            original = first_effects[(repeat.effect, repeat.key)]
            assert original.attempt == repeat.attempt - 1, (
                f'{point.name}: repeat of {label} in attempt {repeat.attempt}, first apply in attempt {original.attempt}'
            )

        # The wake-ups that WORKER_LOST ended, and the ones whose child process died on a worker that lives on.
        lost_wake_ups = 0
        crashed_wake_ups = 0
        for run in await workflow_runs_of(rt.app, prog, root):
            wake_ups = inv.events_of(await inv.history(rt.app, run), perennial.WakeUpEndedEvent)
            for event in wake_ups:
                if event.ended_how not in inv.WAKE_UP_LOSS_CODES:
                    continue
                if point.name == 'CHILD_PROCESS_DIES_IN_WAKE_UP':
                    assert event.ended_how is perennial.WakeUpEndCode.CRASHED_ALONE_IN_FRESH_CHILD_PROCESS, f'{point.name}: {event}'
                    assert event.worker in workers_after, f'{point.name}: the worker {event.worker} of the dead child lives on, after {workers_after}'
                    crashed_wake_ups += 1
                    continue
                assert event.ended_how is perennial.WakeUpEndCode.WORKER_LOST, f'{point.name}: {event}'
                assert event.worker in workers_before and event.worker not in workers_after, (
                    f'{point.name}: wake-up lost on {event.worker}, before {workers_before}, after {workers_after}'
                )
                assert event.began_at <= event.ended_at, f'{point.name}: {event}'
                lost_wake_ups += 1
        assert lost_wake_ups == effect.lost_wake_ups, f'{point.name}: {lost_wake_ups} lost wake-ups, expected {effect.lost_wake_ups}'
        assert crashed_wake_ups == int(point.name == 'CHILD_PROCESS_DIES_IN_WAKE_UP'), f'{point.name}: {crashed_wake_ups} crashed wake-ups'

        # The database step committed once for every order.
        assert db_rows(scenario.url) == {'o1': 1, 'o2': 1, 'o3': 1}, db_rows(scenario.url)

        # signals_once: each sound order accepted and consumed its one signal; the damaged order got none.
        for order_id in ('o1', 'o2', 'o3'):
            ref = await order_ref(rt.app, prog, root, order_id)
            assert ref is not None, f'{order_id}: no run'
            events = await inv.history(rt.app, ref)
            accepted = inv.events_of(events, perennial.SignalAcceptedEvent)
            consumed = inv.events_of(events, perennial.SignalConsumedEvent)
            assert (len(accepted), len(consumed)) == ((0, 0) if order_id == 'o3' else (1, 1)), (order_id, accepted, consumed)
        await inv.check_no_stuck_run(rt.app)
