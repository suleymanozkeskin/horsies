# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-01 (durable): order fulfilment on live workers, a worker killed while one order sleeps and another ships."""
from __future__ import annotations
from datetime import datetime, timedelta, timezone
from typing import Any, Final
import psycopg
import pytest
import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    live_worker_id,
    open_step_of_kind,
    step_numbers_of_kind,
    step_record_times,
    suspended_in_step_of_kind,
    task_status_within,
    wait_for_end,
    wait_for_open_step,
    worker_state,
)
from tests.e2e.scenarios.helpers_f import wait_body_started
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.helpers_run_lock import run_lock_held, wait_for_step_at_rest
from tests.e2e.scenarios.programs import signal_window as win
from tests.e2e.scenarios.mix import send_task, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs import queue_claims as qc
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Label, gate_name
from tests.e2e.scenarios.programs.orders import (
    COOL_OFF,
    PAID_ORDER_WINDOW,
    PAYMENT_WINDOW,
    PaymentAck,
    PaymentConfirmed,
    PaymentExpired,
    OrderInput,
    Program,
    Shipment,
    ShippingFailed,
    program,
    ship_gate,
)
from tests.ss_support import uuid_of
MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
CLAIM_APPS: Final = 'tests.e2e.scenarios.programs.queue_claims'
ORDERS: Final = {
    'A': OrderInput(order_id='A', inventory_busy_once=True, carrier_rejects=False, payment_window=PAID_ORDER_WINDOW),
    'B': OrderInput(order_id='B', inventory_busy_once=False, carrier_rejects=True, payment_window=PAID_ORDER_WINDOW),
    'C': OrderInput(order_id='C', inventory_busy_once=False, carrier_rejects=False, payment_window=PAYMENT_WINDOW),
    'D': OrderInput(order_id='D', inventory_busy_once=False, carrier_rejects=False, payment_window=PAID_ORDER_WINDOW),
}
"""A ships after one InventoryBusy; B is rejected by the carrier; C never gets a payment; D's ship attempt is lost."""
# The specification of DUR-01, written out from the scenario (not read from the program under test).
EXPECTED_EFFECTS: Final = {
    'reserve': {'A', 'B', 'C', 'D'},
    'release': {'B', 'C', 'D'},
    'refund': {'B', 'D'},
    'ship': {'A'},
}
EXPECTED_BODY_STARTS: Final = {
    ('reserve', 'A'): 2, ('reserve', 'B'): 1, ('reserve', 'C'): 1, ('reserve', 'D'): 1,
    ('ship', 'A'): 1, ('ship', 'B'): 1, ('ship', 'D'): 1,
    ('release', 'B'): 1, ('release', 'C'): 1, ('release', 'D'): 1,
    ('refund', 'B'): 1, ('refund', 'D'): 1,
}


async def signal_payment(
    app: perennial.AsyncPerennial, prog: Program, run: perennial.AnyDurableRunRef, order_id: str
) -> perennial.SignalAwaitingReply[PaymentAck]:
    """Signal PaymentConfirmed once the order waits for it (so it is delivered, never buffered); give the reply handle."""
    await wait_for_open_step(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'order {order_id} waiting for its payment')
    sent = await app.signal(run, PaymentConfirmed(payment_id=f'pay-{order_id}'), match_key=order_id)
    # guarantee: D01p
    assert isinstance(sent, perennial.Signaled), f'signal to {order_id}: {sent}'
    return sent.sent


async def read_ack(app: perennial.AsyncPerennial, handle: perennial.SignalAwaitingReply[PaymentAck], order_id: str) -> PaymentAck:
    replied = await app.wait_reply(handle, max_wait=STEP_BOUND)
    # guarantee: D21p
    assert isinstance(replied, perennial.Replied), f'order {order_id}: reply read {replied}'
    # guarantee: D22p
    assert isinstance(replied.value, PaymentAck), replied
    return replied.value


def lost_attempt_is_recovered(facts: inv.AttemptTuple, worker: perennial.WorkerId, subject: str) -> None:
    """crash_traceable: the one attempt ended ATTEMPT_LOST_WITH_WORKER, ended by recovery, on the killed worker."""
    # guarantee: D05p
    assert len(facts) == 1, f'{subject}: {len(facts)} attempts, expected one: {facts}'
    attempt = facts[0]
    # guarantee: R14p
    assert isinstance(attempt, perennial.AttemptEnded), f'{subject}: {attempt}'
    end = attempt.end
    # guarantee: D24p
    assert isinstance(end, perennial.AttemptEndedByEngine), f'{subject}: {end}'
    # guarantee: D25p
    assert end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, f'{subject}: {end}'
    # guarantee: D36p
    assert end.ended_by is perennial.EndedBy.RECOVERY, f'{subject}: {end}'
    assert attempt.worker == worker, f'{subject}: lost on {attempt.worker}, the killed worker is {worker}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_01_orders_pay_cool_off_and_ship_through_a_kill_with_compensation(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.orders:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for order_id, order in ORDERS.items():
            started = await when_range_open(lambda order=order: app.start(prog.process_order, order))
            # guarantee: RR4
            assert isinstance(started, perennial.Started), started
            runs[order_id] = started.run

        # D is paid first: its cool-off ends while A and B are paid, so the kill finds D's ship body at its gate
        # while A and B sleep.
        handles: dict[str, Any] = {'D': await signal_payment(app, prog, runs['D'], 'D')}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key

        async def d_ship_stands() -> bool | None:
            return True if any(s.key == 'D' for s in ledger.body_starts(scenario.url, 'ship')) else None

        await wait_until(d_ship_stands, bound=STEP_BOUND + COOL_OFF, what="D's ship body at its gate")
        for order_id in ('A', 'B'):
            handles[order_id] = await signal_payment(app, prog, runs[order_id], order_id)

        async def cooling_off() -> bool | None:
            for order_id in ('A', 'B'):
                if not await suspended_in_step_of_kind(app, runs[order_id], perennial.StepKind.SLEEP):
                    return None
            return True

        await wait_until(cooling_off, bound=STEP_BOUND, what='A and B asleep in their cool-off')
        a_wake_ups = inv.events_of(await inv.history(app, runs['A']), perennial.WakeUpEndedEvent)
        assert a_wake_ups and a_wake_ups[-1].ended_how is perennial.WakeUpEndCode.RE_ARMED, a_wake_ups
        assert a_wake_ups[-1].ended_at <= datetime.now(timezone.utc), a_wake_ups[-1]
        killed_pids = {p.pid for p in first.descendants()} | {first.pid}
        kill_time = datetime.now(timezone.utc)
        first.kill_tree()
        ship_starts_at_kill = ledger.body_starts(scenario.url, 'ship')
        assert [s.key for s in ship_starts_at_kill] == ['D'], (
            f'only the ship body of D may have started at the kill (the cool-off of A or B ended before it): {ship_starts_at_kill}'
        )
        assert ship_starts_at_kill[0].pid in killed_pids

        second = scenario.workers.start(locator, name='w2')
        replacement_started_at = datetime.now(timezone.utc)
        await live_worker_id(app, second.pid)
        for order_id in ORDERS:
            ledger.open_gate(scenario.url, ship_gate(order_id))  # D's gate opens too: its attempt is gone, no body starts

        ends = {order_id: await wait_for_end(app, run, bound=RECOVERY_BOUND) for order_id, run in runs.items()}

        # The outcomes, from the scenario's specification.
        assert ends['A'] == perennial.Completed(Shipment(order_id='A')), ends['A']
        assert ends['B'] == ShippingFailed(order_id='B'), ends['B']
        assert ends['C'] == PaymentExpired(order_id='C'), ends['C']
        lost = ends['D']
        assert isinstance(lost, perennial.NotCompleted) and isinstance(lost.reason, perennial.FailedOutcomeReturned), lost
        assert lost.reason.code is perennial.BuiltInCode.FAILED_OUTCOME_RETURNED, lost
        assert lost.reason.detail is not None and 'ATTEMPT_LOST_WITH_WORKER' in lost.reason.detail, lost.reason.detail

        # outcome_everywhere: wait, state, history end event, the step of each run, and a fresh app.
        expected_kinds = {
            'A': perennial.RunEndKind.COMPLETED, 'B': perennial.RunEndKind.FAILED, 'C': perennial.RunEndKind.FAILED,
            'D': perennial.RunEndKind.FAILED,
        }
        for order_id, run in runs.items():
            await inv.check_workflow_end(app, run, expected_kinds[order_id], ends[order_id])
        await check_fresh_app_reads(prog.definitions, scenario.url, [(runs[o], ends[o]) for o in ORDERS])

        # The step runs of each order, by position in the program: reserve, then ship, then the compensations.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_steps: dict[str, list[int]] = {}
        for order_id, run in runs.items():
            task_steps[order_id] = await step_numbers_of_kind(app, run, perennial.StepKind.TASK)
        assert [len(task_steps[o]) for o in ORDERS] == [2, 4, 2, 4], task_steps  # A: reserve, ship; B: + release, refund
        # A: reserve, ship. B: reserve, ship, release, refund. C: reserve, release. D: reserve, ship, release, refund.
        layout = {
            'A': (('reserve', prog.reserve_stock), ('ship', prog.ship_order)),
            'B': (('reserve', prog.reserve_stock), ('ship', prog.ship_order), ('release', prog.release_stock), ('refund', prog.refund_payment)),
            'C': (('reserve', prog.reserve_stock), ('release', prog.release_stock)),
            'D': (('reserve', prog.reserve_stock), ('ship', prog.ship_order), ('release', prog.release_stock), ('refund', prog.refund_payment)),
        }
        for order_id, steps in layout.items():
            assert len(task_steps[order_id]) == len(steps), (order_id, task_steps[order_id])
            for number, (body, definition) in zip(task_steps[order_id], steps, strict=True):
                made = await inv.step_run_id(app, runs[order_id], number, definition)
                assert made is not None, f'{order_id} step {number} ({body}) made no run'
                task_runs[(body, order_id)] = definition.ref(made)

        # effects_once, bodies_bounded, history_matches_effects, no_overlap.
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        reserve_attempts = {o: await inv.attempts(app, r) for (b, o), r in task_runs.items() if b == 'reserve'}
        ship_attempts = {o: await inv.attempts(app, r) for (b, o), r in task_runs.items() if b == 'ship'}
        inv.check_tokens_grow(scenario.url, 'reserve', attempts_by_key=reserve_attempts)
        inv.check_tokens_grow(scenario.url, 'ship', attempts_by_key=ship_attempts)
        for order_id, steps in layout.items():
            for number, (body, definition) in zip(task_steps[order_id], steps, strict=True):
                await inv.check_completed_iff_effect(
                    app, scenario.url, runs[order_id], number, definition, effect=body, key=order_id
                )

        # crash_traceable: D's ship attempt; no wake-up end names another worker than the killed one.
        lost_attempt_is_recovered(await inv.attempts(app, task_runs[('ship', 'D')]), killed_worker, 'ship D')
        step = await app.step(runs['D'], task_steps['D'][1], prog.ship_order)
        assert isinstance(step, perennial.Found), step
        cause = step.value.outcome
        assert isinstance(cause, perennial.NotCompleted) and isinstance(cause.reason, perennial.BuiltInFailure), cause
        assert cause.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, cause
        lost_wake_ups = {order_id: await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False) for order_id, run in runs.items()}
        assert lost_wake_ups['A'] == 0, (
            f"A's wake-up ended RE_ARMED before the kill (no seat held), so no wake-up of A reads WORKER_LOST: {lost_wake_ups}"
        )

        # A: reserve attempt 1 ended by the declared error INVENTORY_BUSY, attempt 2 completed.
        reserve_a = await inv.attempts(app, task_runs[('reserve', 'A')])
        assert len(reserve_a) == 2, reserve_a
        first_attempt, second_attempt = reserve_a
        assert isinstance(first_attempt, perennial.AttemptEnded) and isinstance(first_attempt.end, perennial.AttemptFailed), first_attempt
        assert first_attempt.end.error.code == 'INVENTORY_BUSY', first_attempt
        assert isinstance(second_attempt, perennial.AttemptEnded) and isinstance(second_attempt.end, perennial.AttemptCompleted), second_attempt

        # A: the cool-off is one SLEEP step that ran at least COOL_OFF, and it ended after the recovery of the worker.
        records = await step_record_times(app, runs['A'], perennial.StepKind.SLEEP)
        started_at = [at for at, state in records if state is perennial.StepStateCode.STARTED]
        succeeded_at = [at for at, state in records if state is perennial.StepStateCode.SUCCEEDED]
        assert len(started_at) == 1 and len(succeeded_at) == 1, records
        assert succeeded_at[0] - started_at[0] >= COOL_OFF, f'A slept {succeeded_at[0] - started_at[0]}, the cool-off is {COOL_OFF}'
        assert succeeded_at[0] >= kill_time, (succeeded_at[0], kill_time)
        assert succeeded_at[0] >= replacement_started_at, (succeeded_at[0], replacement_started_at)
        assert not await open_step_of_kind(app, runs['A'], perennial.StepKind.SLEEP)

        # signals_once, and the reply of each paid order (the ack carries a time between the signal and the end).
        for order_id in ('A', 'B', 'D'):
            await inv.check_signals_once(app, runs[order_id], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
            ack = await read_ack(app, handles[order_id], order_id)
            events = await inv.history(app, runs[order_id])
            accepted_at = next(at for at, e in events if isinstance(e, perennial.SignalAcceptedEvent))
            ended_at = next(at for at, e in events if isinstance(e, perennial.WorkflowRunEndedEvent))
            assert accepted_at <= ack.recorded_at <= ended_at, (order_id, accepted_at, ack, ended_at)
            assert len(inv.events_of(events, perennial.SignalConsumedEvent)) == 1, events
            assert inv.events_of(events, perennial.SignalNotConsumedAtEndEvent) == [], events
        await inv.check_signals_once(app, runs['C'], [])

        # lineage and no_stuck_run.
        for run in runs.values():
            await inv.check_origin(app, run, perennial.SentByCaller())
        for (body, order_id), task_run in task_runs.items():
            state = await app.state(task_run)
            assert isinstance(state, perennial.Found), state
            number = task_steps[order_id][[b for b, _ in layout[order_id]].index(body)]
            assert state.value.origin == perennial.SentByRun(run_id=runs[order_id].id, step=number), (body, order_id, state.value.origin)
        await inv.check_no_stuck_run(app)


WINDOW_APP: Final = 'tests.e2e.scenarios.programs.signal_window:app'
TIE_TIMEOUT: Final = timedelta(seconds=3)
"""The time of the wait of the tie. The test takes the lock of the run before it passes, and reads that it did. Measured
with three test files at a time: the test has the lock 2.8 s before it."""


async def _end_of_wait_and_consumed_signal(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind
) -> tuple[int, int]:
    """The positions in the history of the end of the first wait of `kind` and of the one consumed signal."""
    events = [event for _, event in await inv.history(app, run)]
    ended = [
        i for i, e in enumerate(events)
        if isinstance(e, perennial.StepRecordedEvent) and e.kind is kind and e.state is perennial.StepStateCode.SUCCEEDED
    ]
    consumed = [i for i, e in enumerate(events) if isinstance(e, perennial.SignalConsumedEvent)]
    assert ended and len(consumed) == 1, (ended, consumed)
    return ended[0], consumed[0]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_a_member_end_wins_over_a_signal_in_the_same_window(scenario: Scenario) -> None:
    """The end of the last member of a wait stands at the lock of the run, and then a signal; both pass before the next
    wake-up, which finds them together. The member end wins the wait, and the signal stays in the buffer: the next wait
    takes it."""
    prog = win.program()
    url = scenario.url
    windows = {
        'child': (prog.child_vs_signal, perennial.StepKind.WAIT_FOR_FIRST),
        'step': (prog.step_vs_signal, perennial.StepKind.WAIT_FOR_FIRST),
        'all': (prog.all_vs_signal, perennial.StepKind.WAIT_FOR_ALL),
    }
    worker = scenario.workers.start(WINDOW_APP, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        for label, (waiting, kind) in windows.items():
            started = await when_range_open(lambda w=waiting, i=Label(label=label): app.start(w, i))
            assert isinstance(started, perennial.Started), started
            run = started.run
            # The begin of the member needs the lock too: it has passed when the body stands at its gate.
            await wait_body_started(url, win.GATE_PREFIX, {label}, what=f'{label}: the member standing at its gate')
            await wait_for_step_at_rest(app, run, kind, what=f'{label}: the open wait')
            async with run_lock_held(url, run) as lock:
                ledger.open_gate(url, gate_name(win.GATE_PREFIX, label))
                await lock.wait_for_waiters(1, what=f'{label}: the end of the member')
                signalling = await lock.queue(app.signal(run, win.Nudge(value=label)), what=f'{label}: the signal behind it')
            sent = await signalling
            # guarantee: R14p
            # guarantee: D24p
            assert isinstance(sent, perennial.Signaled) and sent.sent.delivery is perennial.SignalDelivery.BUFFERED, f'{label}: {sent}'
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            # guarantee: R14p
            # guarantee: D24p
            assert end == perennial.Completed(win.ended_by_member(label)), f'{label}: {end}'
            ended, consumed = await _end_of_wait_and_consumed_signal(app, run, kind)
            # guarantee: D24p
            assert ended < consumed, f'{label}: the signal was consumed at {consumed}, the wait ended at {ended}'
            await inv.check_signals_once(app, run, [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.CONSUMED)])
        await inv.check_no_stuck_run(app)


def _due_of_wait(url: str, run: perennial.AnyWorkflowRunRef) -> datetime:
    """The time of the wait for first of `run` (step kind 13)."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT due_at FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = %s::uuid AND kind = 13',
            (uuid_of(run),),
        ).fetchone()
    assert row is not None, f'{run.id} has no wait'
    return row[0]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_a_timer_wins_a_tie_with_a_signal(scenario: Scenario) -> None:
    """The time of a wait passes, and its wake-up stands at the lock of the run; two signals stand behind it. The signals
    pass before the wake-up answers the wait. The timer wins the wait and the first signal stays in the buffer; the buffer
    of one is full, so the second signal is refused."""
    prog = win.program()
    url = scenario.url
    worker = scenario.workers.start(WINDOW_APP, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        timer = win.TimerIn(label='tie', timeout_ms=int(TIE_TIMEOUT.total_seconds() * 1000))
        started = await when_range_open(lambda: app.start(prog.timer_vs_signal, timer))
        assert isinstance(started, perennial.Started), started
        run = started.run
        await wait_for_step_at_rest(app, run, perennial.StepKind.WAIT_FOR_FIRST, what='the open wait with a time')
        due = _due_of_wait(url, run)
        async with run_lock_held(url, run) as lock:
            locked_at = await database_time(app)
            assert locked_at < due, f'the test held the lock at {locked_at}, after the time of the wait {due}'
            await lock.wait_for_waiters(1, what='the wake-up at the time of the wait')
            assert await database_time(app) >= due, f'a wake-up stood at the lock before the time of the wait {due}'
            first = await lock.queue(app.signal(run, win.Nudge(value='first')), what='the first signal behind it')
            second = await lock.queue(app.signal(run, win.Nudge(value='second')), what='the second signal behind it')
        buffered, refused = await first, await second
        # guarantee: D24p
        assert isinstance(buffered, perennial.Signaled) and buffered.sent.delivery is perennial.SignalDelivery.BUFFERED, buffered
        # guarantee: D24p
        assert isinstance(refused, perennial.NotSignaled) and isinstance(
            refused.reason, perennial.SignalBufferFull
        ), f'the full buffer took a second signal: {refused}'
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        # guarantee: D24p
        assert end == perennial.Completed(win.TIMED_OUT), end
        await inv.check_signals_once(
            app, run, [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.NOT_CONSUMED_AT_END)]
        )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_a_queued_step_that_a_killed_worker_claimed_and_never_began_waits_again_and_runs_once(
    scenario: Scenario,
) -> None:
    prog = qc.program()
    holder = scenario.workers.start(f'{CLAIM_APPS}:app_prefetch_long_lease', name='holder')
    async with open_app(prog.definitions, scenario.url) as app:
        holder_id = await live_worker_id(app, holder.pid)
        await send_task(app, prog.hold, qc.HoldIn(key='h'))
        await wait_body_starts(scenario.url, 'hold', 'h', 1)
        run = await start_run(app, prog.run_quick, qc.ClaimIn(key='q'))
        step = await task_step_run(app, run, 1, prog.quick)
        claimed_status = await task_status_within(app, step, perennial.TaskRunStateCode.CLAIMED, bound=STEP_BOUND)
        assert claimed_status == perennial.TaskRunOpen(code=perennial.TaskRunStateCode.CLAIMED), claimed_status
        (claimed,) = await inv.attempts(app, step)
        assert isinstance(claimed, perennial.AttemptOpen) and claimed.began_at is None, claimed

        # The peer recovers the work of the killed worker and takes none of it, so the step keeps the state that the
        # recovery gives it.
        peer = scenario.workers.start(f'{CLAIM_APPS}:app_peer', name='peer')
        await live_worker_id(app, peer.pid)
        holder.kill_tree()
        status = await task_status_within(app, step, perennial.TaskRunStateCode.WAITING, bound=STEP_BOUND)
        # guarantee: D05p
        assert status == perennial.TaskRunOpen(code=perennial.TaskRunStateCode.WAITING), status
        assert await worker_state(app, holder_id) is perennial.WorkerStateCode.DECLARED_DEAD
        # guarantee: D05p
        assert await inv.attempts(app, step) == (), 'the claim of the killed worker is read as an attempt of the step'

        last = scenario.workers.start(f'{CLAIM_APPS}:app_one_seat', name='last')
        last_id = await live_worker_id(app, last.pid)
        ledger.open_gate(scenario.url, qc.hold_gate('h'))
        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(qc.Claimed(key='q')), end
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        (attempt,) = await inv.attempts(app, step)
        # guarantee: D05p
        assert isinstance(attempt, perennial.AttemptEnded) and attempt.number == 1, attempt
        assert isinstance(attempt.end, perennial.AttemptCompleted) and attempt.worker == last_id, attempt
        assert [(s.key, s.attempt) for s in ledger.body_starts(scenario.url, 'quick')] == [('q', 1)]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_01_an_err_return_stops_the_open_steps_before_the_run_fails(scenario: Scenario) -> None:
    from tests.e2e.scenarios.programs.orders import OrderRef

    prog = program(Mode.SHARED_ASYNC)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.orders:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.err_after_start, OrderRef(order_id='E1')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def step_standing() -> bool | None:
            return (
                True
                if any(s.body == 'open_step' and s.key == 'E1' for s in ledger.body_starts(scenario.url))
                else None
            )

        await wait_until(step_standing, bound=STEP_BOUND, what='open_step standing at its gate')
        signaled = await app.signal(run, PaymentConfirmed(payment_id='pay-E1'), match_key='E1')
        assert isinstance(signaled, perennial.Signaled), signaled
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        # guarantee: D36p
        assert end == ShippingFailed(order_id='E1'), end
        step_id = await inv.step_run_id(app, run, 1, prog.open_step)
        assert step_id is not None
        step_ref = prog.open_step.ref(step_id)
        step_end = await wait_for_end(app, step_ref, bound=STEP_BOUND)
        # guarantee: D36p
        assert (
            isinstance(step_end, perennial.NotCompleted)
            and isinstance(step_end.reason, perennial.Cancelled)
            and step_end.reason.code is perennial.CancelCause.CANCELLED_BY_WORKFLOW_ENDING
        ), step_end
        effects = [(e.effect, e.key) for e in ledger.effects(scenario.url)]
        assert ('open_step', 'E1') not in effects, effects
        assert ('open_step_stop', f'E1:{perennial.StopCause.WORKFLOW_RUN_ENDING.value}') in effects, effects
        run_events = await inv.history(app, run)
        run_ended_at = next(at for at, e in run_events if isinstance(e, perennial.WorkflowRunEndedEvent))
        step_attempts = await inv.attempts(app, step_ref)
        assert len(step_attempts) == 1 and isinstance(step_attempts[0], perennial.AttemptEnded), step_attempts
        # guarantee: D36p
        assert step_attempts[0].end.ended_at <= run_ended_at, (step_attempts[0].end.ended_at, run_ended_at)
        await inv.check_no_stuck_run(app)
