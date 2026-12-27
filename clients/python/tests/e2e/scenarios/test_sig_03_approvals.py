# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-03: expense approval. Signal-wait nodes with match keys and timeouts, a sleep node, buffered and
duplicate signals, a buffer that is full, and a signal that no node consumes."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta
from typing import Any, Final, Never

import psycopg
import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    step_record_times,
)
from tests.e2e.scenarios.helpers_f import start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.helpers_run_lock import run_lock_held, wait_for_step_at_rest
from tests.e2e.scenarios.programs.approvals import (
    COOL_OFF,
    Audited,
    Done,
    Expense,
    FinanceApproval,
    ManagerApproval,
    Payment,
    RaceDone,
    RaceIn,
    RaceSignal,
    program,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.ss_support import uuid_of

MODE_PARAMS: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
E1: Final = 'E1'
E2: Final = 'E2'
EB: Final = 'EB'
RACE_RUNS: Final = 16
RACE_TIMEOUT_MS: Final = 400
RACE_OFFSETS: Final = (-0.060, -0.020, -0.005, 0.0, 0.005, 0.020, 0.060)
EQUAL_TIMEOUT_MS: Final = 1500
EQUAL_LABEL: Final = 'equal-time'


def signal_wait_due(url: str, runs: list[perennial.AnyWorkflowRunRef]) -> dict[str, datetime]:
    ids = [uuid_of(run) for run in runs]
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT workflow_run_id, due_at FROM perennial.perennial_workflow_run_steps '
            'WHERE workflow_run_id = ANY(%s::uuid[]) AND kind = 6',
            (ids,),
        ).fetchall()
    return {str(row[0]): row[1] for row in rows}


async def check_wait_timed_out[S: perennial.Signal[Never]](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str, signal: type[S]
) -> None:
    """The signal wait `node` failed because no signal came in its time."""
    assert isinstance(run, perennial.GraphRunRef), run
    read = await app.step(run, node, signal)
    assert isinstance(read, perennial.Found), (node, read)
    outcome = read.value.outcome
    assert isinstance(outcome, perennial.NotCompleted), (node, outcome)
    assert isinstance(outcome.reason, perennial.BuiltInFailure), (node, outcome)
    assert outcome.reason.code is perennial.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, (node, outcome)


def sleep_due(url: str, run: perennial.AnyWorkflowRunRef) -> datetime | None:
    """When the one sleep node of `run` is due (step kind 5)."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT due_at FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = %s::uuid AND kind = 5',
            (uuid_of(run),),
        ).fetchone()
    return row[0] if row is not None else None


async def node_facts(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str) -> perennial.StepFacts:
    facts = [s for s in await inv.steps(app, run) if getattr(s, 'node', None) == node]
    # guarantee: G03p
    assert len(facts) == 1, f'{node}: {facts}'
    return facts[0]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.approvals:app_{mode.value}', name='w1')
    buffered, duplicate = perennial.SignalDelivery.BUFFERED, perennial.SignalDelivery.DUPLICATE
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        run = await start_workflow(app, prog.expense_approval, Expense(expense_id=E1))
        await wait_body_started(url, 'submit', {E1}, what='submit standing at its gate')

        # 1. Signals before the manager node is ready are buffered; the same dedup key is a duplicate; a signal of
        # another match key stays in the buffer.
        approval = ManagerApproval(approver='manager-a')
        sent = await app.signal(run, approval, match_key=E1, dedup_key='m1')
        # guarantee: G05p
        assert isinstance(sent, perennial.Signaled) and sent.sent.delivery is buffered, sent
        again = await app.signal(run, approval, match_key=E1, dedup_key='m1')
        assert isinstance(again, perennial.Signaled) and again.sent.delivery is duplicate, again
        other = await app.signal(run, ManagerApproval(approver='manager-b'), match_key=E2)
        assert isinstance(other, perennial.Signaled) and other.sent.delivery is buffered, other

        # 2. A second run: the finance buffer of one holds one signal; the second is refused.
        second = await start_workflow(app, prog.expense_approval, Expense(expense_id=EB))
        await wait_body_started(url, 'submit', {EB}, what='the second submit standing at its gate')
        first_finance = await app.signal(second, FinanceApproval(approver='finance-a'))
        # guarantee: R14p
        assert isinstance(first_finance, perennial.Signaled) and first_finance.sent.delivery is buffered, first_finance
        full = await app.signal(second, FinanceApproval(approver='finance-b'))
        # guarantee: R15p
        assert isinstance(full, perennial.NotSignaled) and isinstance(full.reason, perennial.SignalBufferFull), full

        # 3. Open the first run; it ends. The second run is cancelled (its submit never ran).
        ledger.open_gate(url, f'submit:{E1}')
        end = await wait_end(app, run)
        # guarantee: E06p
        assert end == perennial.Completed(Payment(expense_id=E1, approver='manager-a')), end
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        cancelled = await app.cancel(second, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='buffer test done')
        assert isinstance(cancelled, perennial.Applied), cancelled
        second_end = await wait_end(app, second)
        assert isinstance(second_end, perennial.NotCompleted) and isinstance(second_end.reason, perennial.Cancelled), second_end
        assert second_end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, second_end
        await inv.check_workflow_not_completed(
            app, second, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
        )
        ledger.open_gate(url, f'submit:{EB}')

        # Nodes: finance timed out with SIGNAL_WAIT_TIMED_OUT, book skipped, the sleep node waited its length from
        # the manager end, audit ran after both ends and read its outcome.
        finance_facts = await node_facts(app, run, 'finance')
        assert isinstance(finance_facts, perennial.StepEnded) and finance_facts.end is perennial.RunEndKind.FAILED, finance_facts
        await check_wait_timed_out(app, run, 'finance', FinanceApproval)
        assert isinstance(run, perennial.GraphRunRef), run
        manager = await app.step(run, 'manager', ManagerApproval)
        assert isinstance(manager, perennial.Found) and manager.value.outcome == perennial.Completed(approval), manager
        book = await node_facts(app, run, 'book')
        assert isinstance(book, perennial.StepSkipped), book
        events = await inv.history(app, run)
        manager_number = (await node_facts(app, run, 'manager')).number
        manager_ended_at = max(
            at for at, e in events
            if isinstance(e, perennial.StepRecordedEvent) and e.step == manager_number
            and e.state is perennial.StepStateCode.SUCCEEDED
        )
        sleep_number = (await node_facts(app, run, 'cool_off')).number
        records = [
            (at, e.state) for at, e in events
            if isinstance(e, perennial.StepRecordedEvent) and e.step == sleep_number
        ]
        began = min(at for at, _ in records)
        ended_records = [at for at, state in records if state is perennial.StepStateCode.SUCCEEDED]
        # guarantee: G02p
        assert len(ended_records) == 1, f'cool_off succeeded {len(ended_records)} times: {records}'
        ended = ended_records[0]
        assert began >= manager_ended_at, (began, manager_ended_at)
        assert ended - manager_ended_at >= COOL_OFF - timedelta(0), f'the sleep node ended after {ended - manager_ended_at}'
        assert ended - began >= COOL_OFF - timedelta(0), f'the sleep node ended after {ended - began}'
        audit_step = await app.step(run, 'audit', prog.audit)
        assert isinstance(audit_step, perennial.Found) and audit_step.value.outcome == perennial.Completed(Audited(expense_id=E1)), audit_step
        node_steps = {getattr(step, 'node', None): step for step in await inv.steps(app, run)}
        assert {'manager', 'cool_off', 'pay', 'audit', 'book'} <= set(node_steps), node_steps
        for node_id in ('manager', 'cool_off', 'pay', 'audit'):
            read = node_steps[node_id]
            assert isinstance(read, perennial.StepEnded), (node_id, read)
            assert read.end is perennial.RunEndKind.COMPLETED, (node_id, read)
        assert isinstance(node_steps['book'], perennial.StepSkipped), node_steps['book']

        # signals_once: the accepted signals of the first run, the consumed one, the one of the other key left over;
        # the second run's one buffered FinanceApproval is left unconsumed at its end.
        accepted = inv.events_of(events, perennial.SignalAcceptedEvent)
        assert [a.delivery for a in accepted] == [buffered, buffered], accepted
        assert len(inv.events_of(events, perennial.SignalConsumedEvent)) == 1
        assert len(inv.events_of(events, perennial.SignalNotConsumedAtEndEvent)) == 1
        await inv.check_signals_once(app, second, [(buffered, inv.SignalResolution.NOT_CONSUMED_AT_END)])
        assert len(inv.events_of(await inv.history(app, second), perennial.SignalNotConsumedAtEndEvent)) == 1

        # outcome_everywhere, effects_once, bodies_bounded, history_matches_effects, lineage, no_stuck_run.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_origins: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_ends: dict[tuple[str, str], object] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label, target, node_id, task, key in (
            ('E1', run, 'submit', prog.submit, E1),
            ('E1', run, 'pay', prog.pay, E1),
            ('E1', run, 'audit', prog.audit, E1),
            ('EB', second, 'submit', prog.submit, EB),
        ):
            node_step = await app.step(target, node_id, task)
            assert isinstance(node_step, perennial.Found), (label, node_id, node_step)
            facts = node_step.value.facts
            assert isinstance(facts, (perennial.StepOpen, perennial.StepEnded)), (label, node_id, facts)
            run_facts = facts.run
            assert isinstance(run_facts, perennial.StepHasRun), (label, node_id, facts)
            assert isinstance(run_facts.run_id, perennial.TaskRunId), (label, node_id, facts)
            ref = task.ref(run_facts.run_id)
            task_runs[(node_id, key)] = ref
            task_origins[(node_id, key)] = perennial.SentByRun(run_id=target.id, step=facts.number)
        for key, ref in task_runs.items():
            await inv.check_origin(app, ref, task_origins[key])
        task_ends[('submit', E1)] = perennial.Completed(Done(stage='submit', label=E1))
        task_ends[('pay', E1)] = perennial.Completed(Payment(expense_id=E1, approver='manager-a'))
        task_ends[('audit', E1)] = perennial.Completed(Audited(expense_id=E1))
        task_reads: list[tuple[Any, object]] = [(run, end)]
        for key, expected in task_ends.items():
            waited = await app.wait(task_runs[key], max_wait=timedelta(0))
            assert waited == expected, (key, waited, expected)
            task_reads.append((task_runs[key], expected))
        await check_attempts_match_ledger(app, url, task_runs)
        second_waited = await app.wait(second, max_wait=timedelta(0))
        task_reads.append((second, second_waited))
        await check_fresh_app_reads(prog.definitions, url, task_reads)
        inv.check_effects_once(url, {'submit': {E1}, 'pay': {E1}, 'audit': {E1}})
        inv.check_body_starts(url, {('submit', E1): 1, ('submit', EB): 1, ('pay', E1): 1, ('audit', E1): 1})
        await inv.check_no_stuck_run(app)



@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_03_a_signal_racing_a_signal_wait_timeout_gives_exactly_one_outcome(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.approvals:app_{mode.value}'
    url = scenario.url
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        runs: list[perennial.AnyWorkflowRunRef] = []
        labels: list[str] = []
        offsets: list[float] = []
        for index in range(RACE_RUNS):
            label = f'race-{index}'
            offset = RACE_OFFSETS[index % len(RACE_OFFSETS)]
            run = await start_workflow(app, prog.signal_race, RaceIn(label=label, timeout_ms=RACE_TIMEOUT_MS))
            runs.append(run)
            labels.append(label)
            offsets.append(offset)

        async def all_due() -> dict[str, datetime] | None:
            due = signal_wait_due(url, runs)
            return due if len(due) == len(runs) else None

        due_by_run = await wait_until(all_due, bound=STEP_BOUND, what='the signal-wait nodes of the race runs open')
        now_db = await database_time(app)
        now_mono = time.monotonic()

        async def send_at(run: perennial.AnyWorkflowRunRef, label: str, due: datetime, offset: float) -> perennial.sets.SignalOutcome[perennial.SignalSent]:
            target = now_mono + (due - now_db).total_seconds() + offset
            delay = target - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            return await app.signal(run, RaceSignal(label=label), match_key=label)

        answers = await asyncio.gather(
            *(
                send_at(run, label, due_by_run[str(uuid_of(run))], offset)
                for run, label, offset in zip(runs, labels, offsets, strict=True)
            )
        )
        for run, label, answer in zip(runs, labels, answers, strict=True):
            end = await wait_end(app, run, bound=STEP_BOUND)
            assert end == perennial.Completed(RaceDone(label=label)), (label, end)
            facts = await node_facts(app, run, 'wait')
            assert isinstance(facts, perennial.StepEnded), (label, facts)
            events = await inv.history(app, run)
            consumed = inv.events_of(events, perennial.SignalConsumedEvent)
            accepted = inv.events_of(events, perennial.SignalAcceptedEvent)
            wait_states = [
                e.state for _, e in events
                if isinstance(e, perennial.StepRecordedEvent) and e.step == facts.number
                and e.state in (perennial.StepStateCode.SUCCEEDED, perennial.StepStateCode.FAILED)
            ]
            # guarantee: G04p
            assert len(wait_states) == 1, (label, wait_states)
            if facts.end is perennial.RunEndKind.COMPLETED:
                # guarantee: G04p
                assert len(consumed) == 1 and consumed[0].step == facts.number, (label, events)
                assert isinstance(answer, perennial.Signaled), (label, answer)
                assert len(accepted) == 1, (label, accepted)
                await inv.check_signals_once(app, run, [(accepted[0].delivery, inv.SignalResolution.CONSUMED)])
            else:
                assert facts.end is perennial.RunEndKind.FAILED, (label, facts)
                # guarantee: G04p
                assert consumed == [], (label, events)
                # guarantee: G04p
                await check_wait_timed_out(app, run, 'wait', RaceSignal)
                if isinstance(answer, perennial.Signaled):
                    assert len(accepted) == 1, (label, accepted)
                    assert accepted[0].delivery is perennial.SignalDelivery.BUFFERED, (label, accepted)
                    await inv.check_signals_once(app, run, [(accepted[0].delivery, inv.SignalResolution.NOT_CONSUMED_AT_END)])
                else:
                    assert accepted == [], (label, accepted)

        equal = await start_workflow(
            app, prog.signal_race, RaceIn(label=EQUAL_LABEL, timeout_ms=EQUAL_TIMEOUT_MS)
        )

        async def equal_due() -> datetime | None:
            due = signal_wait_due(url, [equal])
            return due.get(str(uuid_of(equal)))

        due = await wait_until(equal_due, bound=STEP_BOUND, what='the equal-time signal-wait node open')
        worker.kill_tree()

        async def due_passed() -> bool | None:
            now = await database_time(app)
            return True if now >= due + timedelta(milliseconds=50) else None

        await wait_until(
            due_passed, bound=timedelta(milliseconds=EQUAL_TIMEOUT_MS) + STEP_BOUND,
            what='the signal-wait deadline passed with no live worker',
        )
        first = await app.signal(equal, RaceSignal(label=EQUAL_LABEL), match_key=EQUAL_LABEL)
        assert isinstance(first, perennial.Signaled), first
        assert first.sent.delivery is perennial.SignalDelivery.BUFFERED, first
        second = await app.signal(equal, RaceSignal(label=EQUAL_LABEL), match_key=EQUAL_LABEL)
        assert isinstance(second, perennial.NotSignaled) and isinstance(second.reason, perennial.SignalBufferFull), second
        worker2 = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, worker2.pid)
        end = await wait_end(app, equal, bound=STEP_BOUND)
        assert end == perennial.Completed(RaceDone(label=EQUAL_LABEL)), end
        facts = await node_facts(app, equal, 'wait')
        assert isinstance(facts, perennial.StepEnded) and facts.end is perennial.RunEndKind.FAILED, facts
        await check_wait_timed_out(app, equal, 'wait', RaceSignal)
        await inv.check_signals_once(app, equal, [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.NOT_CONSUMED_AT_END)])
        inv.check_effects_once(url, {'race_observe': {label for label in [*labels, EQUAL_LABEL]}})
        await inv.check_no_stuck_run(app)


async def wait_nap_due(app: perennial.AsyncPerennial, url: str, run: perennial.AnyWorkflowRunRef) -> datetime:
    """Wait until the sleep node `nap` of `run` sleeps; give the time at which it is due."""
    await wait_for_step_at_rest(app, run, perennial.StepKind.SLEEP, what='the sleep node asleep')
    due = sleep_due(url, run)
    assert due is not None, 'the sleep node has no due time'
    return due


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_03_a_sleep_node_holds_no_seat_and_no_claim(scenario: Scenario) -> None:
    """The worker has one seat, for the wake-ups of the graph and for the tasks. While the sleep node sleeps, another
    task run takes that seat, and the queues hold no claim of the graph run: only its wake-up at the due time."""
    prog = program(Mode.SHARED_ASYNC)
    url = scenario.url
    worker = scenario.workers.start('tests.e2e.scenarios.programs.approvals:one_seat_app', name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_workflow(app, prog.sleep_then_observe, RaceDone(label='asleep'))
        due = await wait_nap_due(app, url, run)

        sent = await app.send(prog.race_observe, RaceDone(label='beside'))
        assert isinstance(sent, perennial.Sent), sent
        beside = await app.wait(sent.run, max_wait=STEP_BOUND)
        assert beside == perennial.Completed(RaceDone(label='beside')), beside
        (attempt,) = await inv.attempts(app, sent.run)
        assert isinstance(attempt, perennial.AttemptEnded) and attempt.began_at is not None, attempt
        # guarantee: G01p
        assert attempt.began_at < due, f'the one seat was busy until the sleep ended at {due}: {attempt}'

        with psycopg.connect(url, autocommit=True) as connection:
            wake_ups = connection.execute(
                'SELECT state, worker_id, due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s::uuid',
                (uuid_of(run),),
            ).fetchall()
            attempts = connection.execute(
                'SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE workflow_run_id = %s::uuid', (uuid_of(run),)
            ).fetchall()
        assert await database_time(app) < due, 'the queues were read after the sleep'
        # guarantee: G01p
        assert wake_ups == [(1, None, due)], f'the wake-up of the sleeping run is claimed: {wake_ups}'
        # guarantee: G01p
        assert attempts == [], f'the sleeping run has an attempt: {attempts}'

        end = await wait_end(app, run, bound=STEP_BOUND)
        assert end == perennial.Completed(RaceDone(label='asleep')), end
        inv.check_effects_once(url, {'race_observe': {'asleep', 'beside'}})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_03_a_sleep_node_that_fired_in_a_lost_wake_up_does_not_fire_again(scenario: Scenario) -> None:
    """The wake-up that fires the sleep node commits the end of the sleep, and its worker dies before the wake-up ends.
    The test holds the lock of the run between those two transactions. The wake-up that replaces the lost one finds the
    sleep fired: the sleep ends once and the next node runs once."""
    prog = program(Mode.SHARED_ASYNC)
    locator = f'tests.e2e.scenarios.programs.approvals:app_{Mode.SHARED_ASYNC.value}'
    url = scenario.url
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        run = await start_workflow(app, prog.sleep_then_observe, RaceDone(label='fired'))
        due = await wait_nap_due(app, url, run)

        async def nap_records() -> list[perennial.StepStateCode]:
            return [state for _, state in await step_record_times(app, run, perennial.StepKind.SLEEP)]

        async with run_lock_held(url, run) as lock:
            await lock.let_one_pass(what='the begin of the wake-up that is due')
            await lock.let_one_pass(what='the transaction that fires the sleep')
            assert await nap_records() == [perennial.StepStateCode.STARTED, perennial.StepStateCode.SUCCEEDED], due
            with psycopg.connect(url, autocommit=True) as connection:
                wake_up = connection.execute(
                    'SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s::uuid', (uuid_of(run),)
                ).fetchall()
            assert wake_up == [(2,)], f'the wake-up that fired the sleep has ended: {wake_up}'
            first.kill_tree()

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        end = await wait_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(RaceDone(label='fired')), end
        await inv.check_lost_wake_ups(app, run, killed_worker)
        records = await nap_records()
        # guarantee: G02p
        assert records == [perennial.StepStateCode.STARTED, perennial.StepStateCode.SUCCEEDED], f'the sleep node fired again: {records}'
        starts = [(start.body, start.key) for start in ledger.body_starts(url)]
        # guarantee: G02p
        assert starts == [('race_observe', 'fired')], f'the node after the sleep started again: {starts}'
        inv.check_effects_once(url, {'race_observe': {'fired'}})
        await inv.check_no_stuck_run(app)
