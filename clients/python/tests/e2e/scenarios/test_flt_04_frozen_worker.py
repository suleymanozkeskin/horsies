# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
worker, and it writes nothing when it continues."""

from __future__ import annotations

import asyncio
import os
import signal
import time
import uuid
from collections import Counter
from datetime import timedelta
from typing import Any, Final

import psutil
import psycopg
import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.claim_writes import (
    WriteAnswer,
    attempt_claim,
    end_attempt,
    end_inline_attempt,
    end_wake_up,
    inline_attempt,
    wake_up_claim,
)
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.exit_watch import ExitWatch
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS,
    WORKER_STOP_BOUND,
    WorkerProcess,
    live_worker_id,
    open_app,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import (
    check_attempts_match_ledger,
    check_fresh_app_reads,
    describe_run,
    step_numbers_of_kind,
    wait_for_end,
)
from tests.e2e.scenarios.mix import start_run, task_step_run
from tests.e2e.scenarios.programs import batch_import
from tests.e2e.scenarios.programs import ledger_posting as lp
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    LIVENESS_MARGIN,
    SELF_STOP_AFTER,
    Mode,
)

CHILD_KILL_WAIT: Final = timedelta(seconds=5)
"""`CHILD_KILL_WAIT_MICROS` of `core/model/src/core/defaults.rs` (5 s), the child-kill wait of the liveness timing."""
REAPER_PASS_INTERVAL: Final = timedelta(seconds=30)
"""The default `check_interval` of a worker's recovery pass (`core/model/src/core/config/recovery.rs`, 30 s)."""
DEATH_SPAN: Final = SELF_STOP_AFTER + BEAT_INTERVAL + CHILD_KILL_WAIT + LIVENESS_MARGIN
"""`WorkerLivenessTiming::death_span` of `core/worker/src/worker/liveness.rs`: 3 + 1 + 5 + 1 = 10 s."""
RECOVERY_SPAN: Final = DEATH_SPAN + BEAT_INTERVAL + CHILD_KILL_WAIT
"""From the last beat of a worker to the first retry of its attempts at the earliest: the death span, and the settle span
in which a worker that still runs learns of its death (`WorkerLivenessTiming::settle_span`: 1 + 5 = 6 s)."""
IDLE_IN_TRANSACTION_TIMEOUT: Final = timedelta(seconds=IDLE_IN_TRANSACTION_SESSION_TIMEOUT_SECONDS)
"""The `idle_in_transaction_session_timeout` of the scenario database (`harness.py`), 2 s."""
RECOVERY_BOOT_ALLOWANCE: Final = timedelta(seconds=30)
"""The boot allowance of `helpers_a.RECOVERY_BOUND`: 30 s for the replacement worker to start."""
RECOVERY_BOUND: Final = IDLE_IN_TRANSACTION_TIMEOUT + RECOVERY_SPAN + 3 * REAPER_PASS_INTERVAL + RECOVERY_BOOT_ALLOWANCE
"""From SIGSTOP to the recovered attempts: the server idle-transaction timeout, the death and settle spans, three
recovery passes, and the boot allowance of W2."""
LOCK_NS_WORKFLOW_RUN: Final = 1_213_354_823
"""`LOCK_NS_WORKFLOW_RUN` of `core/model/src/core/defaults.rs`: the advisory lock namespace of workflow run serialization."""
RELEASE_WAKE_UP_QUERY: Final = "SELECT a.pid, a.state FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
WHERE l.locktype = 'advisory' AND l.objsubid = 2 AND l.classid::bigint = %s AND l.granted \
  AND a.datname = current_database() AND a.pid <> pg_backend_pid() \
  AND a.query LIKE '%%perennial_release_wake_up%%' ORDER BY a.pid LIMIT 1"
MODE_PARAMS: Final = [
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
    pytest.param(Mode.ISOLATED, id='isolated'),
]
KEYS: Final = tuple(batch_import.item_key(item) for item in batch_import.ITEMS)
POSTING_LOCATOR: Final = 'tests.e2e.scenarios.programs.ledger_posting:app_shared_async'
FROZEN_ENTRY: Final = 'frozen-inline'
FROZEN_POSTED: Final = lp.Posted(
    entry_id=FROZEN_ENTRY, fee='COMPLETED Fee', fx='COMPLETED FxQuote', limits='FEE_SERVICE_BUSY',
    sign='COMPLETED Signed', stamp='COMPLETED Stamped', entry='COMPLETED EntryPosted',
    reject='ENTRY_REJECTED', flaky='COMPLETED EntryFlaked', bad='UNHANDLED_EXCEPTION',
)
DB_STEP_BACKEND_QUERY: Final = """SELECT a.pid FROM pg_stat_activity a
JOIN pg_locks l ON l.pid = a.pid JOIN pg_class c ON c.oid = l.relation
WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
  AND a.state = 'idle in transaction' AND l.locktype = 'relation' AND l.granted
  AND c.relname = 'e2e_ledger_rows' AND l.mode = 'RowExclusiveLock' ORDER BY a.pid LIMIT 1"""


async def wait_db_step_backend(url: str, *, bound: timedelta) -> int:
    """Wait until a backend holds the open transaction of a database step that wrote `e2e_ledger_rows`."""
    deadline = time.monotonic() + bound.total_seconds()
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        while True:
            cursor = await conn.execute(DB_STEP_BACKEND_QUERY)
            row = await cursor.fetchone()
            await cursor.close()
            if row is not None:
                return int(row[0])
            if time.monotonic() >= deadline:
                raise AssertionError(f'the database-step transaction did not open within {bound.total_seconds()} s')
            await asyncio.sleep(0.005)


def worker_tree_pids(worker: WorkerProcess) -> set[int]:
    return {worker.pid} | {process.pid for process in worker.descendants()}


async def read_worker_state(app: perennial.AsyncPerennial, worker_id: perennial.WorkerId) -> perennial.WorkerStateCode | None:
    health = await app.ops.health()
    if not isinstance(health, perennial.Found):
        return None
    for facts in health.value.workers:
        if isinstance(facts, perennial.WorkerFacts) and facts.id == worker_id:
            return facts.state
    return None


async def wait_worker_state(
    app: perennial.AsyncPerennial, worker_id: perennial.WorkerId, target: perennial.WorkerStateCode, *, bound: timedelta, what: str
) -> perennial.WorkerStateCode:
    async def read() -> perennial.WorkerStateCode | None:
        state = await read_worker_state(app, worker_id)
        return state if state is target else None

    return await wait_until(read, bound=bound, what=what)


async def wait_starts(
    url: str, *, prior: int, worker: WorkerProcess, what: str, bound: timedelta = RECOVERY_BOUND
) -> list[ledger.BodyStart]:
    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, 'import')
        new = starts[prior:]
        live = worker_tree_pids(worker)
        if len(new) >= len(KEYS) and all(start.pid in live for start in new):
            return starts
        return None

    return await wait_until(read, bound=bound, what=what)


async def wait_process_exit(worker: WorkerProcess, *, bound: timedelta) -> int:
    async def read() -> int | None:
        return worker.process.poll()

    return await wait_until(read, bound=bound, what=f'the exit of worker {worker.name}')


async def wait_release_wake_up_transaction(url: str, *, bound: timedelta) -> tuple[int, str]:
    """Wait until a backend holds the workflow-run advisory lock inside `perennial_release_wake_up`.

    Gives `(backend_pid, state)` as `pg_stat_activity` reports them."""
    deadline = time.monotonic() + bound.total_seconds()
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        while True:
            cursor = await conn.execute(RELEASE_WAKE_UP_QUERY, (LOCK_NS_WORKFLOW_RUN,))
            row = await cursor.fetchone()
            await cursor.close()
            if row is not None:
                return int(row[0]), str(row[1])
            if time.monotonic() >= deadline:
                raise AssertionError(f'the release wake-up transaction did not open within {bound.total_seconds()} s')
            await asyncio.sleep(0.005)


async def wait_worker_starts(
    url: str, *, worker: WorkerProcess, what: str, bound: timedelta = RECOVERY_BOUND
) -> list[ledger.BodyStart]:
    """Wait until `worker` has started one import body for each key; gives all starts of the ledger."""

    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, 'import')
        live = worker_tree_pids(worker)
        mine = [start for start in starts if start.pid in live]
        return starts if Counter(start.key for start in mine) == Counter(KEYS) else None

    return await wait_until(read, bound=bound, what=what)


async def lock_begun_wake_up_row(
    url: str, workflow_run_id: uuid.UUID, *, bound: timedelta
) -> psycopg.AsyncConnection:
    """Hold the queue row of `workflow_run_id` after `perennial_begin_wake_up` commits.

    The hold blocks `perennial_release_wake_up` at its queue-row lock, after it took X(R). It must start only after
    the begin committed: the begin takes the same queue-row lock first."""
    deadline = time.monotonic() + bound.total_seconds()
    conn = await psycopg.AsyncConnection.connect(url)
    try:
        await conn.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        while True:
            cursor = await conn.execute(
                'SELECT wake_up_state FROM perennial.perennial_workflow_runs WHERE id = %s',
                (workflow_run_id,),
            )
            run = await cursor.fetchone()
            await cursor.close()
            if run is not None and int(run[0]) == 2:
                cursor = await conn.execute(
                    'SELECT 1 FROM perennial.perennial_wake_up_queue '
                    'WHERE workflow_run_id = %s AND state = 2 FOR UPDATE SKIP LOCKED',
                    (workflow_run_id,),
                )
                row = await cursor.fetchone()
                await cursor.close()
                if row is not None:
                    return conn
            if time.monotonic() >= deadline:
                raise AssertionError(f'the wake-up of {workflow_run_id} did not begin within {bound.total_seconds()} s')
            await asyncio.sleep(0.001)
    except BaseException:
        await conn.close()
        raise


async def wait_backend_gone(url: str, backend_pid: int, *, bound: timedelta, what: str) -> None:
    """Wait until no `pg_stat_activity` row has `backend_pid`."""
    deadline = time.monotonic() + bound.total_seconds()
    last: tuple[object, ...] | None = None
    while True:
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
            cursor = await conn.execute(
                'SELECT state, wait_event_type, wait_event, left(query, 100) FROM pg_stat_activity WHERE pid = %s',
                (backend_pid,),
            )
            last = await cursor.fetchone()
            await cursor.close()
        if last is None:
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f'{what}: not reached within {bound.total_seconds()} s; backend {backend_pid}: {last}')
        await asyncio.sleep(0.05)


async def check_step_attempts(app: perennial.AsyncPerennial, step_runs: dict[str, Any], *, w1: perennial.WorkerId, w2: perennial.WorkerId) -> None:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for key, run in step_runs.items():
        facts = await inv.attempts(app, run)
        # guarantee: L3
        assert len(facts) == 2, (key, facts)
        first, second = facts
        # guarantee: L16
        assert isinstance(first, perennial.AttemptEnded) and first.worker == w1, (key, first)
        end = first.end
        # guarantee: RR5
        assert isinstance(end, perennial.AttemptEndedByEngine), (key, end)
        # guarantee: C20
        assert end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, (key, end)
        # guarantee: E1
        assert end.ended_by is perennial.EndedBy.RECOVERY, (key, end)
        # guarantee: L1
        assert isinstance(second, perennial.AttemptEnded) and second.worker == w2, (key, second)
        # guarantee: L6
        assert isinstance(second.end, perennial.AttemptCompleted), (key, second)


async def task_snapshot(app: perennial.AsyncPerennial, step_runs: dict[str, Any]) -> dict[str, tuple[Any, ...]]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    return {key: await inv.attempts(app, run) for key, run in step_runs.items()}


async def replay_late_writes_of_frozen_attempts(starts: list[ledger.BodyStart], url: str) -> None:
    """Make the late write of each frozen attempt with the exact attempt facts it recorded. The retry on W2 holds
    the fence of the operation key already; the effect ledger refuses each stale write and keeps it as a refusal."""
    for start in starts:
        await ledger.apply_effect_at(
            url, 'import', start.key, ledger.AttemptFacts(start.operation_key, start.attempt, start.fencing_token)
        )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_04_frozen_worker_declared_dead_recovers_and_writes_nothing_on_resume(
    scenario: Scenario, mode: Mode
) -> None:
    prog = batch_import.program(mode)
    locator = f'tests.e2e.scenarios.programs.batch_import:app_{mode.value}'
    w1 = scenario.workers.start(locator, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.batch_import, batch_import.BatchIn(batch_import.BATCH_ID, batch_import.ITEMS)))
        assert isinstance(started, perennial.Started), started
        root = started.run
        starts_w1 = await wait_starts(scenario.url, prior=0, worker=w1, what='six import bodies of W1 at the gate')
        assert len(starts_w1) == len(KEYS), starts_w1

        w2 = scenario.workers.start(locator, name='w2')
        w2_id = await live_worker_id(app, w2.pid)

        step_runs = {
            key: await task_step_run(app, root, number, prog.import_item)
            for number, key in enumerate(KEYS, start=1)
        }
        claims_of_w1 = {key: attempt_claim(scenario.url, run) for key, run in step_runs.items()}

        stopped_at = time.monotonic()
        w1.stop_signal(signal.SIGSTOP)
        starts_both = await wait_starts(
            scenario.url, prior=len(KEYS), worker=w2, what='six retried import bodies of W2 at the gate'
        )
        assert time.monotonic() - stopped_at >= RECOVERY_SPAN.total_seconds(), 'an attempt of W1 was retried before the settle span'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        assert Counter(start.key for start in starts_both[: len(KEYS)]) == Counter(KEYS), starts_both
        assert Counter(start.key for start in starts_both[len(KEYS) :]) == Counter(KEYS), starts_both

        # The end write of each frozen attempt of W1, while W2 holds the claim of the retry at its gate: the row is there
        # and it is begun, so only the claim fence of Perennial can refuse the write.
        attempts_at_gate = await task_snapshot(app, step_runs)
        history_at_gate = await inv.history(app, root)
        answers = {key: end_attempt(scenario.url, claim) for key, claim in claims_of_w1.items()}
        # guarantee: C20
        # guarantee: E1
        # guarantee: RR5
        assert answers == dict.fromkeys(KEYS, WriteAnswer.LOST_CLAIM), 'the end write of a frozen attempt was not refused'
        # guarantee: C20
        # guarantee: E1
        # guarantee: RR5
        assert await task_snapshot(app, step_runs) == attempts_at_gate, 'the refused end write changed an attempt'
        assert await inv.history(app, root) == history_at_gate, 'the refused end write changed the history of the run'

        ledger.open_gate(scenario.url, batch_import.IMPORT_GATE)
        end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(batch_import.Batched(count=len(KEYS))), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])

        await check_step_attempts(app, step_runs, w1=w1_id, w2=w2_id)
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        inv.check_body_starts(scenario.url, {('import', key): 2 for key in KEYS})
        inv.check_tokens_grow(scenario.url, 'import')
        await check_attempts_match_ledger(app, scenario.url, {('import', key): run for key, run in step_runs.items()})
        await replay_late_writes_of_frozen_attempts(starts_w1, scenario.url)
        inv.check_refusals(scenario.url, {('import', key, 1) for key in KEYS})
        # The loss of W1 counts its six import attempts too: the root run may hold no wake-up when W1 freezes.
        attempts_before = await task_snapshot(app, step_runs)
        await inv.check_lost_wake_ups(app, root, w1_id, attempts=attempts_before.values())
        await inv.check_no_stuck_run(app)

        effects_before = ledger.effects(scenario.url)
        starts_before = ledger.body_starts(scenario.url, 'import')
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        state = await read_worker_state(app, w1_id)
        assert state is None or state is perennial.WorkerStateCode.DECLARED_DEAD, state
        assert await task_snapshot(app, step_runs) == attempts_before, 'W1 changed an attempt after it resumed'
        assert ledger.effects(scenario.url) == effects_before, 'W1 applied an effect after it resumed'
        assert ledger.body_starts(scenario.url, 'import') == starts_before, 'W1 started a body after it resumed'
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        await inv.check_no_stuck_run(app)

        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        assert w2.leaked_children() == [], f'W2 left child processes: {w2.leaked_children()}'
        await wait_worker_state(
            app, w2_id, perennial.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_frozen_worker_inside_release_wake_up_recovers_after_server_ends_idle_transaction(
    scenario: Scenario,
) -> None:
    """Freeze W1 while it holds X(R) inside `perennial_release_wake_up`, then prove recovery within the derived bound."""
    mode = Mode.SHARED_ASYNC
    prog = batch_import.program(mode)
    locator = 'tests.e2e.scenarios.programs.batch_import:app_shared_async'
    w1 = scenario.workers.start(locator, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(
            lambda: app.start(prog.batch_import, batch_import.BatchIn(batch_import.BATCH_ID, batch_import.ITEMS))
        )
        assert isinstance(started, perennial.Started), started
        root = started.run

        blocker = await lock_begun_wake_up_row(scenario.url, root.id._uuid, bound=RECOVERY_BOUND)
        try:
            backend_pid, state = await wait_release_wake_up_transaction(scenario.url, bound=RECOVERY_BOUND)
            assert state == 'active', state

            stopped_at = time.monotonic()
            w1.stop_signal(signal.SIGSTOP)
            w2 = scenario.workers.start(locator, name='w2')
        finally:
            await blocker.rollback()
            await blocker.close()

        await wait_backend_gone(
            scenario.url, backend_pid, bound=DEATH_SPAN,
            what='the server ends the frozen W1 session before W1 is declared dead',
        )
        remaining = timedelta(seconds=max(0.0, RECOVERY_BOUND.total_seconds() - (time.monotonic() - stopped_at)))
        all_starts = await wait_worker_starts(
            scenario.url, worker=w2, what='six retried import bodies of W2 at the gate', bound=remaining
        )
        elapsed = time.monotonic() - stopped_at
        assert elapsed >= RECOVERY_SPAN.total_seconds(), f'an attempt of W1 was retried before the settle span: {elapsed:.1f} s'
        assert elapsed <= RECOVERY_BOUND.total_seconds(), f'recovery took {elapsed:.1f} s, bound {RECOVERY_BOUND.total_seconds():.1f} s'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        w2_pids = worker_tree_pids(w2)
        w2_starts = [start for start in all_starts if start.pid in w2_pids]
        assert Counter(start.key for start in w2_starts) == Counter(KEYS), all_starts
        w2_id = await live_worker_id(app, w2.pid)

        ledger.open_gate(scenario.url, batch_import.IMPORT_GATE)
        end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(batch_import.Batched(count=len(KEYS))), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])

        step_runs = {
            key: await task_step_run(app, root, number, prog.import_item)
            for number, key in enumerate(KEYS, start=1)
        }
        await check_step_attempts(app, step_runs, w1=w1_id, w2=w2_id)
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        inv.check_body_starts(scenario.url, {('import', key): 2 for key in KEYS})
        inv.check_tokens_grow(scenario.url, 'import')
        await check_attempts_match_ledger(app, scenario.url, {('import', key): run for key, run in step_runs.items()})
        await replay_late_writes_of_frozen_attempts(all_starts[: len(KEYS)], scenario.url)
        inv.check_refusals(scenario.url, {('import', key, 1) for key in KEYS})

        attempts_before = await task_snapshot(app, step_runs)
        await inv.check_lost_wake_ups(app, root, w1_id, attempts=attempts_before.values())
        await inv.check_no_stuck_run(app)
        effects_before = ledger.effects(scenario.url)
        starts_before = ledger.body_starts(scenario.url, 'import')
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        state = await read_worker_state(app, w1_id)
        assert state is None or state is perennial.WorkerStateCode.DECLARED_DEAD, state
        assert await task_snapshot(app, step_runs) == attempts_before, 'W1 changed an attempt after it resumed'
        assert ledger.effects(scenario.url) == effects_before, 'W1 applied an effect after it resumed'
        assert ledger.body_starts(scenario.url, 'import') == starts_before, 'W1 started a body after it resumed'
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        await inv.check_no_stuck_run(app)

        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        assert w2.leaked_children() == [], f'W2 left child processes: {w2.leaked_children()}'
        await wait_worker_state(
            app, w2_id, perennial.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced(
    scenario: Scenario,
) -> None:
    """Freeze W1 while its wake-up runs the inline step `stamp`; W2 replaces it; W1 writes nothing when it resumes."""
    prog = lp.program(Mode.SHARED_ASYNC)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    w1 = scenario.workers.start(POSTING_LOCATOR, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(
            lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=FROZEN_ENTRY))
        )
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def stamp_starts() -> list[ledger.BodyStart]:
            return ledger.body_starts(scenario.url, 'stamp')

        async def first_stamp() -> list[ledger.BodyStart] | None:
            starts = await stamp_starts()
            return starts if len(starts) >= 1 else None

        first = await wait_until(first_stamp, bound=RECOVERY_BOUND, what='the stamp body of W1 at its gate')
        # guarantee: D09p
        assert first[0].attempt == 1 and first[0].pid in worker_tree_pids(w1)
        wake_up_of_w1 = wake_up_claim(scenario.url, run)
        stamp_of_w1 = inline_attempt(scenario.url, wake_up_of_w1, first[0].attempt)
        stopped_at = time.monotonic()
        w1.stop_signal(signal.SIGSTOP)
        w2 = scenario.workers.start(POSTING_LOCATOR, name='w2')

        async def replaced_stamp() -> ledger.BodyStart | None:
            starts = await stamp_starts()
            live = worker_tree_pids(w2)
            mine = [start for start in starts if start.pid in live]
            return mine[0] if len(starts) >= 2 and mine else None

        second = await wait_until(
            replaced_stamp, bound=RECOVERY_BOUND, what='the retried stamp body of W2 at its gate'
        )
        elapsed = time.monotonic() - stopped_at
        assert elapsed >= RECOVERY_SPAN.total_seconds(), f'an attempt of W1 was retried before the settle span: {elapsed:.1f} s'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        # The late writes of the frozen wake-up, while W2 holds the wake-up claim inside the retried step: the end of its
        # inline attempt, then the end of the wake-up itself.
        history_at_gate = await inv.history(app, run)
        claim_of_w2 = wake_up_claim(scenario.url, run)
        attempt_answer = end_inline_attempt(scenario.url, stamp_of_w1)
        # guarantee: C20
        # guarantee: RR5
        assert attempt_answer is WriteAnswer.LOST_CLAIM, 'the end of the lost inline attempt was not refused'
        wake_up_answer = end_wake_up(scenario.url, wake_up_of_w1)
        # guarantee: E1
        # guarantee: RR5
        assert wake_up_answer is WriteAnswer.LOST_CLAIM, 'the end of the lost wake-up was not refused'
        # guarantee: E1
        assert wake_up_claim(scenario.url, run) == claim_of_w2, 'the refused wake-up end changed the claim of W2'
        assert await inv.history(app, run) == history_at_gate, 'a refused late write changed the history of the run'
        # guarantee: D10p
        assert second.operation_key == first[0].operation_key
        w2_id = await live_worker_id(app, w2.pid)
        ledger.open_gate(scenario.url, lp.GATE_STAMP)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(FROZEN_POSTED), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        inv.check_effects_once(
            scenario.url,
            {'fee': {FROZEN_ENTRY}, 'fx': {FROZEN_ENTRY}, 'sign': {FROZEN_ENTRY}, 'stamp': {FROZEN_ENTRY},
             'notify': {FROZEN_ENTRY}, 'reconcile': {FROZEN_ENTRY}},
        )
        inv.check_body_starts(
            scenario.url,
            {('compute_fee', FROZEN_ENTRY): 3, ('quote_fx', FROZEN_ENTRY): 2,
             ('check_limits', FROZEN_ENTRY): 2, ('sign', FROZEN_ENTRY): 1, ('stamp', FROZEN_ENTRY): 2,
             ('notify', FROZEN_ENTRY): 1, ('reconcile', FROZEN_ENTRY): 1,
             (lp.POST_ENTRY_OPEN, FROZEN_ENTRY): 1},
        )
        # guarantee: D10p
        assert inv.check_operation_key_stable(scenario.url, 'stamp', FROZEN_ENTRY)
        inline_numbers = await step_numbers_of_kind(app, run, perennial.StepKind.INLINE_TASK)
        assert len(inline_numbers) == 5, inline_numbers
        made = await inv.step_run_id(app, run, inline_numbers[4], prog.stamp)
        assert made is not None, 'the stamp step made no run'
        stamp_ref = prog.stamp.ref(made)
        attempts = await inv.attempts(app, stamp_ref)
        assert len(attempts) == 2, attempts
        assert isinstance(attempts[0], perennial.AttemptEnded), attempts[0]
        first_end = attempts[0].end
        assert isinstance(first_end, perennial.AttemptEndedByEngine), attempts[0]
        assert first_end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, first_end
        assert first_end.ended_by is perennial.EndedBy.RECOVERY and attempts[0].worker == w1_id, attempts[0]
        assert isinstance(attempts[1], perennial.AttemptEnded), attempts[1]
        assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts[1]
        # guarantee: D59p
        assert attempts[1].worker == w2_id, attempts[1]

        wake_ups_before = inv.check_wake_ups_serial(await inv.history(app, run))
        assert wake_ups_before, 'the run has no end wake-up'
        lost = await inv.check_lost_wake_ups(app, run, w1_id)
        assert lost == 1, f'the frozen run lost {lost} wake-ups on W1, expected 1'
        await check_attempts_match_ledger(app, scenario.url, {('stamp', FROZEN_ENTRY): stamp_ref})
        await inv.check_no_stuck_run(app)

        effects_before = ledger.effects(scenario.url)
        starts_before = ledger.body_starts(scenario.url)
        attempts_before = await inv.attempts(app, stamp_ref)
        events_before = await inv.history(app, run)
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        state = await read_worker_state(app, w1_id)
        assert state is None or state is perennial.WorkerStateCode.DECLARED_DEAD, state
        assert ledger.effects(scenario.url) == effects_before, 'W1 applied an effect after it resumed'
        assert ledger.body_starts(scenario.url) == starts_before, 'W1 started a body after it resumed'
        # guarantee: C20
        assert await inv.attempts(app, stamp_ref) == attempts_before, 'W1 changed the stamp attempts after it resumed'
        # guarantee: E1
        assert await inv.history(app, run) == events_before, 'W1 committed a late event after it resumed'
        assert ledger.repeats(scenario.url) == [], ledger.repeats(scenario.url)
        inv.check_effects_once(
            scenario.url,
            {'fee': {FROZEN_ENTRY}, 'fx': {FROZEN_ENTRY}, 'sign': {FROZEN_ENTRY}, 'stamp': {FROZEN_ENTRY},
             'notify': {FROZEN_ENTRY}, 'reconcile': {FROZEN_ENTRY}},
        )

        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        assert w2.leaked_children() == [], f'W2 left child processes: {w2.leaked_children()}'
        await wait_worker_state(
            app, w2_id, perennial.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session(
    scenario: Scenario,
) -> None:
    """Freeze W1 with the transaction of `post_entry` open; the server ends its session; W2 commits the row once."""
    prog = lp.program(Mode.SHARED_ASYNC)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP):
        ledger.open_gate(scenario.url, gate)
    w1 = scenario.workers.start(POSTING_LOCATOR, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        started = await when_range_open(
            lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=FROZEN_ENTRY))
        )
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def post_entry_open() -> list[ledger.BodyStart] | None:
            starts = ledger.body_starts(scenario.url, lp.POST_ENTRY_OPEN)
            return starts if len(starts) >= 1 else None

        first_open = await wait_until(
            post_entry_open, bound=RECOVERY_BOUND, what='post_entry holding its transaction open'
        )
        assert first_open[0].pid in worker_tree_pids(w1), first_open
        backend_pid = await wait_db_step_backend(scenario.url, bound=RECOVERY_BOUND)
        stopped_at = time.monotonic()
        w1.stop_signal(signal.SIGSTOP)
        w2 = scenario.workers.start(POSTING_LOCATOR, name='w2')
        await wait_backend_gone(
            scenario.url, backend_pid, bound=DEATH_SPAN,
            what='the server ends the frozen W1 session of the open database step',
        )

        async def retried_post_entry() -> int | None:
            count = lp.db_step_starts(scenario.url).get('post_entry', 0)
            return count if count >= 2 else None

        starts_count = await wait_until(
            retried_post_entry, bound=RECOVERY_BOUND, what='the retried post_entry body of W2 in its transaction'
        )
        assert starts_count == 2, starts_count
        elapsed = time.monotonic() - stopped_at
        assert elapsed >= RECOVERY_SPAN.total_seconds(), f'an attempt of W1 was retried before the settle span: {elapsed:.1f} s'
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the recovery'
        assert lp.ledger_rows(scenario.url) == [], 'a database step row committed while its gate stayed closed'
        w2_id = await live_worker_id(app, w2.pid)
        ledger.open_gate(scenario.url, lp.GATE_POST_ENTRY)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(FROZEN_POSTED), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        rows = lp.ledger_rows(scenario.url)
        # guarantee: O13p
        assert rows == [(FROZEN_ENTRY, 'flaky', 2), (FROZEN_ENTRY, 'post', 2)], rows
        # guarantee: O13p
        assert lp.db_step_starts(scenario.url) == {
            'post_entry': 2, 'reject_entry': 1, 'flaky_entry': 2, 'bad_entry': 1
        }, lp.db_step_starts(scenario.url)
        inv.check_effects_once(
            scenario.url,
            {'fee': {FROZEN_ENTRY}, 'fx': {FROZEN_ENTRY}, 'sign': {FROZEN_ENTRY}, 'stamp': {FROZEN_ENTRY},
             'notify': {FROZEN_ENTRY}, 'reconcile': {FROZEN_ENTRY}},
        )
        inv.check_body_starts(
            scenario.url,
            {('compute_fee', FROZEN_ENTRY): 3, ('quote_fx', FROZEN_ENTRY): 2,
             ('check_limits', FROZEN_ENTRY): 2, ('sign', FROZEN_ENTRY): 1, ('stamp', FROZEN_ENTRY): 1,
             ('notify', FROZEN_ENTRY): 1, ('reconcile', FROZEN_ENTRY): 1,
             (lp.POST_ENTRY_OPEN, FROZEN_ENTRY): 2},
        )
        db_numbers = await step_numbers_of_kind(app, run, perennial.StepKind.DATABASE_STEP)
        assert len(db_numbers) == 4, db_numbers
        post_made = await inv.step_run_id(app, run, db_numbers[0], prog.post_entry)
        assert post_made is not None, 'the post_entry step made no run'
        post_ref = perennial.TaskRunRef.of_id(post_made)
        post_attempts = await inv.attempts(app, post_ref)
        assert len(post_attempts) == 1, post_attempts
        assert isinstance(post_attempts[0], perennial.AttemptEnded), post_attempts[0]
        assert isinstance(post_attempts[0].end, perennial.AttemptCompleted), post_attempts[0]
        # guarantee: O13p
        # guarantee: D59p
        assert post_attempts[0].worker == w2_id, post_attempts[0]
        wake_ups_before = inv.check_wake_ups_serial(await inv.history(app, run))
        lost = await inv.check_lost_wake_ups(app, run, w1_id)
        assert lost == 1, f'the frozen run lost {lost} wake-ups on W1, expected 1'
        await inv.check_no_stuck_run(app)

        rows_before = lp.ledger_rows(scenario.url)
        starts_before = lp.db_step_starts(scenario.url)
        db_body_before = ledger.body_starts(scenario.url)
        effects_before = ledger.effects(scenario.url)
        attempts_before = await inv.attempts(app, post_ref)
        events_before = await inv.history(app, run)
        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        expected_exit = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
        assert exit_code == expected_exit, (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        state = await read_worker_state(app, w1_id)
        assert state is None or state is perennial.WorkerStateCode.DECLARED_DEAD, state
        assert lp.ledger_rows(scenario.url) == rows_before, 'W1 committed a database step row after it resumed'
        assert lp.db_step_starts(scenario.url) == starts_before, 'W1 started a database step after it resumed'
        assert ledger.body_starts(scenario.url) == db_body_before, 'W1 started a body after it resumed'
        assert ledger.effects(scenario.url) == effects_before, 'W1 applied an effect after it resumed'
        assert await inv.attempts(app, post_ref) == attempts_before, 'W1 changed the post_entry attempts after resume'
        assert await inv.history(app, run) == events_before, 'W1 committed a late event after it resumed'
        _ = wake_ups_before

        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
        assert w2.leaked_children() == [], f'W2 left child processes: {w2.leaked_children()}'
        await wait_worker_state(
            app, w2_id, perennial.WorkerStateCode.STOPPED, bound=WORKER_STOP_BOUND, what='W2 STOPPED after a clean stop'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_health_reads_the_frozen_worker_declared_dead(scenario: Scenario) -> None:
    """The catalog cell `observe_where:health_after_kill_and_stop` asked of the frozen worker."""
    prog = batch_import.program(Mode.SHARED_ASYNC)
    locator = 'tests.e2e.scenarios.programs.batch_import:app_shared_async'
    w1 = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        scenario.workers.start(locator, name='w2')
        w1.stop_signal(signal.SIGSTOP)
        try:
            async def read() -> tuple[str, object] | None:
                health = await app.ops.health()
                if not isinstance(health, perennial.Found):
                    return None
                found = [w for w in health.value.workers if isinstance(w, perennial.WorkerFacts) and w.id == w1_id]
                if not found:
                    return ('absent', None)
                if found[0].state is not perennial.WorkerStateCode.LIVE:
                    return ('state', found[0].state)
                return None

            seen = await wait_until(read, bound=RECOVERY_BOUND, what='the health read of frozen W1 after its declaration')
        finally:
            if w1.alive():
                w1.stop_signal(signal.SIGCONT)
            await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        assert seen == ('state', perennial.WorkerStateCode.DECLARED_DEAD), (
            f'ops.health read {seen} of frozen W1 after its declaration, expected DECLARED_DEAD'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_the_task_children_of_a_frozen_worker_stop_before_a_peer_retries_their_work(scenario: Scenario) -> None:
    """SIGSTOP the worker process alone. Its task children run on with no word from it, so each must stop by itself."""
    prog = batch_import.program(Mode.ISOLATED)
    locator = 'tests.e2e.scenarios.programs.batch_import:app_isolated'
    w1 = scenario.workers.start(locator, name='w1')

    async with open_app(prog.definitions, scenario.url) as app:
        w1_id = await live_worker_id(app, w1.pid)
        root = await start_run(app, prog.batch_import, batch_import.BatchIn(batch_import.BATCH_ID, batch_import.ITEMS))
        starts_w1 = await wait_starts(scenario.url, prior=0, worker=w1, what='six import bodies of W1 at the gate')
        task_children = {start.pid for start in starts_w1}
        assert len(task_children) == len(KEYS) and w1.pid not in task_children, starts_w1
        w2 = scenario.workers.start(locator, name='w2')
        w2_id = await live_worker_id(app, w2.pid)

        with ExitWatch(scenario.url, task_children) as children:
            os.kill(w1.pid, signal.SIGSTOP)
            starts = await wait_starts(
                scenario.url, prior=len(KEYS), worker=w2, what='six retried import bodies of W2 at the gate'
            )
            running = children.still_running()
        assert psutil.Process(w1.pid).status() == psutil.STATUS_STOPPED, 'W1 was not frozen at the retry'
        # guarantee: L3
        assert running == [], f'task children of the frozen W1 ran beside the retry of their work: {running}'
        first_retry_at = min(start.started_at for start in starts[len(KEYS) :])
        # guarantee: L3
        assert children.all_gone_by() <= first_retry_at, (children.all_gone_by(), first_retry_at)

        ledger.open_gate(scenario.url, batch_import.IMPORT_GATE)
        end = await wait_for_end(app, root, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(batch_import.Batched(count=len(KEYS))), end
        step_runs = {
            key: await task_step_run(app, root, number, prog.import_item) for number, key in enumerate(KEYS, start=1)
        }
        await check_step_attempts(app, step_runs, w1=w1_id, w2=w2_id)
        inv.check_effects_once(scenario.url, {'import': set(KEYS)})
        inv.check_body_starts(scenario.url, {('import', key): 2 for key in KEYS})
        assert ledger.refusals(scenario.url) == [], 'a child of W1 applied an effect after the gate opened'

        w1.stop_signal(signal.SIGCONT)
        exit_code = await wait_process_exit(w1, bound=WORKER_STOP_BOUND)
        assert exit_code == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS], (exit_code, w1.log_tail())
        assert w1.leaked_children() == [], f'W1 left child processes: {w1.leaked_children()}'
        w2_exit = w2.terminate()
        assert w2_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (w2_exit, w2.log_tail())
