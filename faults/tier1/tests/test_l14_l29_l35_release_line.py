"""Fault rows of the release line: two builds of different release lines in one run.

Each row runs on a database of its own (``release_line_support.open_row``) with
workers, ``horsies upgrade`` and a verifier as child processes of the runner,
each with the venv of its build (``faults/tier1/Dockerfile``): the build under
test (line ``M``), the fault harness build variants of
``core/src/fault_harness_build.rs`` (``next-line``: ``M + 1``, same chain;
``next-line-exclusive-migration``: ``M + 1`` and one ``Exclusive`` migration;
``same-line-online-migration``: ``M`` and one ``Online`` migration), and
horsies 0.8.2 (before the release line). A session-scoped probe installs each
build on an empty database and checks its line and chain before a row uses it.

- ``L14`` (``schema-version-gate/mixed-builds``): workers and producers of
  ``M`` under load; ``horsies upgrade`` of ``M + 1`` with an ``Exclusive``
  migration. Older workers stop claiming, drain and exit 82 with their rows
  deleted; older producers send during the drain and are refused with
  ``RELEASE_LINE_ADVANCED`` from ``MIGRATING`` on, writing nothing;
  ``MIGRATING`` comes after the last older lock is free; the command returns
  ``SETTLED``; a worker of ``M + 1`` completes every task once.
- ``L30`` (``schema-version-gate/release-line``): as ``L14`` with an advance
  whose chain equals ``M``'s (a contract change with no SQL migration).
- ``L34`` (``schema-version-gate/release-line``): a worker of ``M + 1`` on a
  database settled at ``M`` is refused at once with exit 1; no request is
  written; the older worker keeps working.
- ``L29`` (``schema-version-gate/release-line``): workers of the build under
  test under load; a build of the same line starts and applies its ``Online``
  migration beside them; no worker stops, no start is refused, no fail-closed
  stop, every task completes once.
- ``L31`` (``schema-version-gate/release-line``): workers of 0.8.2 live;
  ``horsies upgrade`` of the build under test returns
  ``WORKERS_WITHOUT_RELEASE_LINE`` naming them, migrates nothing; a worker of
  the build under test is refused at once with exit 1; the 0.8.2 fleet keeps
  working.
- ``L32-killed-during-wait`` / ``L32-killed-after-migrating``
  (``schema-version-gate/release-line``): ``kill -9`` of ``horsies upgrade``
  (a) in the drain wait: older workers that restart with backoff are refused
  with 82 until the abandonment grace passed with no holder, then one
  withdraws the request and claims; (b) after ``MIGRATING``: an older worker
  is refused with 82 and a rerun of the command continues the chain to
  ``SETTLED``.
- ``L33`` (``owner-gone-rule/drain-session-loss``): ``pg_terminate_backend`` of
  an older worker's lock session in its drain; the worker cannot take its lock
  again; ``MIGRATING`` waits its owner-gone span after the kill; exit 79
  within its regain bound when its drain outlives that bound (``default-bounds``;
  on ``fast`` the drain timeout ends the drain first, so the row is
  ``INCONCLUSIVE`` when it otherwise passes).
- ``L35-*`` (``send-in/advance``): ``send_in`` of an older-line producer in a
  read committed transaction during the drain applies; after ``MIGRATING`` it
  is refused by the write fence as advanced and writes nothing, in read
  committed and in repeatable read with a snapshot taken before ``MIGRATING``,
  and the caller's transaction still commits. The advance migration converts
  no rows, so "no row of the old format" is not exercised.

Windows: the harness holds the install lock (the session advisory lock of
every installer) from before the request until it reads ``MIGRATING`` (plus a
hold of named length). When the advance has a migration to apply, step 5 of
``horsies upgrade`` waits for it within ``INSTALL_LOCK_WAIT``, so the
``MIGRATING`` stage is read on the PostgreSQL clock. An advance with no
migration (``L30``) settles without the lock: the drain then ends no earlier
than the last read that still found the request, and sends after the first
read of the new settled line are after ``MIGRATING``.

Clocks: stored-line times, liveness reads, migration times and attempt starts
are PostgreSQL clock reads; send times and process exits are the runner's
``time.time()``; both read one kernel clock (one Docker host).
"""

from __future__ import annotations

import asyncio
import json
import signal
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from horsies import (
    AppTransaction,
    Horsies,
    CommandApplied,
    Err,
    FenceAnswered,
    Ok,
    Queued,
    SameAsHorsiesDatabase,
    TaskEnqueued,
    TaskSendInReleaseLineAdvanced,
)

from faults.tier1.app.config import (
    LIVENESS_PROBE_INTERVAL_MS,
    OWNER_GONE_MARGIN_MS,
    REAPER_ISOLATED_COUNT,
    REAPER_SHARED_ASYNC_COUNT,
    REAPER_SHARED_ASYNC_SEATS,
    REAPER_SHARED_THREAD_COUNT,
    REAPER_SHARED_THREAD_SEATS,
)
from faults.tier1.app.release_line_app import ReleaseLineTasks
from faults.tier1.harness.invariants import (
    ExitExpectation,
    InvariantReport,
    WorkerExitObservation,
    evaluate_inv1_task_counts,
)
from faults.tier1.harness.public_api import MonitoringReadError, read_task_detail
from faults.tier1.harness.release_line import (
    LEGACY_APP_LOCATOR,
    LEGACY_PROFILE,
    LineBuild,
    LineProcess,
    StoredLine,
    VerifyReport,
    advisory_lock_holder_pids,
    backend_pids,
    pg_clock_epoch,
    read_line,
    read_liveness,
    read_liveness_at,
    read_migration_installed_on,
    read_migration_versions,
    read_table_constraint_names,
    read_task_row_counts,
    spawn_line_process,
    terminate_backend,
    worker_env,
)
from faults.tier1.harness.release_line_verdicts import (
    HandshakeObservation,
    L29Observation,
    L31Observation,
    L32MigratingObservation,
    L32WaitObservation,
    L33Observation,
    L34Observation,
    L35Kind,
    L35SharedObservation,
    L35SubcaseObservation,
    SendInAnswer,
    SendOutcome,
    completed_once,
    decide_handshake_verdict,
    decide_l29_verdict,
    decide_l31_verdict,
    decide_l32_migrating_verdict,
    decide_l32_wait_verdict,
    decide_l33_verdict,
    decide_l34_verdict,
    decide_l35_subcase,
    drain_loss_exit,
    send_timeline,
    sends_summary,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import VerdictDecision
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.release_line_support import (
    ADVANCE_ABANDONMENT_GRACE_S,
    CALLER_WORK_BOUND_S,
    FAULT_EXCLUSIVE_CONSTRAINT,
    INSTALL_HOLD_MARGIN_S,
    INSTALL_LOCK_WAIT_S,
    MONITOR_POLL_S,
    TASKS_TABLE,
    BuildIdentity,
    BuildMissing,
    LineTimeline,
    ProducerLoop,
    RowRun,
    invariant_report,
    liveness_rows_of,
    lock_held_by,
    open_row,
    refusal_bound_s,
    require_builds,
    send_work,
    stored_state,
    task_ends,
    upgrade_outcome,
    verify_row,
    wait_lock_held,
    worker_log_count,
)

OLDER: Final = LineBuild.UNDER_TEST
PROBE_INTERVAL_S: Final = LIVENESS_PROBE_INTERVAL_MS / 1_000.0
OWNER_GONE_MARGIN_S: Final = OWNER_GONE_MARGIN_MS / 1_000.0
REAPER_PROFILE_SEATS: Final = (
    REAPER_ISOLATED_COUNT
    + REAPER_SHARED_ASYNC_COUNT * REAPER_SHARED_ASYNC_SEATS
    + REAPER_SHARED_THREAD_COUNT * REAPER_SHARED_THREAD_SEATS
)
WARM_SENDS: Final = 8
WARM_TIMEOUT_S: Final = 60.0
OLDER_WORKER_COUNT: Final = 2
HOLD_AFTER_MIGRATING_S: Final = 3.0
MIN_AFTER_MIGRATING_SENDS: Final = 3
AFTER_MIGRATING_SENDS: Final = 6
AFTER_MIGRATING_WAIT_S: Final = 30.0
# A started claim pass ends within one parent statement deadline (the runner beat interval I);
# a claimed task starts in an idle child within this allowance.
CLAIM_TO_START_ALLOWANCE_S: Final = 2.0
REFUSAL_WAIT_MARGIN_S: Final = 10.0
TASK_DONE_TIMEOUT_S: Final = 90.0
EXIT_MARGIN_S: Final = 3.0
BACKENDS_GONE_TIMEOUT_S: Final = 15.0
L32_LOWER_MARGIN_S: Final = 60.0
L32_UPPER_MARGIN_S: Final = 10.0
L32_DRAIN_HOLD_MAX_S: Final = 30.0
L32_DRAIN_HOLD_FRACTION: Final = 0.8
L33_HOLD_PAST_RB_S: Final = 30.0
# The stop steps after a drain timeout (child kill wait and outcome writes) that must fit
# before the regain bound for the drain to end first.
L33_DRAIN_EXIT_ALLOWANCE_S: Final = 30.0
L33_KILL_AFTER_PROBE_S: Final = 1.0
L29_LOAD_AFTER_MIGRATION_S: Final = 5.0
L29_RESTART_PROBE_TIMEOUT_S: Final = 30.0
LEGACY_PROBE_TIMEOUT_S: Final = 60.0
VERIFY_EXTRA_S: Final = 60.0
SEND_IN_APP_DATABASE: Final = 'rl_app'

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    RuntimeError,
    TimeoutError,
    MonitoringReadError,
)


class _SetupError(RuntimeError):
    """A setup step failed before injection."""


def _err(exc: BaseException) -> str:
    return f'{type(exc).__name__}: {exc}'


def _advance_timeout_s(fault_env: FaultEnv) -> float:
    """The bound of one advance: the upgrade's own wait for a worker that loses
    its session late in its drain, plus its observation slack and a margin."""
    timing = fault_env.timing
    lock_release_s = timing.lock_release_bound_ms(claim_budget=REAPER_PROFILE_SEATS) / 1_000.0
    slack_s = 2 * PROBE_INTERVAL_S + CALLER_WORK_BOUND_S
    return PROBE_INTERVAL_S + lock_release_s + timing.owner_gone_span_s + slack_s + INSTALL_HOLD_MARGIN_S


def _stop_claim_bound_s(fault_env: FaultEnv) -> float:
    return PROBE_INTERVAL_S + fault_env.timing.runner_heartbeat_s + CLAIM_TO_START_ALLOWANCE_S


def _record(
    fault_env: FaultEnv,
    *,
    row: str,
    fault: str,
    invariant: str,
    precondition: str,
    decision: VerdictDecision,
    started: float,
    metrics: dict[str, Any],
    cleanup_errors: Sequence[str],
) -> RowRecord:
    summary = decision.reason or ''
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={list(cleanup_errors)}'
    return RowRecord(
        row=row,
        fault=fault,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=fault_env.timing.name == 'default-bounds',
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={'profile': fault_env.timing.name, **metrics, 'cleanup_errors': list(cleanup_errors)},
    )


def _finish(
    fault_env: FaultEnv,
    records: Sequence[RowRecord],
    inv: InvariantReport,
    cleanup_errors: Sequence[str],
) -> None:
    fault_env.record_with_invariants(records, inv)
    if cleanup_errors:
        pytest.fail(f'{records[0].row}: cleanup errors beside the verdict: {list(cleanup_errors)}')


async def _start_older_workers(run: RowRun, count: int) -> list[LineProcess]:
    workers: list[LineProcess] = []
    for index in range(1, count + 1):
        proc = await run.start_worker(f'{run.tag}_m{index}', OLDER)
        if not await wait_lock_held(run, proc):
            raise _SetupError(f'{proc.label} did not take its liveness lock: {proc.output_tail()}')
        workers.append(proc)
    return workers


async def _warm(producer: ProducerLoop) -> None:
    deadline = time.monotonic() + WARM_TIMEOUT_S
    while producer.count(SendOutcome.APPLIED) < WARM_SENDS:
        if producer.error is not None:
            raise _SetupError(f'producer failed: {producer.error}')
        if time.monotonic() >= deadline:
            raise _SetupError(f'producer applied {producer.count(SendOutcome.APPLIED)} < {WARM_SENDS} sends')
        await asyncio.sleep(MONITOR_POLL_S)


async def _wait_backends_gone(run: RowRun, names: Sequence[str]) -> bool:
    deadline = time.monotonic() + BACKENDS_GONE_TIMEOUT_S
    while time.monotonic() < deadline:
        alive = [name for name in names if backend_pids(run.observer_url, application_name=name)]
        if not alive:
            return True
        await asyncio.sleep(MONITOR_POLL_S)
    return False


async def _boot_and_watch(
    run: RowRun,
    label: str,
    build: LineBuild,
    *,
    timeout_s: float,
) -> tuple[LineProcess, int | None, bool]:
    """Start a worker and watch it until it exits or ``timeout_s``: its exit
    code (``None`` while it runs) and whether its lock was ever seen held."""
    proc = await run.start_worker(label, build)
    took_lock = False
    deadline = time.monotonic() + timeout_s
    while proc.running and time.monotonic() < deadline:
        if await asyncio.to_thread(lock_held_by, run, label):
            took_lock = True
        await asyncio.sleep(MONITOR_POLL_S)
    return proc, proc.returncode, took_lock


async def _sleep_until_pg(run: RowRun, target_epoch: float) -> None:
    """Sleep until the PostgreSQL clock reads ``target_epoch``."""
    while True:
        remaining = target_epoch - pg_clock_epoch(run.observer_url)
        if remaining <= 0:
            return
        await asyncio.sleep(min(remaining, 5.0))




def _exit(label: str, code: int, expectation: ExitExpectation) -> WorkerExitObservation:
    return WorkerExitObservation(service=label, exit_code=code, expectation=expectation)


async def _gate_builds(
    fault_env: FaultEnv,
    *,
    rows: Sequence[str],
    fault: str,
    invariant: str,
    precondition: str,
    builds: Sequence[LineBuild],
) -> dict[LineBuild, BuildIdentity] | None:
    """The identities of ``builds``; ``None`` after recording each row
    ``NOT_EXERCISED`` (a venv is missing) or ``SETUP_FAILED`` (an identity does
    not match its rule)."""
    try:
        return await require_builds(fault_env, builds)
    except BuildMissing as exc:
        for row in rows:
            fault_env.record_not_exercised(
                row=row, fault=fault, invariant=invariant, clients='Python',
                precondition=precondition, reason=f'NOT_EXERCISED: {exc}',
            )
        return None
    except _OPERATIONAL_ERRORS as exc:
        for row in rows:
            fault_env.record_setup_failed(
                row=row, fault=fault, invariant=invariant, clients='Python',
                precondition=precondition, reason=f'build identity: {_err(exc)}',
            )
        return None


# ---------------------------------------------------------------------------
# L34: a worker of the newer line before the settle
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L34')
@pytest.mark.asyncio(loop_scope='session')
async def test_l34_newer_worker_before_the_settle(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L34'
    fault = 'Line M settled with a live worker of M; a worker of M + 1 starts with no horsies upgrade'
    invariant = 'Refused at once with exit 1; no request written; the older worker keeps working'
    precondition = 'Build of the next line (fault harness build variant next-line)'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition,
        builds=[LineBuild.NEXT_LINE],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[LineBuild.NEXT_LINE].line
    bound_s = refusal_bound_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    older_held = False
    line_before_ok = False
    newer: LineProcess | None = None
    newer_code: int | None = None
    newer_took_lock = False
    line_unchanged = False
    older_running_after = False
    sent_after = 0
    task_labels: dict[str, str] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    older: LineProcess | None = None
    tasks: ReleaseLineTasks | None = None
    try:
        try:
            run = await open_row(fault_env, 'rl_l34')
            _app, tasks = await run.producer()
            (older,) = await _start_older_workers(run, 1)
            for index in range(3):
                record = await send_work(tasks, label=f'rl_l34-warm-{index}', hold_ms=0)
                if record.task_id is None or record.outcome is not SendOutcome.APPLIED:
                    raise _SetupError(f'warm send refused: {record}')
                task_labels[record.task_id] = record.label
            older_held = lock_held_by(run, older.label)
            line_before_ok = stored_state(read_line(run.observer_url)) == ('SETTLED', older_line, None)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and tasks is not None:
            try:
                newer, newer_code, newer_took_lock = await _boot_and_watch(
                    run, 'rl_l34_n1', LineBuild.NEXT_LINE, timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S,
                )
                fault_env.mark_fault_injected('worker of the next line started on a settled older line')
                if newer_code is not None:
                    run.record_exit(newer, ExitExpectation.BOOT_REFUSED)
                after = read_line(run.observer_url)
                line_unchanged = (
                    stored_state(after) == ('SETTLED', older_line, None)
                    and isinstance(after, StoredLine)
                    and after.requested_at is None
                )
                for index in range(3):
                    record = await send_work(tasks, label=f'rl_l34-after-{index}', hold_ms=0)
                    if record.task_id is not None and record.outcome is SendOutcome.APPLIED:
                        sent_after += 1
                        task_labels[record.task_id] = record.label
                report = await verify_row(
                    run, build=OLDER, task_ids=list(task_labels), wait_terminal_s=TASK_DONE_TIMEOUT_S,
                )
                older_running_after = older.running
                run.exits.append(_exit(older.label, await older.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            cleanup_errors = await run.cleanup()
    obs = L34Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        older_line=older_line,
        newer_line=newer_line,
        older_lock_held_at_start=older_held,
        line_settled_at_older_before=line_before_ok,
        newer_exit_code=newer_code,
        newer_runtime_s=None if newer is None else newer.runtime_s(),
        refusal_bound_s=bound_s,
        newer_took_lock=newer_took_lock,
        line_unchanged_after=line_unchanged,
        older_running_after=older_running_after,
        tasks_after_sent=sent_after,
        tasks=() if report is None else task_ends(report, task_labels),
    )
    decision = decide_l34_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'older_line': older_line,
            'newer_line': newer_line,
            'newer_exit_code': newer_code,
            'newer_runtime_s': obs.newer_runtime_s,
            'refusal_bound_s': bound_s,
            'newer_took_lock': newer_took_lock,
            'line_unchanged': line_unchanged,
            'tasks_after_sent': sent_after,
            'tasks_completed_once': sum(completed_once(t) for t in obs.tasks),
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


# ---------------------------------------------------------------------------
# L14 and L30: the handshake of an advance
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _AdvanceWatch:
    """What the poll of one advance saw."""

    timeline: LineTimeline
    last_older_lock_held_at: float | None = None
    older_held_at_request: int = 0
    released_at: float | None = None


async def _watch_advance(
    run: RowRun,
    *,
    upgrade: LineProcess,
    older_line: int,
    timeout_s: float,
    hold_after_migrating_s: float,
    stop_when_migrating: bool = False,
) -> _AdvanceWatch:
    """Poll the stored line and the older locks until the command ends (or,
    with ``stop_when_migrating``, until ``MIGRATING`` is read); release the
    install lock ``hold_after_migrating_s`` after ``MIGRATING`` is read."""
    watch = _AdvanceWatch(timeline=LineTimeline())
    release_due: float | None = None
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        read = await asyncio.to_thread(read_line, run.observer_url)
        watch.timeline.observe(read, older_line=older_line)
        clock, rows = await asyncio.to_thread(read_liveness_at, run.observer_url)
        held = [r for r in rows if r.release_line == older_line and r.lock_held]
        if held:
            watch.last_older_lock_held_at = clock
        if watch.timeline.requested_observed_at is not None and watch.older_held_at_request == 0:
            watch.older_held_at_request = len(held)
        if watch.timeline.migrating_observed_at is not None:
            if stop_when_migrating:
                return watch
            if release_due is None:
                release_due = time.monotonic() + hold_after_migrating_s
            if watch.released_at is None and time.monotonic() >= release_due:
                run.release_install_lock()
                watch.released_at = time.time()
        if not upgrade.running:
            break
        await asyncio.sleep(MONITOR_POLL_S)
    if watch.released_at is None and not stop_when_migrating:
        run.release_install_lock()
        watch.released_at = time.time()
    return watch


async def _sends_after(run: RowRun, producer: ProducerLoop, timeline: LineTimeline, *, older_line: int) -> None:
    """Keep the producer running until ``AFTER_MIGRATING_SENDS`` sends started
    after the first read of ``MIGRATING`` or of the new settled line (bounded)."""
    deadline = time.monotonic() + AFTER_MIGRATING_WAIT_S
    while time.monotonic() < deadline:
        if timeline.post_drain_observed_at is None:
            timeline.observe(await asyncio.to_thread(read_line, run.observer_url), older_line=older_line)
        boundary = timeline.post_drain_observed_at
        if boundary is not None and sum(1 for s in producer.sends if s.started_at > boundary) >= AFTER_MIGRATING_SENDS:
            return
        if producer.error is not None:
            return
        await asyncio.sleep(MONITOR_POLL_S)


async def _run_handshake(fault_env: FaultEnv, *, row: str, build: LineBuild) -> None:
    started = time.monotonic()
    expects_migration = build is LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = (
        f'Workers and producers of line M under load; horsies upgrade of line M + 1 '
        f'({"with an Exclusive migration" if expects_migration else "chain equal to M"})'
    )
    invariant = (
        'Older workers stop claiming, drain, exit 82 with rows deleted; older sends apply in the drain '
        'and are refused RELEASE_LINE_ADVANCED from MIGRATING on, writing nothing; MIGRATING after the '
        'last older lock is free; SETTLED; workers of M + 1 complete every task once'
    )
    precondition = f'Build of the next line (fault harness build variant {build.value}); install lock held to read MIGRATING'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[build].line
    fault_version = identities[OLDER].migrations[-1] + 1
    tag = f'rl_{row.lower()}'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    producer: ProducerLoop | None = None
    older: list[LineProcess] = []
    older_ids: tuple[str, ...] = ()
    watch: _AdvanceWatch | None = None
    upgrade: LineProcess | None = None
    migrations_before: tuple[int, ...] = ()
    migrations_after: tuple[int, ...] = ()
    constraint_present = False
    settled_after: int | None = None
    older_rows_left = 0
    newer_started_at: float | None = None
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    try:
        try:
            run = await open_row(fault_env, tag)
            _app, tasks = await run.producer()
            migrations_before = read_migration_versions(run.observer_url)
            older = await _start_older_workers(run, OLDER_WORKER_COUNT)
            older_ids = liveness_rows_of(run, release_line=older_line)
            producer = ProducerLoop(tasks=tasks, tag=tag)
            producer.start()
            await _warm(producer)
            _ = run.hold_install_lock()
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and producer is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', build)
                fault_env.mark_fault_injected(f'horsies upgrade of {build.value} under load')
                watch = await _watch_advance(
                    run, upgrade=upgrade, older_line=older_line,
                    timeout_s=_advance_timeout_s(fault_env), hold_after_migrating_s=HOLD_AFTER_MIGRATING_S,
                )
                if await upgrade.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{upgrade.label} did not end: {upgrade.output_tail()}')
                await _sends_after(run, producer, watch.timeline, older_line=older_line)
                await producer.stop()
                stop_bound = fault_env.timing.lock_release_bound_ms(claim_budget=REAPER_PROFILE_SEATS) / 1_000.0
                for proc in older:
                    code = await proc.wait_exit(timeout_s=stop_bound + EXIT_MARGIN_S)
                    if code is None:
                        code = await proc.stop()
                    run.exits.append(_exit(proc.label, code, ExitExpectation.SUPERSEDED))
                after = read_line(run.observer_url)
                settled_after = after.settled_line if isinstance(after, StoredLine) and after.state == 'SETTLED' else None
                migrations_after = read_migration_versions(run.observer_url)
                constraint_present = FAULT_EXCLUSIVE_CONSTRAINT in read_table_constraint_names(
                    run.observer_url, table=TASKS_TABLE,
                )
                older_rows_left = sum(1 for r in read_liveness(run.observer_url) if r.worker_id in older_ids)
                if settled_after == newer_line:
                    newer = await run.start_worker(f'{tag}_n1', build)
                    newer_started_at = time.time()
                    if not await wait_lock_held(run, newer):
                        raise RuntimeError(f'{newer.label} did not take its lock: {newer.output_tail()}')
                    applied = [s.task_id for s in producer.sends if s.outcome is SendOutcome.APPLIED and s.task_id]
                    report = await verify_row(
                        run, build=build, task_ids=applied, wait_terminal_s=TASK_DONE_TIMEOUT_S,
                    )
                    run.exits.append(_exit(newer.label, await newer.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if producer is not None:
            await producer.stop()
        if run is not None:
            cleanup_errors = await run.cleanup()
    sends = tuple(() if producer is None else producer.sends)
    labels = {s.task_id: s.label for s in sends if s.outcome is SendOutcome.APPLIED and s.task_id}
    timeline = None if watch is None else watch.timeline
    obs = HandshakeObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        expects_migration=expects_migration,
        older_worker_count=len(older),
        older_held_at_request=0 if watch is None else watch.older_held_at_request,
        requested_at=None if timeline is None else timeline.requested_at,
        drain_end_at=None if timeline is None else timeline.drain_end_at,
        post_drain_observed_at=None if timeline is None else timeline.post_drain_observed_at,
        last_older_lock_held_at=None if watch is None else watch.last_older_lock_held_at,
        older_exit_codes=tuple(e.exit_code for e in (run.exits if run else []) if e.service.startswith(f'{tag}_m')),
        older_rows_left=older_rows_left,
        upgrade_exit_code=None if upgrade is None else upgrade.returncode,
        upgrade_outcome=None if upgrade is None else upgrade_outcome(upgrade),
        expected_new_line=newer_line,
        settled_line_after=settled_after,
        migrations_before=migrations_before,
        migrations_after=migrations_after,
        fault_migration_version=fault_version,
        fault_constraint_present=constraint_present,
        sends=sends,
        tasks=() if report is None else task_ends(report, labels),
        listed_task_ids=() if report is None else report.listed_task_ids,
        newer_worker_started_at=newer_started_at,
        stop_claim_bound_s=_stop_claim_bound_s(fault_env),
        min_after_migrating_sends=MIN_AFTER_MIGRATING_SENDS,
    )
    decision = decide_handshake_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'build': build.value,
            'older_line': older_line,
            'newer_line': newer_line,
            'sends': sends_summary(sends),
            'send_timeline_from_request': send_timeline(sends, origin=obs.requested_at),
            'requested_at': obs.requested_at,
            'migrating_at': None if timeline is None else timeline.migrating_at,
            'migrating_observed_at': None if timeline is None else timeline.migrating_observed_at,
            'drain_end_at': obs.drain_end_at,
            'post_drain_observed_at': obs.post_drain_observed_at,
            'last_older_lock_held_at': obs.last_older_lock_held_at,
            'older_exit_codes': list(obs.older_exit_codes),
            'upgrade': f'{obs.upgrade_exit_code}/{obs.upgrade_outcome}',
            'migrations_added': [v for v in migrations_after if v not in migrations_before],
            'stop_claim_bound_s': obs.stop_claim_bound_s,
            # Diagnostic only, never a verdict input: lines naming SQLSTATE 42883 in the
            # output of the older workers.
            'older_output_42883_lines': worker_log_count(older, '42883'),
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


@pytest.mark.fault_row('L14')
@pytest.mark.asyncio(loop_scope='session')
async def test_l14_advance_with_an_exclusive_migration(fault_env: FaultEnv) -> None:
    await _run_handshake(fault_env, row='L14', build=LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION)


@pytest.mark.fault_row('L30')
@pytest.mark.asyncio(loop_scope='session')
async def test_l30_contract_change_with_no_sql_migration(fault_env: FaultEnv) -> None:
    await _run_handshake(fault_env, row='L30', build=LineBuild.NEXT_LINE)


# ---------------------------------------------------------------------------
# L29: a release that keeps the line
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L29')
@pytest.mark.asyncio(loop_scope='session')
async def test_l29_release_that_keeps_the_line(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L29'
    build = LineBuild.SAME_LINE_ONLINE_MIGRATION
    fault = 'Workers of build x of line M under load; build y of line M starts with an Online migration'
    invariant = 'No worker stops; no start refused; no fail-closed stop; tasks continue and complete once'
    precondition = 'Build of the same line with one Online migration (fault harness build variant)'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    fault_version = identities[OLDER].migrations[-1] + 1
    tag = 'rl_l29'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    producer: ProducerLoop | None = None
    older: list[LineProcess] = []
    newer: LineProcess | None = None
    newer_took_lock = False
    applied_at: float | None = None
    held_before = 0
    held_after = 0
    older_exits_before_stop: tuple[int | None, ...] = ()
    newer_exit_before_stop: int | None = None
    stop_codes: list[int] = []
    line_unchanged = False
    restart_probe: dict[str, Any] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    try:
        try:
            run = await open_row(fault_env, tag)
            _app, tasks = await run.producer()
            older = await _start_older_workers(run, OLDER_WORKER_COUNT)
            producer = ProducerLoop(tasks=tasks, tag=tag)
            producer.start()
            await _warm(producer)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and producer is not None:
            try:
                newer = await run.start_worker(f'{tag}_y1', build)
                fault_env.mark_fault_injected('build of the same line with an Online migration started under load')
                polls: list[tuple[float, int]] = []
                deadline = time.monotonic() + LOCK_HELD_TIMEOUT_S_L29
                while time.monotonic() < deadline and newer.running:
                    clock, rows = await asyncio.to_thread(read_liveness_at, run.observer_url)
                    older_sessions = {f'{p.label}_session' for p in older}
                    polls.append((clock, sum(1 for r in rows if r.holder_application_name in older_sessions)))
                    if any(r.holder_application_name == f'{newer.label}_session' for r in rows):
                        newer_took_lock = True
                        break
                    await asyncio.sleep(MONITOR_POLL_S)
                applied_at = read_migration_installed_on(run.observer_url, version=fault_version)
                await asyncio.sleep(L29_LOAD_AFTER_MIGRATION_S)
                clock_after, rows_after = await asyncio.to_thread(read_liveness_at, run.observer_url)
                older_sessions = {f'{p.label}_session' for p in older}
                held_after = sum(1 for r in rows_after if r.holder_application_name in older_sessions)
                if applied_at is not None:
                    before = [count for clock, count in polls if clock < applied_at]
                    held_before = before[-1] if before else 0
                    held_after = held_after if clock_after > applied_at else 0
                await producer.stop()
                restart_probe = await _l29_restart_probe(run)
                older_exits_before_stop = tuple(p.returncode for p in older)
                newer_exit_before_stop = newer.returncode
                line_unchanged = stored_state(read_line(run.observer_url)) == ('SETTLED', older_line, None)
                applied = [s.task_id for s in producer.sends if s.outcome is SendOutcome.APPLIED and s.task_id]
                report = await verify_row(run, build=build, task_ids=applied, wait_terminal_s=TASK_DONE_TIMEOUT_S)
                for proc in (*older, newer):
                    if proc.running:
                        code = await proc.stop()
                        stop_codes.append(code)
                        run.exits.append(_exit(proc.label, code, ExitExpectation.CLEAN_STOP))
                    else:
                        run.record_exit(proc, ExitExpectation.CLEAN_OR_FAIL_CLOSED)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if producer is not None:
            await producer.stop()
        if run is not None:
            cleanup_errors = await run.cleanup()
    sends = tuple(() if producer is None else producer.sends)
    labels = {s.task_id: s.label for s in sends if s.outcome is SendOutcome.APPLIED and s.task_id}
    ends = () if report is None else task_ends(report, labels)
    obs = L29Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        older_worker_count=len(older),
        older_held_before_migration=held_before,
        older_held_after_migration=held_after,
        migration_applied_at=applied_at,
        newer_took_lock=newer_took_lock,
        older_exits_before_stop=older_exits_before_stop,
        newer_exit_before_stop=newer_exit_before_stop,
        stop_exit_codes=tuple(stop_codes),
        line_unchanged=line_unchanged,
        tasks_started_before_migration=sum(
            1 for e in ends if applied_at is not None and e.first_started_at is not None and e.first_started_at < applied_at
        ),
        tasks_started_after_migration=sum(
            1 for e in ends if applied_at is not None and e.first_started_at is not None and e.first_started_at > applied_at
        ),
        tasks=ends,
    )
    decision = decide_l29_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'line': older_line,
            'migration_version': fault_version,
            'migration_applied_at': applied_at,
            'sends': sends_summary(sends),
            'older_held_before_after': f'{held_before}/{held_after}',
            'tasks_started_before_after': (
                f'{obs.tasks_started_before_migration}/{obs.tasks_started_after_migration}'
            ),
            'stop_exit_codes': stop_codes,
            # Not a claim of this row: a fresh worker of build x started after build y's
            # migration, recorded for the docs of a same-line rolling deploy.
            'restarted_build_x_worker': restart_probe,
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


LOCK_HELD_TIMEOUT_S_L29: Final = 60.0


async def _l29_restart_probe(run: RowRun) -> dict[str, Any]:
    """Start a fresh worker of the build under test after the same-line
    migration and record whether it starts (a diagnostic, not a claim)."""
    proc, code, took_lock = await _boot_and_watch(
        run, f'{run.tag}_x3', OLDER, timeout_s=L29_RESTART_PROBE_TIMEOUT_S,
    )
    if proc.running:
        code = await proc.stop()
        run.exits.append(_exit(proc.label, code, ExitExpectation.CLEAN_STOP))
        return {'started': took_lock, 'exit_code_after_stop': code}
    run.record_exit(proc, ExitExpectation.CLEAN_OR_FAIL_CLOSED)
    return {'started': took_lock, 'exit_code': code, 'output_tail': proc.output_tail()[-600:]}


# ---------------------------------------------------------------------------
# L31: workers of a build before the release line
# ---------------------------------------------------------------------------


async def _legacy_probe(run: RowRun, label: str) -> tuple[bool, str | None]:
    """Send one task through the 0.8.2 client and wait for it; returns whether
    it succeeded with its value, and its task id."""
    proc = await spawn_line_process(
        label=f'{run.tag}_{label}',
        build=LineBuild.BEFORE_LINE_0_8_2,
        argv=('python', '-m', 'faults.tier1.app.release_line_legacy', 'send-and-wait', '--label', label),
        env=worker_env(
            LineBuild.BEFORE_LINE_0_8_2,
            database=run.database,
            application_name=f'{run.tag}_{label}',
            profile_name=run.env.timing.name,
        ),
        log_dir=run.log_dir,
    )
    code = await proc.wait_exit(timeout_s=LEGACY_PROBE_TIMEOUT_S)
    if code is None:
        _ = await proc.stop()
        return False, None
    lines = [line for line in proc.stdout_path.read_text(encoding='utf-8').splitlines() if line.startswith('{')]
    if not lines:
        return False, None
    answer = json.loads(lines[-1])
    task_id = answer.get('task_id')
    return code == 0 and bool(answer.get('succeeded')), None if task_id is None else str(task_id)


@pytest.mark.fault_row('L31')
@pytest.mark.asyncio(loop_scope='session')
async def test_l31_workers_without_a_line(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L31'
    fault = 'Workers of horsies 0.8.2 live; horsies upgrade and a worker of the first build with the release line'
    invariant = (
        'horsies upgrade returns WORKERS_WITHOUT_RELEASE_LINE naming them; nothing migrated; the new worker '
        'is refused at once with exit 1; the 0.8.2 fleet keeps working'
    )
    precondition = 'horsies 0.8.2 venv (hash-pinned) in the harness image'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition,
        builds=[LineBuild.BEFORE_LINE_0_8_2],
    )
    if identities is None:
        return
    bound_s = refusal_bound_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
    tag = 'rl_l31'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    legacy_ids: tuple[str, ...] = ()
    schema_before_line = False
    probe_before = False
    probe_after = False
    probe_task_ids: list[str] = []
    migrations_before: tuple[int, ...] = ()
    migrations_after: tuple[int, ...] = ()
    line_table_absent_after = False
    upgrade: LineProcess | None = None
    new_worker: LineProcess | None = None
    new_code: int | None = None
    new_took_lock = False
    inv1: list[str] = []
    cleanup_errors: list[str] = []
    legacy: LineProcess | None = None
    try:
        try:
            run = await open_row(fault_env, tag)
            legacy = await run.start_worker(
                f'{tag}_old1', LineBuild.BEFORE_LINE_0_8_2,
                app_locator=LEGACY_APP_LOCATOR, worker_profile=LEGACY_PROFILE,
            )
            # The 0.8.2 app declares no separate session URL: its lock session is its main URL.
            if not await wait_lock_held(run, legacy, session_name=legacy.label):
                raise _SetupError(f'0.8.2 worker did not take its lock: {legacy.output_tail()}')
            legacy_ids = tuple(r.worker_id for r in read_liveness(run.observer_url) if r.lock_held)
            migrations_before = read_migration_versions(run.observer_url)
            schema_before_line = (
                stored_state(read_line(run.observer_url))[0] == 'NO_TABLE' and len(migrations_before) > 0
            )
            probe_before, task_id = await _legacy_probe(run, 'before')
            if task_id is not None:
                probe_task_ids.append(task_id)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and legacy is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', OLDER)
                fault_env.mark_fault_injected('horsies upgrade with 0.8.2 workers live')
                if await upgrade.wait_exit(timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S) is None:
                    _ = await upgrade.stop()
                migrations_after = read_migration_versions(run.observer_url)
                line_table_absent_after = stored_state(read_line(run.observer_url))[0] == 'NO_TABLE'
                new_worker, new_code, new_took_lock = await _boot_and_watch(
                    run, f'{tag}_new1', OLDER, timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S,
                )
                if new_code is not None:
                    run.record_exit(new_worker, ExitExpectation.BOOT_REFUSED)
                probe_after, task_id = await _legacy_probe(run, 'after')
                if task_id is not None:
                    probe_task_ids.append(task_id)
                inv1 = evaluate_inv1_task_counts(
                    duplicate_history_counts=[],
                    both_live_and_history_ids=[],
                    expected_counts=read_task_row_counts(run.observer_url, task_ids=probe_task_ids),
                )
                run.exits.append(_exit(legacy.label, await legacy.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            cleanup_errors = await run.cleanup()
    obs = L31Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error,
        legacy_worker_ids=legacy_ids,
        schema_before_line=schema_before_line,
        probe_before_ok=probe_before,
        upgrade_exit_code=None if upgrade is None else upgrade.returncode,
        upgrade_outcome=None if upgrade is None else upgrade_outcome(upgrade),
        upgrade_report='' if upgrade is None else upgrade.output(),
        migrations_unchanged=migrations_after == migrations_before,
        line_table_absent_after=line_table_absent_after,
        new_worker_exit=new_code,
        new_worker_runtime_s=None if new_worker is None else new_worker.runtime_s(),
        refusal_bound_s=bound_s,
        new_worker_took_lock=new_took_lock,
        probe_after_ok=probe_after,
    )
    decision = decide_l31_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'legacy_worker_ids': list(legacy_ids),
            'migrations_before': list(migrations_before),
            'upgrade': f'{obs.upgrade_exit_code}/{obs.upgrade_outcome}',
            'new_worker_exit': new_code,
            'new_worker_runtime_s': obs.new_worker_runtime_s,
            'refusal_bound_s': bound_s,
            'probes': f'before={probe_before} after={probe_after}',
            'invariants_run': (
                'INV-1 for the 0.8.2 probe tasks (direct rows) and INV-5; INV-2, INV-3, INV-4 and INV-6 '
                'not run: this build does not read a database before the release line'
            ),
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
        },
    )
    inv = invariant_report(None, [] if run is None else run.exits)
    inv.violations.extend(inv1)
    _finish(fault_env, [record], inv, cleanup_errors)


# ---------------------------------------------------------------------------
# L32: the upgrade command dies
# ---------------------------------------------------------------------------


async def _start_long_task(app: Horsies, tasks: ReleaseLineTasks, *, label: str, hold_ms: int) -> str:
    """Send one task that holds for ``hold_ms`` and wait until it runs; its id."""
    record = await send_work(tasks, label=label, hold_ms=hold_ms)
    if record.task_id is None or record.outcome is not SendOutcome.APPLIED:
        raise _SetupError(f'long task send refused: {record}')
    deadline = time.monotonic() + WARM_TIMEOUT_S
    while time.monotonic() < deadline:
        detail = await read_task_detail(app, UUID(record.task_id))
        if detail is not None and detail.task_row.status == 'RUNNING':
            return record.task_id
        await asyncio.sleep(MONITOR_POLL_S)
    raise _SetupError(f'long task {record.task_id} did not start')


@pytest.mark.fault_row('L32-killed-during-wait')
@pytest.mark.asyncio(loop_scope='session')
async def test_l32_upgrade_killed_during_the_wait(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L32-killed-during-wait'
    build = LineBuild.NEXT_LINE
    fault = 'kill -9 of horsies upgrade in its drain wait; older workers restart with backoff'
    invariant = (
        'Restarts with no holder are refused with 82 until the abandonment grace passed; the first '
        'restart after it withdraws the request and claims; no migration ran'
    )
    precondition = 'Build of the next line; an older worker draining a held task at the kill'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    bound_s = refusal_bound_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
    hold_s = min(fault_env.timing.drain_timeout_s * L32_DRAIN_HOLD_FRACTION, L32_DRAIN_HOLD_MAX_S)
    tag = 'rl_l32a'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    killed_during_wait = False
    holder_gone = False
    draining_exit: int | None = None
    seen_at: float | None = None
    boots: dict[str, tuple[int | None, bool]] = {}
    boot2_exited_at: float | None = None
    boot3_started_at: float | None = None
    boot3_running = False
    withdrawn = False
    task_after = False
    migrations_before: tuple[int, ...] = ()
    migrations_after: tuple[int, ...] = ()
    task_labels: dict[str, str] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    older: LineProcess | None = None
    tasks: ReleaseLineTasks | None = None
    try:
        try:
            run = await open_row(fault_env, tag)
            app, tasks = await run.producer()
            migrations_before = read_migration_versions(run.observer_url)
            (older,) = await _start_older_workers(run, 1)
            long_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[long_id] = f'{tag}-held'
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and tasks is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', build)
                timeline = LineTimeline()
                deadline = time.monotonic() + _advance_timeout_s(fault_env)
                while time.monotonic() < deadline and upgrade.running:
                    timeline.observe(read_line(run.observer_url), older_line=older_line)
                    if timeline.requested_observed_at is not None:
                        break
                    await asyncio.sleep(MONITOR_POLL_S)
                at_kill = read_line(run.observer_url)
                older_held = lock_held_by(run, older.label)
                _ = upgrade.signal(signal.SIGKILL)
                fault_env.mark_fault_injected('kill -9 of horsies upgrade in its drain wait')
                killed_during_wait = stored_state(at_kill)[0] == 'ADVANCE_REQUESTED' and older_held
                _ = await upgrade.wait_exit(timeout_s=BACKENDS_GONE_TIMEOUT_S)
                holder_gone = await _wait_backends_gone(run, [upgrade.label, f'{upgrade.label}_session'])
                draining_exit = await older.wait_exit(
                    timeout_s=hold_s + fault_env.timing.drain_timeout_s + EXIT_MARGIN_S * 10,
                )
                if draining_exit is not None:
                    run.exits.append(_exit(older.label, draining_exit, ExitExpectation.SUPERSEDED))
                proc1, code1, lock1 = await _boot_and_watch(
                    run, f'{tag}_b1', OLDER, timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S,
                )
                boots['b1'] = (code1, lock1)
                run.record_exit(proc1, ExitExpectation.SUPERSEDED)
                line1 = read_line(run.observer_url)
                seen_at = line1.holder_free_seen_at if isinstance(line1, StoredLine) else None
                if seen_at is not None:
                    await _sleep_until_pg(run, seen_at + ADVANCE_ABANDONMENT_GRACE_S - L32_LOWER_MARGIN_S)
                    proc2, code2, lock2 = await _boot_and_watch(
                        run, f'{tag}_b2', OLDER, timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S,
                    )
                    boot2_exited_at = pg_clock_epoch(run.observer_url)
                    boots['b2'] = (code2, lock2)
                    run.record_exit(proc2, ExitExpectation.SUPERSEDED)
                    await _sleep_until_pg(run, seen_at + ADVANCE_ABANDONMENT_GRACE_S + L32_UPPER_MARGIN_S)
                    boot3_started_at = pg_clock_epoch(run.observer_url)
                    proc3 = await run.start_worker(f'{tag}_b3', OLDER)
                    boot3_running = await wait_lock_held(run, proc3)
                    withdrawn = stored_state(read_line(run.observer_url)) == ('SETTLED', older_line, None)
                    record = await send_work(tasks, label=f'{tag}-after', hold_ms=0)
                    if record.task_id is not None and record.outcome is SendOutcome.APPLIED:
                        task_labels[record.task_id] = record.label
                        report = await verify_row(
                            run, build=OLDER, task_ids=list(task_labels), wait_terminal_s=TASK_DONE_TIMEOUT_S,
                        )
                        task_after = all(completed_once(e) for e in task_ends(report, task_labels))
                    boot3_running = boot3_running and proc3.running
                    if proc3.running:
                        run.exits.append(_exit(proc3.label, await proc3.stop(), ExitExpectation.CLEAN_STOP))
                migrations_after = read_migration_versions(run.observer_url)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            cleanup_errors = await run.cleanup()
    obs = L32WaitObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        killed_during_wait=killed_during_wait,
        holder_gone_after_kill=holder_gone,
        draining_worker_exit=draining_exit,
        holder_free_seen_at=seen_at,
        grace_s=ADVANCE_ABANDONMENT_GRACE_S,
        boot1_exit=boots.get('b1', (None, False))[0],
        boot1_took_lock=boots.get('b1', (None, False))[1],
        boot2_exit=boots.get('b2', (None, False))[0],
        boot2_exited_at=boot2_exited_at,
        boot2_took_lock=boots.get('b2', (None, False))[1],
        boot3_started_at=boot3_started_at,
        boot3_took_lock=boot3_running,
        boot3_exit_before_stop=None,
        withdrawn_to_older_line=withdrawn,
        task_after_completed=task_after,
        migrations_unchanged=migrations_after == migrations_before,
    )
    decision = decide_l32_wait_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'held_task_s': hold_s,
            'holder_free_seen_at': seen_at,
            'grace_s': ADVANCE_ABANDONMENT_GRACE_S,
            'boots': {k: {'exit': v[0], 'took_lock': v[1]} for k, v in boots.items()},
            'boot2_exited_at': boot2_exited_at,
            'boot3_started_at': boot3_started_at,
            'refused_restarts': sum(1 for v in boots.values() if v[0] is not None),
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


@pytest.mark.fault_row('L32-killed-after-migrating')
@pytest.mark.asyncio(loop_scope='session')
async def test_l32_upgrade_killed_after_migrating(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L32-killed-after-migrating'
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = 'kill -9 of horsies upgrade after MIGRATING; an older worker starts; the command runs again'
    invariant = 'The older worker is refused with 82; the rerun continues the chain and returns SETTLED'
    precondition = 'Build of the next line with an Exclusive migration; install lock held to stop at MIGRATING'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[build].line
    fault_version = identities[OLDER].migrations[-1] + 1
    bound_s = refusal_bound_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
    tag = 'rl_l32b'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    migrating_before_kill = False
    killed_gone = False
    migrating_after_kill = False
    older_boot_code: int | None = None
    older_boot_lock = False
    rerun: LineProcess | None = None
    settled_after: int | None = None
    migration_applied = False
    task_labels: dict[str, str] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    older: LineProcess | None = None
    try:
        try:
            run = await open_row(fault_env, tag)
            _app, tasks = await run.producer()
            (older,) = await _start_older_workers(run, 1)
            for index in range(3):
                record = await send_work(tasks, label=f'{tag}-warm-{index}', hold_ms=0)
                if record.task_id is None or record.outcome is not SendOutcome.APPLIED:
                    raise _SetupError(f'warm send refused: {record}')
                task_labels[record.task_id] = record.label
            _ = run.hold_install_lock()
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None:
            try:
                first = await run.start_upgrade(f'{tag}_up1', build)
                watch = await _watch_advance(
                    run, upgrade=first, older_line=older_line, timeout_s=_advance_timeout_s(fault_env),
                    hold_after_migrating_s=INSTALL_LOCK_WAIT_S, stop_when_migrating=True,
                )
                migrating_before_kill = watch.timeline.migrating_observed_at is not None and first.running
                _ = first.signal(signal.SIGKILL)
                fault_env.mark_fault_injected('kill -9 of horsies upgrade after MIGRATING')
                _ = await first.wait_exit(timeout_s=BACKENDS_GONE_TIMEOUT_S)
                killed_gone = await _wait_backends_gone(run, [first.label, f'{first.label}_session'])
                code = await older.wait_exit(timeout_s=_advance_timeout_s(fault_env))
                if code is not None:
                    run.exits.append(_exit(older.label, code, ExitExpectation.SUPERSEDED))
                migrating_after_kill = stored_state(read_line(run.observer_url))[0] == 'MIGRATING'
                boot, older_boot_code, older_boot_lock = await _boot_and_watch(
                    run, f'{tag}_b1', OLDER, timeout_s=bound_s + REFUSAL_WAIT_MARGIN_S,
                )
                run.record_exit(boot, ExitExpectation.SUPERSEDED)
                run.release_install_lock()
                rerun = await run.start_upgrade(f'{tag}_up2', build)
                if await rerun.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{rerun.label} did not end: {rerun.output_tail()}')
                after = read_line(run.observer_url)
                settled_after = after.settled_line if isinstance(after, StoredLine) and after.state == 'SETTLED' else None
                migration_applied = fault_version in read_migration_versions(run.observer_url) and (
                    FAULT_EXCLUSIVE_CONSTRAINT in read_table_constraint_names(run.observer_url, table=TASKS_TABLE)
                )
                report = await verify_row(
                    run, build=build, task_ids=list(task_labels), wait_terminal_s=TASK_DONE_TIMEOUT_S,
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            cleanup_errors = await run.cleanup()
    obs = L32MigratingObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        migrating_observed_before_kill=migrating_before_kill,
        killed_backends_gone=killed_gone,
        line_migrating_after_kill=migrating_after_kill,
        older_boot_exit=older_boot_code,
        older_boot_took_lock=older_boot_lock,
        rerun_exit=None if rerun is None else rerun.returncode,
        rerun_outcome=None if rerun is None else upgrade_outcome(rerun),
        expected_new_line=newer_line,
        settled_line_after=settled_after,
        fault_migration_applied=migration_applied,
        tasks=() if report is None else task_ends(report, task_labels),
    )
    decision = decide_l32_migrating_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'older_boot_exit': older_boot_code,
            'rerun': f'{obs.rerun_exit}/{obs.rerun_outcome}',
            'settled_line_after': settled_after,
            'migration_version': fault_version,
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


# ---------------------------------------------------------------------------
# L33: an older worker loses its session during the drain
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L33')
@pytest.mark.asyncio(loop_scope='session')
async def test_l33_older_worker_loses_its_session_in_the_drain(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L33'
    # A pending migration makes step 5 take the install lock, so MIGRATING is read while it is held.
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    timing = fault_env.timing
    fault = 'pg_terminate_backend of an older worker lock session during its drain for an advance'
    invariant = (
        'The worker cannot take its lock again; MIGRATING no earlier than its owner-gone span after the '
        'kill; exit 79 within its regain bound when its drain outlives that bound'
    )
    precondition = 'Build of the next line; a held task longer than the regain bound; install lock held to read MIGRATING'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    expected_exit = drain_loss_exit(
        drain_timeout_s=float(timing.drain_timeout_s),
        regain_bound_s=timing.liveness_regain_bound_s,
        stop_allowance_s=L33_DRAIN_EXIT_ALLOWANCE_S,
    )
    hold_s = timing.liveness_regain_bound_s + L33_HOLD_PAST_RB_S
    slack_s = 2 * PROBE_INTERVAL_S + CALLER_WORK_BOUND_S
    tag = 'rl_l33'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    killed_in_drain = False
    kill_at: float | None = None
    regained = False
    older_code: int | None = None
    older_exited_at: float | None = None
    recorded_rb_ms: int | None = None
    migrating_at: float | None = None
    upgrade_settled = False
    held_id: str | None = None
    task_labels: dict[str, str] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    older: LineProcess | None = None
    app: Horsies | None = None
    session_name = ''
    try:
        try:
            run = await open_row(fault_env, tag)
            app, tasks = await run.producer()
            (older,) = await _start_older_workers(run, 1)
            session_name = f'{older.label}_session'
            recorded = [r for r in read_liveness(run.observer_url) if r.holder_application_name == session_name]
            recorded_rb_ms = recorded[0].regain_bound_ms if recorded else None
            held_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[held_id] = f'{tag}-held'
            _ = run.hold_install_lock()
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and held_id is not None and older is not None and app is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', build)
                timeline = LineTimeline()
                deadline = time.monotonic() + _advance_timeout_s(fault_env)
                while time.monotonic() < deadline and timeline.requested_observed_at is None and upgrade.running:
                    timeline.observe(read_line(run.observer_url), older_line=older_line)
                    await asyncio.sleep(MONITOR_POLL_S)
                # The worker reads the request at its next liveness probe; its drain runs from then on.
                await asyncio.sleep(PROBE_INTERVAL_S + L33_KILL_AFTER_PROBE_S)
                state = stored_state(read_line(run.observer_url))[0]
                detail = await read_task_detail(app, UUID(held_id))
                pids = sorted(advisory_lock_holder_pids(run.observer_url, application_name=session_name))
                if state == 'ADVANCE_REQUESTED' and pids and detail is not None and detail.task_row.status == 'RUNNING':
                    signalled, kill_at = terminate_backend(run.observer_url, pid=pids[0])
                    killed_in_drain = signalled
                fault_env.mark_fault_injected('pg_terminate_backend of the lock session in the drain')
                while time.monotonic() < deadline and upgrade.running:
                    read = await asyncio.to_thread(read_line, run.observer_url)
                    timeline.observe(read, older_line=older_line)
                    if kill_at is not None and await asyncio.to_thread(lock_held_by, run, older.label):
                        regained = True
                    if timeline.migrating_observed_at is not None:
                        migrating_at = timeline.migrating_at
                        await asyncio.sleep(HOLD_AFTER_MIGRATING_S)
                        run.release_install_lock()
                        break
                    await asyncio.sleep(MONITOR_POLL_S)
                run.release_install_lock()
                if await upgrade.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{upgrade.label} did not end: {upgrade.output_tail()}')
                upgrade_settled = upgrade.returncode == 0 and upgrade_outcome(upgrade) == 'SETTLED'
                older_code = await older.wait_exit(timeout_s=hold_s + EXIT_MARGIN_S)
                older_exited_at = older.exited_epoch
                if older_code is not None:
                    run.record_exit(
                        older,
                        ExitExpectation.FAIL_CLOSED
                        if expected_exit.value == 'LIVENESS_LOST'
                        else ExitExpectation.SUPERSEDED,
                    )
                if upgrade_settled:
                    newer = await run.start_worker(f'{tag}_n1', build)
                    if not await wait_lock_held(run, newer):
                        raise RuntimeError(f'{newer.label} did not take its lock: {newer.output_tail()}')
                    recovery_wait_s = timing.owner_gone_span_s + 2 * timing.check_interval_s + VERIFY_EXTRA_S
                    report = await verify_row(
                        run, build=build, task_ids=list(task_labels), wait_terminal_s=recovery_wait_s,
                    )
                    run.exits.append(_exit(newer.label, await newer.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            cleanup_errors = await run.cleanup()
    ends = () if report is None else task_ends(report, task_labels)
    obs = L33Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        killed_during_drain=killed_in_drain,
        kill_at=kill_at,
        regained_after_kill=regained,
        expected_exit=expected_exit,
        older_exit_code=older_code,
        older_exited_at=older_exited_at,
        regain_bound_s=timing.liveness_regain_bound_s,
        probe_interval_s=PROBE_INTERVAL_S,
        exit_margin_s=EXIT_MARGIN_S,
        recorded_regain_bound_ms=recorded_rb_ms,
        owner_gone_margin_s=OWNER_GONE_MARGIN_S,
        observation_slack_s=slack_s,
        migrating_at=migrating_at,
        upgrade_settled=upgrade_settled,
        held_task=ends[0] if ends else None,
    )
    decision = decide_l33_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'expected_exit': expected_exit.value,
            'drain_timeout_s': timing.drain_timeout_s,
            'regain_bound_s': timing.liveness_regain_bound_s,
            'recorded_regain_bound_ms': recorded_rb_ms,
            'held_task_s': hold_s,
            'kill_at': kill_at,
            'older_exit_code': older_code,
            'older_exit_after_kill_s': (
                None if older_exited_at is None or kill_at is None else round(older_exited_at - kill_at, 3)
            ),
            'migrating_after_kill_s': (
                None if migrating_at is None or kill_at is None else round(migrating_at - kill_at, 3)
            ),
            'held_task': None if not ends else {'status': ends[0].status, 'error_code': ends[0].error_code},
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    _finish(fault_env, [record], invariant_report(report, [] if run is None else run.exits), cleanup_errors)


# ---------------------------------------------------------------------------
# L35: send_in of older-line producers across the advance
# ---------------------------------------------------------------------------


L35_ROWS: Final[dict[L35Kind, str]] = {
    L35Kind.DRAIN_READ_COMMITTED: 'L35-drain-read-committed',
    L35Kind.MIGRATING_READ_COMMITTED: 'L35-migrating-read-committed',
    L35Kind.MIGRATING_REPEATABLE_READ: 'L35-migrating-repeatable-read',
}


@dataclass(slots=True)
class _SendInRun:
    kind: L35Kind
    ran: bool = False
    started_at: float | None = None
    ended_at: float | None = None
    snapshot_at: float | None = None
    answer: SendInAnswer | None = None
    answer_code: str | None = None
    fence_answered: bool = False
    committed: bool = False
    task_id: str | None = None
    label: str = ''


async def _send_in(
    app: Horsies,
    tasks: ReleaseLineTasks,
    conn: psycopg.AsyncConnection[Any],
    sub: _SendInRun,
    *,
    order_key: str,
) -> None:
    """Insert an order row and ``send_in`` one task in the open transaction of
    ``conn``; then commit and read the command's answer."""
    await conn.execute('INSERT INTO fault_send_in_orders (order_key) VALUES (%s)', (order_key,))
    sub.label = order_key
    sub.started_at = time.time()
    result = await tasks.work.send_in_async(
        AppTransaction(conn, database=SEND_IN_APP_DATABASE), label=order_key, hold_ms=0,
    )
    sub.ended_at = time.time()
    sub.ran = True
    command_id = None
    match result:
        case Ok(ok_value=Queued(command_id=queued_id)):
            sub.answer = SendInAnswer.QUEUED
            command_id = queued_id
        case Err(err_value=TaskSendInReleaseLineAdvanced(seen=seen) as err):
            sub.answer = SendInAnswer.LINE_ADVANCED
            sub.fence_answered = isinstance(seen, FenceAnswered)
            sub.answer_code = err.code.value
        case Err(err_value=err):
            sub.answer = SendInAnswer.OTHER
            sub.answer_code = type(err).__name__
        case _:
            sub.answer = SendInAnswer.OTHER
    try:
        await conn.commit()
        sub.committed = True
    except psycopg.Error as exc:
        sub.answer_code = f'{sub.answer_code}; commit: {exc.sqlstate}'
        await conn.rollback()
    if command_id is not None and sub.committed:
        answer = await app.command_result_async(command_id)
        match answer:
            case Ok(ok_value=CommandApplied(answer=TaskEnqueued(handle=handle))):
                sub.task_id = str(handle.task_id)
            case _:
                sub.answer_code = f'command answer: {answer!r}'


@pytest.mark.fault_row('L35-drain-read-committed')
@pytest.mark.fault_row('L35-migrating-read-committed')
@pytest.mark.fault_row('L35-migrating-repeatable-read')
@pytest.mark.asyncio(loop_scope='session')
async def test_l35_send_in_across_the_advance(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = 'send_in of an older-line producer during horsies upgrade (drain, then MIGRATING)'
    invariant = (
        'During the drain send_in applies; after MIGRATING it is refused as advanced by the write fence, '
        'writes nothing, also in repeatable read with a snapshot before MIGRATING, and the caller transaction commits'
    )
    precondition = 'Build of the next line with an Exclusive migration; install lock held to keep MIGRATING'
    identities = await _gate_builds(
        fault_env, rows=list(L35_ROWS.values()), fault=fault, invariant=invariant,
        precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    hold_s = min(fault_env.timing.drain_timeout_s * L32_DRAIN_HOLD_FRACTION, L32_DRAIN_HOLD_MAX_S)
    tag = 'rl_l35'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    subs = {kind: _SendInRun(kind=kind) for kind in L35Kind}
    timeline = LineTimeline()
    upgrade: LineProcess | None = None
    upgrade_settled = False
    task_labels: dict[str, str] = {}
    report: VerifyReport | None = None
    cleanup_errors: list[str] = []
    rr_conn: psycopg.AsyncConnection[Any] | None = None
    older: LineProcess | None = None
    app: Horsies | None = None
    tasks: ReleaseLineTasks | None = None
    try:
        try:
            run = await open_row(fault_env, tag)
            app, tasks = await run.producer(app_databases={SEND_IN_APP_DATABASE: SameAsHorsiesDatabase()})
            (older,) = await _start_older_workers(run, 1)
            long_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[long_id] = f'{tag}-held'
            _ = run.hold_install_lock()
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and app is not None and tasks is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', build)
                fault_env.mark_fault_injected('horsies upgrade with older-line send_in producers')
                deadline = time.monotonic() + _advance_timeout_s(fault_env)
                while time.monotonic() < deadline and timeline.requested_observed_at is None and upgrade.running:
                    timeline.observe(read_line(run.observer_url), older_line=older_line)
                    await asyncio.sleep(MONITOR_POLL_S)
                # Drain: send_in in read committed, then a repeatable read transaction takes its snapshot.
                async with await psycopg.AsyncConnection.connect(run.url(f'{tag}_rc_drain')) as conn:
                    await _send_in(app, tasks, conn, subs[L35Kind.DRAIN_READ_COMMITTED], order_key=f'{tag}-rc-drain')
                rr_conn = await psycopg.AsyncConnection.connect(run.url(f'{tag}_rr'))
                await rr_conn.set_isolation_level(psycopg.IsolationLevel.REPEATABLE_READ)
                snapshot_row = await (await rr_conn.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())')).fetchone()
                subs[L35Kind.MIGRATING_REPEATABLE_READ].snapshot_at = (
                    None if snapshot_row is None else float(snapshot_row[0])
                )
                while time.monotonic() < deadline and timeline.migrating_observed_at is None and upgrade.running:
                    timeline.observe(await asyncio.to_thread(read_line, run.observer_url), older_line=older_line)
                    await asyncio.sleep(MONITOR_POLL_S)
                if timeline.migrating_observed_at is not None:
                    async with await psycopg.AsyncConnection.connect(run.url(f'{tag}_rc_mig')) as conn:
                        await _send_in(
                            app, tasks, conn, subs[L35Kind.MIGRATING_READ_COMMITTED], order_key=f'{tag}-rc-migrating',
                        )
                    await _send_in(
                        app, tasks, rr_conn, subs[L35Kind.MIGRATING_REPEATABLE_READ], order_key=f'{tag}-rr-migrating',
                    )
                run.release_install_lock()
                if await upgrade.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{upgrade.label} did not end: {upgrade.output_tail()}')
                upgrade_settled = upgrade.returncode == 0 and upgrade_outcome(upgrade) == 'SETTLED'
                code = await older.wait_exit(timeout_s=hold_s + EXIT_MARGIN_S)
                if code is not None:
                    run.exits.append(_exit(older.label, code, ExitExpectation.SUPERSEDED))
                drain = subs[L35Kind.DRAIN_READ_COMMITTED]
                if drain.task_id is not None:
                    task_labels[drain.task_id] = drain.label
                if upgrade_settled:
                    newer = await run.start_worker(f'{tag}_n1', build)
                    if not await wait_lock_held(run, newer):
                        raise RuntimeError(f'{newer.label} did not take its lock: {newer.output_tail()}')
                    report = await verify_row(
                        run, build=build, task_ids=list(task_labels), wait_terminal_s=TASK_DONE_TIMEOUT_S,
                    )
                    run.exits.append(_exit(newer.label, await newer.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if rr_conn is not None and not rr_conn.closed:
            await rr_conn.close()
        if run is not None:
            cleanup_errors = await run.cleanup()
    ends = {} if report is None else {e.task_id: e for e in task_ends(report, task_labels)}
    shared = L35SharedObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        requested_at=timeline.requested_at,
        migrating_at=timeline.migrating_at,
        migrating_observed_at=timeline.migrating_observed_at,
        upgrade_settled=upgrade_settled,
        unexpected_listed_task_ids=(
            () if report is None else tuple(t for t in report.listed_task_ids if t not in task_labels)
        ),
    )
    records: list[RowRecord] = []
    for kind, row in L35_ROWS.items():
        sub = subs[kind]
        end = None if sub.task_id is None else ends.get(sub.task_id)
        decision = decide_l35_subcase(
            shared,
            L35SubcaseObservation(
                kind=kind,
                ran=sub.ran,
                send_started_at=sub.started_at,
                send_ended_at=sub.ended_at,
                snapshot_at=sub.snapshot_at,
                answer=sub.answer,
                answer_code=sub.answer_code,
                fence_answered=sub.fence_answered,
                committed_after=sub.committed,
                task_completed_once=end is not None and completed_once(end),
            ),
        )
        records.append(
            _record(
                fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
                decision=decision, started=started, cleanup_errors=cleanup_errors,
                metrics={
                    'kind': kind.value,
                    'answer': None if sub.answer is None else sub.answer.value,
                    'answer_code': sub.answer_code,
                    'fence_answered': sub.fence_answered,
                    'committed': sub.committed,
                    'snapshot_at': sub.snapshot_at,
                    'send_started_at': sub.started_at,
                    'requested_at': timeline.requested_at,
                    'migrating_at': timeline.migrating_at,
                    'migrating_observed_at': timeline.migrating_observed_at,
                    'old_format_rows': 'not exercised: the advance migration of this build converts no rows',
                    'setup_error': setup_error,
                    'post_fault_error': shared.post_fault_error,
                },
            ),
        )
    _finish(fault_env, records, invariant_report(report, [] if run is None else run.exits), cleanup_errors)
