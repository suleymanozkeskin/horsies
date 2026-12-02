"""Fault rows of the release line: two builds of different release lines in one run.

Each row runs on a database of its own (``release_line_support.open_row``) with
workers, ``horsies upgrade`` and a verifier as child processes of the runner,
each with the venv of its build (``faults/tier1/Dockerfile``): the build under
test (line ``M``), the fault harness build variants of
``core/src/fault_harness_build.rs`` (``next-line``: ``M + 1``, same chain;
``next-line-exclusive-migration``: ``M + 1`` and one ``Exclusive`` migration;
``same-line-online-migration``: ``M`` and one ``Online`` migration, a
nullable column), and horsies 0.8.2 (before the release line). A
session-scoped probe installs each build on an empty database and checks its
line and chain before a row uses it.

- ``L14`` (``schema-version-gate/mixed-builds``): workers and producers of
  ``M`` under load; ``horsies upgrade`` of ``M + 1`` with an ``Exclusive``
  migration. Older workers stop claiming within ``P_probe`` of the request,
  drain and exit 82 with their rows deleted; older producers send during the
  drain and are refused with ``RELEASE_LINE_SUPERSEDED`` (or
  ``RELEASE_LINE_NEWER`` once the line settles) from ``MIGRATING`` on, writing
  nothing; ``MIGRATING`` comes after a sample with every older lock
  free and a sample with no older worker backend; the command returns
  ``SETTLED``; a worker of ``M + 1`` completes every task once. "No 42883 in
  a worker log" is not exercised: the advance changes no function signature.
- ``L30`` (``schema-version-gate/release-line``): as ``L14`` with an advance
  whose chain equals ``M``'s (a contract change with no SQL migration).
- ``L34`` (``schema-version-gate/release-line``): a worker of ``M + 1`` on a
  database settled at ``M`` is refused with exit 1 and the cause
  ``RELEASE_LINE_NOT_YET_ADVANCED`` within the start-to-lock time of a worker
  of the same build plus one connect and one statement; no request is
  written; the older worker keeps working.
- ``L29`` (``schema-version-gate/release-line``): workers of the build under
  test under load; a build of the same line starts and applies its ``Online``
  migration beside them; no worker stops, every older worker starts a task
  after the migration commit, every task completes once.
  ``L29-older-build-starts-after-migration``: a fresh worker, a fresh
  producer and ``horsies upgrade`` of the build under test, started after
  that migration, start, install, send and run (invariant 5).
- ``L31`` (``schema-version-gate/release-line``): workers of 0.8.2 live;
  ``horsies upgrade`` of the build under test returns
  ``WORKERS_WITHOUT_RELEASE_LINE`` naming them in its report line, migrates
  nothing; a worker of the build under test is refused at once with the
  cause ``RELEASE_LINE_NOT_YET_ADVANCED``; the 0.8.2 fleet keeps working.
  Shared invariants 1 (direct rows) and 5 run only.
- ``L32-killed-during-wait`` / ``L32-killed-after-migrating``
  (``schema-version-gate/release-line``): ``kill -9`` of ``horsies upgrade``
  (a) in the drain wait: older workers that restart with backoff are refused
  with 82 until the abandonment grace passed with no holder, then one
  withdraws the request and claims; (b) after ``MIGRATING``: an older worker
  is refused with 82 and a rerun of the command runs the chain to
  ``SETTLED`` (a partly applied chain is not exercised).
- ``L33-owner-gone-wait`` / ``L33-exit-79``
  (``owner-gone-rule/drain-session-loss``): ``pg_terminate_backend`` of an
  older worker's lock session in its drain (its liveness row draining); the
  worker cannot take its lock again; ``MIGRATING`` waits its owner-gone span
  after the kill; exit 79 within its regain bound (``default-bounds`` only:
  on ``fast`` the drain timeout ends the drain first).
- ``L35-*`` (``send-in/advance``): ``send_in`` of an older-line producer in a
  read committed transaction during the drain applies; one whose transaction
  stays open when the command reaches ``MIGRATING`` makes the ``MIGRATING``
  write wait for its commit; after ``MIGRATING`` a ``send_in`` is refused by
  the write fence as advanced and writes nothing, in read committed and in
  repeatable read with a snapshot taken before ``MIGRATING``, and the
  caller's transaction still commits. "No row of the old format" is not
  exercised: the advance migration converts no rows.

Windows: a row that reads ``MIGRATING`` holds the install lock (the session
advisory lock of every installer) from the first read of the request until it
reads ``MIGRATING`` (plus a hold of named length). Step 5 of ``horsies
upgrade`` waits for it when the advance has a migration to apply. Every poll
during the hold reads the tries of the install lock (an installer that waits
polls ``pg_try_advisory_lock`` and never queues in ``pg_locks``): only the
command may try it, and only at ``MIGRATING``; anything else makes the row
INCONCLUSIVE. ``L30``
holds nothing (no migration is pending, so the settle takes no install lock):
its drain ends no earlier than the last read that still found the request,
and sends after the first read of the new settled line are after
``MIGRATING``.

Clocks: stored-line times, liveness and backend reads, migration times,
attempt claims and starts are PostgreSQL clock reads; send times and process
exits are the runner's ``time.time()``; both read one kernel clock (one
Docker host). Start-to-lock and refusal times are the runner's monotonic
clock.
"""

from __future__ import annotations

import asyncio
import json
import signal
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
import pytest

from horsies import (
    AppTransaction,
    CommandApplied,
    CommandId,
    Err,
    FenceAnswered,
    Horsies,
    Ok,
    Queued,
    SameAsHorsiesDatabase,
    TaskEnqueued,
    TaskSendApplied,
    TaskSendInReleaseLineNewer,
    TaskSendInReleaseLineSuperseded,
    TaskSendRefused,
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
    parse_upgrade_report,
    parse_worker_start_cause,
    pg_clock_epoch,
    read_backends_with_prefixes,
    read_line,
    read_liveness,
    read_liveness_sample,
    read_migration_installed_on,
    read_migration_presence,
    read_migration_versions,
    read_table_constraint_names,
    read_task_row_counts,
    spawn_line_process,
    table_lock_waiters,
    terminate_backend,
    worker_env,
)
from faults.tier1.harness.release_line_verdicts import (
    CommandEnd,
    CommandExited,
    CommandNotStarted,
    CommandRunning,
    DrainLossExit,
    HandshakeObservation,
    InstallAnswer,
    InstallNotRun,
    KeepHolding,
    L29Observation,
    L29OlderBuildObservation,
    L31Observation,
    L32MigratingObservation,
    L32WaitObservation,
    L33Observation,
    L34Observation,
    L35Kind,
    L35SharedObservation,
    L35SubcaseObservation,
    OpenHoldEnd,
    SendInAnswer,
    SendOutcome,
    SendRecord,
    completed_once,
    decide_handshake_verdict,
    decide_l29_older_build_verdict,
    decide_l29_verdict,
    decide_l31_verdict,
    decide_l32_migrating_verdict,
    decide_l32_wait_verdict,
    decide_l33_exit_79_verdict,
    decide_l33_owner_gone_wait_verdict,
    decide_l34_verdict,
    decide_l35_subcase,
    describe_command_end,
    drain_loss_exit,
    open_hold_step,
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
    IDENTITY_UPGRADE_TIMEOUT_S,
    INSTALL_HOLD_MARGIN_S,
    INSTALL_LOCK_WAIT_S,
    MONITOR_POLL_S,
    RELEASE_LINE_TABLE,
    TASKS_TABLE,
    BuildIdentity,
    BuildMissing,
    InstallHold,
    LineTimeline,
    ProducerLoop,
    RowRun,
    command_session_names,
    install_answer,
    invariant_report,
    liveness_rows_of,
    lock_held_by,
    open_row,
    poll_line,
    refusal_allowance_s,
    require_builds,
    send_work,
    stored_state,
    task_ends,
    upgrade_outcome,
    verify_row,
    wait_lock_held,
    wait_lock_held_s,
    worker_id_of,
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
# What an older worker's last claim may follow its probe read of the request by: the commit of
# the request after its stored time, and the probe statement itself.
STOP_CLAIM_ALLOWANCE_S: Final = 1.0
REFUSAL_WAIT_MARGIN_S: Final = 10.0
TASK_DONE_TIMEOUT_S: Final = 90.0
EXIT_MARGIN_S: Final = 3.0
BACKENDS_GONE_TIMEOUT_S: Final = 15.0
# The slice of one sleep while the harness waits for a PostgreSQL clock time.
PG_SLEEP_SLICE_S: Final = 5.0
L32_LOWER_MARGIN_S: Final = 60.0
L32_UPPER_MARGIN_S: Final = 10.0
L32_DRAIN_HOLD_MAX_S: Final = 30.0
L32_DRAIN_HOLD_FRACTION: Final = 0.8
# The end of the drained worker after its held task: its stop steps and process exit.
L32_DRAIN_EXIT_MARGIN_S: Final = 30.0
L33_HOLD_PAST_RB_S: Final = 30.0
# The stop steps after a drain timeout (child kill wait and outcome writes) that must fit
# before the regain bound for the drain to end first.
L33_DRAIN_EXIT_ALLOWANCE_S: Final = 30.0
# The worker reads the request at its next liveness probe and writes its drain flag at the start
# of its stop: the flag is waited for at most one probe interval plus this allowance.
L33_DRAINING_WAIT_ALLOWANCE_S: Final = 2.0
L29_LOAD_AFTER_MIGRATION_S: Final = 15.0
L29_UPGRADE_TIMEOUT_S: Final = 60.0
L29_OLDER_BUILD_SENDS: Final = 6
L29_OLDER_BUILD_ROW: Final = 'L29-older-build-starts-after-migration'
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
    note: str | None = None,
) -> RowRecord:
    """The record of one row; ``note`` (a claim not exercised, the invariants
    run) is appended to the summary."""
    summary = decision.reason or ''
    if note is not None:
        summary = f'{summary}; {note}'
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
    pairs: Sequence[tuple[RowRecord, InvariantReport]],
    cleanup_errors: Sequence[str],
) -> None:
    fault_env.record_each_with_invariants(pairs)
    if cleanup_errors:
        pytest.fail(f'{pairs[0][0].row}: cleanup errors beside the verdict: {list(cleanup_errors)}')


async def _start_older_workers(run: RowRun, count: int) -> tuple[list[LineProcess], list[float]]:
    """``count`` workers of the build under test, each holding its lock, and
    the start-to-lock time of each (the control of a refused start)."""
    workers: list[LineProcess] = []
    controls: list[float] = []
    for index in range(1, count + 1):
        proc = await run.start_worker(f'{run.tag}_m{index}', OLDER)
        seconds = await wait_lock_held_s(run, proc)
        if seconds is None:
            raise _SetupError(f'{proc.label} did not take its liveness lock: {proc.output_tail()}')
        workers.append(proc)
        controls.append(seconds)
    return workers, controls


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


@dataclass(frozen=True, slots=True)
class _HoldPoll:
    """The install lock hold to check on each poll of a wait, with the timeline
    of the stored line that its check reads."""

    hold: InstallHold
    timeline: LineTimeline
    older_line: int


async def _boot_and_watch(
    run: RowRun,
    label: str,
    build: LineBuild,
    *,
    timeout_s: float,
    hold_poll: _HoldPoll | None = None,
) -> tuple[LineProcess, int | None, bool]:
    """Start a worker and watch it until it exits or ``timeout_s``: its exit
    code (``None`` while it runs) and whether its lock was ever seen held.
    With ``hold_poll``, each watch step checks the install lock tries."""
    proc = await run.start_worker(label, build)
    took_lock = False
    deadline = time.monotonic() + timeout_s
    while proc.running and time.monotonic() < deadline:
        if hold_poll is not None:
            _ = await poll_line(
                run, hold_poll.timeline, older_line=hold_poll.older_line, hold=hold_poll.hold,
            )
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
        await asyncio.sleep(min(remaining, PG_SLEEP_SLICE_S))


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
    invariant = (
        'Refused with exit 1 and RELEASE_LINE_NOT_YET_ADVANCED within the start-to-lock time of a worker '
        'of the same build plus one connect and one statement; no request written; the older worker keeps working'
    )
    precondition = 'Build of the next line (fault harness build variant next-line)'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition,
        builds=[LineBuild.NEXT_LINE],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[LineBuild.NEXT_LINE].line
    allowance_s = refusal_allowance_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    older_held = False
    line_before_ok = False
    control_s: float | None = None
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
            (older,), (control_s,) = await _start_older_workers(run, 1)
            for index in range(3):
                record = await send_work(tasks, label=f'rl_l34-warm-{index}', hold_ms=0)
                if record.task_id is None or record.outcome is not SendOutcome.APPLIED:
                    raise _SetupError(f'warm send refused: {record}')
                task_labels[record.task_id] = record.label
            older_held = lock_held_by(run, older.label)
            line_before_ok = stored_state(read_line(run.observer_url)) == ('SETTLED', older_line, None)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and tasks is not None and control_s is not None:
            try:
                newer, newer_code, newer_took_lock = await _boot_and_watch(
                    run, 'rl_l34_n1', LineBuild.NEXT_LINE,
                    timeout_s=control_s + allowance_s + REFUSAL_WAIT_MARGIN_S,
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
    newer_cause = None if newer is None else parse_worker_start_cause(newer.output())
    obs = L34Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        older_line=older_line,
        newer_line=newer_line,
        older_lock_held_at_start=older_held,
        line_settled_at_older_before=line_before_ok,
        control_start_to_lock_s=control_s,
        refusal_allowance_s=allowance_s,
        newer_exit_code=newer_code,
        newer_runtime_s=None if newer is None else newer.runtime_s(),
        newer_cause=newer_cause,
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
            'newer_cause': newer_cause,
            'newer_runtime_s': obs.newer_runtime_s,
            'control_start_to_lock_s': control_s,
            'refusal_allowance_s': allowance_s,
            'newer_took_lock': newer_took_lock,
            'line_unchanged': line_unchanged,
            'tasks_after_sent': sent_after,
            'tasks_completed_once': sum(completed_once(t) for t in obs.tasks),
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    inv = invariant_report(report, [] if run is None else run.exits)
    _finish(fault_env, [(record, inv)], cleanup_errors)


# ---------------------------------------------------------------------------
# L14 and L30: the handshake of an advance
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _AdvanceWatch:
    """What the polls of one advance saw (PostgreSQL clock)."""

    timeline: LineTimeline
    last_older_lock_held_at: float | None = None
    older_held_at_request: int | None = None
    first_all_free_at: float | None = None
    first_no_older_backend_at: float | None = None


async def _watch_advance(
    run: RowRun,
    *,
    upgrade: LineProcess,
    older_line: int,
    older_labels: Sequence[str],
    timeout_s: float,
    hold: InstallHold | None,
    hold_after_migrating_s: float,
    stop_when_migrating: bool = False,
) -> _AdvanceWatch:
    """Poll the stored line (and, with ``hold``, the install lock tries), the
    older locks and the backends of the older workers until the command ends
    (or, with ``stop_when_migrating``, until ``MIGRATING`` is read). The hold
    is taken at the first read of the request and released
    ``hold_after_migrating_s`` after ``MIGRATING`` is read (or at the end)."""
    watch = _AdvanceWatch(timeline=LineTimeline())
    release_due: float | None = None
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        _ = await poll_line(run, watch.timeline, older_line=older_line, hold=hold)
        sample = await asyncio.to_thread(read_liveness_sample, run.observer_url)
        held = [r for r in sample.rows if r.release_line == older_line and r.lock_held]
        if held:
            watch.last_older_lock_held_at = sample.read_from
        if watch.timeline.requested_observed_at is not None:
            if watch.older_held_at_request is None:
                watch.older_held_at_request = len(held)
            if not held and watch.first_all_free_at is None:
                watch.first_all_free_at = sample.read_to
            if older_labels and watch.first_no_older_backend_at is None:
                backends = await asyncio.to_thread(
                    read_backends_with_prefixes, run.observer_url, prefixes=older_labels,
                )
                if not backends.application_names:
                    watch.first_no_older_backend_at = backends.read_to
        if watch.timeline.migrating_observed_at is not None:
            if stop_when_migrating:
                return watch
            if release_due is None:
                release_due = time.monotonic() + hold_after_migrating_s
            if hold is not None and time.monotonic() >= release_due:
                hold.release(run)
        if not upgrade.running:
            break
        await asyncio.sleep(MONITOR_POLL_S)
    if hold is not None and not stop_when_migrating:
        hold.release(run)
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


@dataclass(frozen=True, slots=True)
class _HandshakeSpec:
    row: str
    build: LineBuild
    holds_install_lock: bool


async def _run_handshake(fault_env: FaultEnv, spec: _HandshakeSpec) -> None:
    started = time.monotonic()
    row = spec.row
    build = spec.build
    expects_migration = build is LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = (
        f'Workers and producers of line M under load; horsies upgrade of line M + 1 '
        f'({"with an Exclusive migration" if expects_migration else "chain equal to M"})'
    )
    invariant = (
        'Older workers stop claiming within P_probe of the request, drain, exit 82 with rows deleted; older '
        'sends apply in the drain and are refused RELEASE_LINE_SUPERSEDED or RELEASE_LINE_NEWER from MIGRATING on, writing nothing; '
        'MIGRATING after a sample with every older lock free and one with no older worker backend; SETTLED; '
        'workers of M + 1 complete every task once'
    )
    hold_text = 'install lock held from the request to MIGRATING' if spec.holds_install_lock else 'no install lock hold'
    precondition = f'Build of the next line (fault harness build variant {build.value}); {hold_text}'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[build].line
    fault_version = identities[OLDER].migrations[-1] + 1
    tag = f'rl_{row.lower()}'
    hold = InstallHold(command_label=f'{tag}_up') if spec.holds_install_lock else None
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
            older, _controls = await _start_older_workers(run, OLDER_WORKER_COUNT)
            older_ids = liveness_rows_of(run, release_line=older_line)
            producer = ProducerLoop(tasks=tasks, tag=tag)
            producer.start()
            await _warm(producer)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and producer is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', build)
                fault_env.mark_fault_injected(f'horsies upgrade of {build.value} under load')
                watch = await _watch_advance(
                    run, upgrade=upgrade, older_line=older_line, older_labels=[p.label for p in older],
                    timeout_s=_advance_timeout_s(fault_env), hold=hold,
                    hold_after_migrating_s=HOLD_AFTER_MIGRATING_S,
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
        install_hold_violation=None if hold is None else hold.violation,
        producer_error=None if producer is None else producer.error,
        expects_migration=expects_migration,
        older_worker_ids=older_ids,
        older_held_at_request=0 if watch is None or watch.older_held_at_request is None else watch.older_held_at_request,
        requested_at=None if timeline is None else timeline.requested_at,
        migrating_at=None if timeline is None else timeline.migrating_at,
        drain_end_at=None if timeline is None else timeline.drain_end_at,
        post_drain_observed_at=None if timeline is None else timeline.post_drain_observed_at,
        last_older_lock_held_at=None if watch is None else watch.last_older_lock_held_at,
        first_all_free_at=None if watch is None else watch.first_all_free_at,
        first_no_older_backend_at=None if watch is None else watch.first_no_older_backend_at,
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
        probe_interval_s=PROBE_INTERVAL_S,
        stop_claim_allowance_s=STOP_CLAIM_ALLOWANCE_S,
        min_after_migrating_sends=MIN_AFTER_MIGRATING_SENDS,
    )
    decision = decide_handshake_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        note=(
            'no 42883 in a worker log: not exercised (the advance changes no function signature); '
            'replaced by a sample with no older worker backend before MIGRATING'
        ),
        metrics={
            'build': build.value,
            'older_line': older_line,
            'newer_line': newer_line,
            'sends': sends_summary(sends),
            'send_timeline_from_request': send_timeline(sends, origin=obs.requested_at),
            'requested_at': obs.requested_at,
            'migrating_at': obs.migrating_at,
            'migrating_observed_at': None if timeline is None else timeline.migrating_observed_at,
            'drain_end_at': obs.drain_end_at,
            'post_drain_observed_at': obs.post_drain_observed_at,
            'last_older_lock_held_at': obs.last_older_lock_held_at,
            'first_all_free_at': obs.first_all_free_at,
            'first_no_older_backend_at': obs.first_no_older_backend_at,
            'older_claims_after_request_s': sorted(
                round(t.claimed_at - obs.requested_at, 3)
                for t in obs.tasks
                if obs.requested_at is not None and t.claimed_at is not None and t.worker_id in set(older_ids)
                and t.claimed_at >= obs.requested_at
            ),
            'older_exit_codes': list(obs.older_exit_codes),
            'upgrade': f'{obs.upgrade_exit_code}/{obs.upgrade_outcome}',
            'migrations_added': [v for v in migrations_after if v not in migrations_before],
            **({} if hold is None else hold.metrics()),
            # Diagnostic only, never a verdict input: lines naming SQLSTATE 42883 in the
            # output of the older workers.
            'older_output_42883_lines': worker_log_count(older, '42883'),
            'producer_error': obs.producer_error,
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    inv = invariant_report(report, [] if run is None else run.exits)
    _finish(fault_env, [(record, inv)], cleanup_errors)


@pytest.mark.fault_row('L14')
@pytest.mark.asyncio(loop_scope='session')
async def test_l14_advance_with_an_exclusive_migration(fault_env: FaultEnv) -> None:
    await _run_handshake(
        fault_env,
        _HandshakeSpec(row='L14', build=LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION, holds_install_lock=True),
    )


@pytest.mark.fault_row('L30')
@pytest.mark.asyncio(loop_scope='session')
async def test_l30_contract_change_with_no_sql_migration(fault_env: FaultEnv) -> None:
    # No migration is pending, so the settle takes no install lock: no hold.
    await _run_handshake(
        fault_env,
        _HandshakeSpec(row='L30', build=LineBuild.NEXT_LINE, holds_install_lock=False),
    )


# ---------------------------------------------------------------------------
# L29: a release that keeps the line, and an older build started after it
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _MigrationWatch:
    """The start of the same-line build: when its migration was first seen
    (an upper bound of its commit) and the older locks of each sample."""

    seen_at: float | None = None
    newer_took_lock: bool = False
    # (read_from, read_to, older locks held) of each liveness sample.
    samples: list[tuple[float, float, int]] = field(default_factory=list[tuple[float, float, int]])


async def _watch_same_line_start(
    run: RowRun,
    *,
    newer: LineProcess,
    older: Sequence[LineProcess],
    version: int,
) -> _MigrationWatch:
    """Poll the bookkeeping row of ``version`` and the liveness locks until
    ``newer`` holds its lock, exits, or ``LOCK_HELD_TIMEOUT_S`` passes."""
    watch = _MigrationWatch()
    older_sessions = {f'{p.label}_session' for p in older}
    deadline = time.monotonic() + LOCK_HELD_TIMEOUT_S_L29
    while time.monotonic() < deadline and newer.running:
        clock, present = await asyncio.to_thread(read_migration_presence, run.observer_url, version=version)
        if present and watch.seen_at is None:
            watch.seen_at = clock
        sample = await asyncio.to_thread(read_liveness_sample, run.observer_url)
        held = sum(1 for r in sample.rows if r.holder_application_name in older_sessions)
        watch.samples.append((sample.read_from, sample.read_to, held))
        if any(r.holder_application_name == f'{newer.label}_session' for r in sample.rows):
            watch.newer_took_lock = True
            break
        await asyncio.sleep(MONITOR_POLL_S)
    if watch.seen_at is None:
        clock, present = await asyncio.to_thread(read_migration_presence, run.observer_url, version=version)
        if present:
            watch.seen_at = clock
    return watch


LOCK_HELD_TIMEOUT_S_L29: Final = 60.0


@dataclass(slots=True)
class _OlderBuildRun:
    """The facts of L29-older-build-starts-after-migration."""

    error: str | None = None
    started_at: float | None = None
    line_settled_own: bool = False
    migrations_before: tuple[int, ...] = ()
    migrations_after: tuple[int, ...] = ()
    line_after_own: bool = False
    worker: LineProcess | None = None
    took_lock: bool = False
    worker_id: str | None = None
    exit_before_stop: int | None = None
    stop_exit: int | None = None
    install: InstallAnswer = field(default_factory=InstallNotRun)
    tasks: ReleaseLineTasks | None = None
    upgrade: LineProcess | None = None
    upgrade_exit: int | None = None
    sends: list[SendRecord] = field(default_factory=list[SendRecord])
    report: VerifyReport | None = None
    exits: list[WorkerExitObservation] = field(default_factory=list[WorkerExitObservation])


def _line_settled_at(run: RowRun, line: int) -> bool:
    read = read_line(run.observer_url)
    return (
        stored_state(read) == ('SETTLED', line, None)
        and isinstance(read, StoredLine)
        and read.requested_at is None
    )


async def _older_build_start(run: RowRun, sub: _OlderBuildRun, *, older_line: int) -> None:
    """Steps 1-4: a fresh worker of the build under test, its install from a
    fresh producer, and its ``horsies upgrade``, while the same-line build and
    the older workers run; then the wait for the fresh worker's lock."""
    sub.migrations_before = read_migration_versions(run.observer_url)
    sub.started_at = pg_clock_epoch(run.observer_url)
    sub.line_settled_own = _line_settled_at(run, older_line)
    sub.worker = await run.start_worker(f'{run.tag}_x3', OLDER)
    app, sub.tasks = run.producer_app(f'{run.tag}_x3_producer')
    sub.install = await install_answer(app)
    sub.upgrade = await run.start_upgrade(f'{run.tag}_xup', OLDER)
    sub.upgrade_exit = await sub.upgrade.wait_exit(timeout_s=L29_UPGRADE_TIMEOUT_S)
    if sub.upgrade_exit is None:
        _ = await sub.upgrade.stop()
    sub.took_lock = await wait_lock_held(run, sub.worker)
    if sub.took_lock:
        sub.worker_id = worker_id_of(run, sub.worker.label)


async def _older_build_finish(run: RowRun, sub: _OlderBuildRun, *, older_line: int, verifier: LineBuild) -> None:
    """Step 5, after the other workers stopped: sends through the fresh
    producer, run by the fresh worker only; then its stop and the chain and
    line after."""
    worker = sub.worker
    if worker is not None and sub.took_lock and worker.running and sub.tasks is not None:
        for index in range(L29_OLDER_BUILD_SENDS):
            sub.sends.append(await send_work(sub.tasks, label=f'{run.tag}-x3-{index:02d}', hold_ms=0))
        applied = [s.task_id for s in sub.sends if s.outcome is SendOutcome.APPLIED and s.task_id]
        if applied:
            sub.report = await verify_row(run, build=verifier, task_ids=applied, wait_terminal_s=TASK_DONE_TIMEOUT_S)
    if worker is not None:
        if worker.running:
            sub.stop_exit = await worker.stop()
            sub.exits.append(_exit(worker.label, sub.stop_exit, ExitExpectation.CLEAN_STOP))
        else:
            sub.exit_before_stop = worker.returncode
            if worker.returncode is not None:
                sub.exits.append(_exit(worker.label, worker.returncode, ExitExpectation.CLEAN_STOP))
    sub.migrations_after = read_migration_versions(run.observer_url)
    sub.line_after_own = _line_settled_at(run, older_line)


@pytest.mark.fault_row('L29')
@pytest.mark.fault_row('L29-older-build-starts-after-migration')
@pytest.mark.asyncio(loop_scope='session')
async def test_l29_release_that_keeps_the_line(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L29'
    build = LineBuild.SAME_LINE_ONLINE_MIGRATION
    fault = 'Workers of build x of line M under load; build y of line M starts with an Online migration (a nullable column)'
    invariant = (
        'No worker stops; no start refused; no fail-closed stop; every older worker starts a task after the '
        'migration commit; every task completes once'
    )
    sub_fault = 'A fresh worker, producer and horsies upgrade of build x start after build y recorded its Online migration'
    sub_invariant = (
        'Invariant 5: the fresh worker takes its lock and runs every task sent through the fresh producer once; '
        'the install is admitted; horsies upgrade ends ALREADY_SETTLED; build x changes neither the chain nor the line'
    )
    precondition = 'Build of the same line with one Online migration (fault harness build variant)'
    identities = await _gate_builds(
        fault_env, rows=[row, L29_OLDER_BUILD_ROW], fault=fault, invariant=invariant,
        precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    fault_version = identities[OLDER].migrations[-1] + 1
    tag = 'rl_l29'
    setup_error: str | None = None
    shared_error: str | None = None
    parent_error: str | None = None
    run: RowRun | None = None
    producer: ProducerLoop | None = None
    older: list[LineProcess] = []
    older_ids: tuple[str, ...] = ()
    newer: LineProcess | None = None
    watch = _MigrationWatch()
    installed_on: float | None = None
    held_after = 0
    older_exits_before_stop: tuple[int | None, ...] = ()
    newer_exit_before_stop: int | None = None
    stop_codes: list[int] = []
    parent_exits: list[WorkerExitObservation] = []
    line_unchanged = False
    report: VerifyReport | None = None
    sub = _OlderBuildRun()
    cleanup_errors: list[str] = []
    try:
        try:
            run = await open_row(fault_env, tag)
            _app, tasks = await run.producer()
            older, _controls = await _start_older_workers(run, OLDER_WORKER_COUNT)
            older_ids = tuple(worker_id for p in older if (worker_id := worker_id_of(run, p.label)) is not None)
            producer = ProducerLoop(tasks=tasks, tag=tag)
            producer.start()
            await _warm(producer)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and producer is not None:
            try:
                newer = await run.start_worker(f'{tag}_y1', build)
                fault_env.mark_fault_injected('build of the same line with an Online migration started under load')
                watch = await _watch_same_line_start(run, newer=newer, older=older, version=fault_version)
                installed_on = read_migration_installed_on(run.observer_url, version=fault_version)
            except _OPERATIONAL_ERRORS as exc:
                shared_error = _err(exc)
        if setup_error is None and shared_error is None and run is not None and producer is not None:
            assert newer is not None
            try:
                await asyncio.sleep(L29_LOAD_AFTER_MIGRATION_S)
                sample = await asyncio.to_thread(read_liveness_sample, run.observer_url)
                older_sessions = {f'{p.label}_session' for p in older}
                if watch.seen_at is not None and sample.read_from > watch.seen_at:
                    held_after = sum(1 for r in sample.rows if r.holder_application_name in older_sessions)
                await producer.stop()
                older_exits_before_stop = tuple(p.returncode for p in older)
                newer_exit_before_stop = newer.returncode
                line_unchanged = _line_settled_at(run, older_line)
                applied = [s.task_id for s in producer.sends if s.outcome is SendOutcome.APPLIED and s.task_id]
                report = await verify_row(run, build=build, task_ids=applied, wait_terminal_s=TASK_DONE_TIMEOUT_S)
            except _OPERATIONAL_ERRORS as exc:
                parent_error = _err(exc)
            try:
                await _older_build_start(run, sub, older_line=older_line)
            except _OPERATIONAL_ERRORS as exc:
                sub.error = _err(exc)
            try:
                for proc in (*older, newer):
                    if proc.running:
                        code = await proc.stop()
                        stop_codes.append(code)
                        parent_exits.append(_exit(proc.label, code, ExitExpectation.CLEAN_STOP))
                    elif proc.returncode is not None:
                        parent_exits.append(_exit(proc.label, proc.returncode, ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                shared_error = _err(exc)
            if shared_error is None and sub.error is None:
                try:
                    await _older_build_finish(run, sub, older_line=older_line, verifier=build)
                except _OPERATIONAL_ERRORS as exc:
                    sub.error = _err(exc)
    finally:
        if producer is not None:
            await producer.stop()
        if run is not None:
            cleanup_errors = await run.cleanup()
    sends = tuple(() if producer is None else producer.sends)
    labels = {s.task_id: s.label for s in sends if s.outcome is SendOutcome.APPLIED and s.task_id}
    held_before_samples = [held for _from, to, held in watch.samples if installed_on is not None and to < installed_on]
    held_before = held_before_samples[-1] if held_before_samples else 0
    obs = L29Observation(
        setup_error=setup_error,
        post_fault_error=shared_error or parent_error or (None if report is None else report.error),
        older_worker_ids=older_ids,
        older_held_before_migration=held_before,
        older_held_after_migration=held_after,
        migration_installed_on=installed_on,
        migration_seen_at=watch.seen_at,
        newer_took_lock=watch.newer_took_lock,
        older_exits_before_stop=older_exits_before_stop,
        newer_exit_before_stop=newer_exit_before_stop,
        stop_exit_codes=tuple(stop_codes),
        line_unchanged=line_unchanged,
        producer_error=None if producer is None else producer.error,
        sends=sends,
        tasks=() if report is None else task_ends(report, labels),
    )
    decision = decide_l29_verdict(obs)
    parent_record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'line': older_line,
            'migration_version': fault_version,
            'migration_installed_on': installed_on,
            'migration_seen_at': watch.seen_at,
            'sends': sends_summary(sends),
            'older_held_before_after': f'{held_before}/{held_after}',
            'tasks_per_worker_after_migration': {
                worker_id: sum(
                    1 for t in obs.tasks
                    if t.worker_id == worker_id and watch.seen_at is not None
                    and t.first_started_at is not None and t.first_started_at > watch.seen_at
                )
                for worker_id in {t.worker_id for t in obs.tasks if t.worker_id is not None}
            },
            'older_worker_ids': list(older_ids),
            'stop_exit_codes': stop_codes,
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    sub_labels = {s.task_id: s.label for s in sub.sends if s.outcome is SendOutcome.APPLIED and s.task_id}
    x3_output = '' if sub.worker is None else sub.worker.output()
    sub_obs = L29OlderBuildObservation(
        setup_error=setup_error,
        post_fault_error=shared_error or sub.error or (None if sub.report is None else sub.report.error),
        control_held_before_migration=(
            len(older_ids) == OLDER_WORKER_COUNT
            and held_before >= OLDER_WORKER_COUNT
            and installed_on is not None
            and watch.seen_at is not None
        ),
        migration_seen_at=watch.seen_at,
        x3_started_at=sub.started_at,
        line_settled_own_at_start=sub.line_settled_own,
        x3_took_lock=sub.took_lock,
        x3_exit_before_stop=sub.exit_before_stop,
        x3_start_cause=parse_worker_start_cause(x3_output),
        x3_worker_id=sub.worker_id,
        install=sub.install,
        upgrade_exit_code=sub.upgrade_exit,
        upgrade_outcome=None if sub.upgrade is None else upgrade_outcome(sub.upgrade),
        sends=tuple(sub.sends),
        min_sends=L29_OLDER_BUILD_SENDS,
        tasks=() if sub.report is None else task_ends(sub.report, sub_labels),
        chain_unchanged_by_older_build=bool(sub.migrations_before) and sub.migrations_after == sub.migrations_before,
        line_unchanged_by_older_build=sub.line_after_own,
        x3_stop_exit=sub.stop_exit,
    )
    sub_decision = decide_l29_older_build_verdict(sub_obs)
    sub_record = _record(
        fault_env, row=L29_OLDER_BUILD_ROW, fault=sub_fault, invariant=sub_invariant, precondition=precondition,
        decision=sub_decision, started=started, cleanup_errors=cleanup_errors,
        metrics={
            'migration_version': fault_version,
            'migration_seen_at': watch.seen_at,
            'older_build_started_at': sub.started_at,
            'fresh_worker_exit_before_stop': sub.exit_before_stop,
            'fresh_worker_start_cause': sub_obs.x3_start_cause,
            'fresh_worker_runtime_s': None if sub.worker is None else sub.worker.runtime_s(),
            'install': str(sub.install),
            'upgrade': f'{sub_obs.upgrade_exit_code}/{sub_obs.upgrade_outcome}',
            'sends': sends_summary(sub.sends),
            'tasks_by_fresh_worker': sum(
                1 for t in sub_obs.tasks if sub.worker_id is not None and t.worker_id == sub.worker_id
            ),
            'setup_error': setup_error,
            'post_fault_error': sub_obs.post_fault_error,
        },
    )
    parent_inv = invariant_report(report, parent_exits)
    sub_inv = invariant_report(sub.report, sub.exits)
    _finish(fault_env, [(parent_record, parent_inv), (sub_record, sub_inv)], cleanup_errors)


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


async def _control_worker_start_to_lock_s(control: RowRun) -> float:
    """Settle ``control`` with ``horsies upgrade`` of the build under test, then
    the start-to-lock time of one worker of that build on it.

    Raises:
        _SetupError: the control did not settle or its worker took no lock.
        psycopg.Error, OSError: an operational failure.
    """
    settle = await control.start_upgrade(f'{control.tag}_up', OLDER)
    code = await settle.wait_exit(timeout_s=IDENTITY_UPGRADE_TIMEOUT_S)
    if code != 0:
        raise _SetupError(f'control horsies upgrade ended {code}: {settle.output_tail()}')
    worker = await control.start_worker(f'{control.tag}_w1', OLDER)
    seconds = await wait_lock_held_s(control, worker)
    if seconds is None:
        raise _SetupError(f'control worker took no lock: {worker.output_tail()}')
    _ = await worker.stop()
    return seconds


async def _control_start_to_lock_s(fault_env: FaultEnv, tag: str) -> tuple[float, list[str]]:
    """The start-to-lock time of a worker of the build under test on a control
    database of the row, and the cleanup errors of that database.

    Raises:
        _SetupError, psycopg.Error, OSError: as ``_control_worker_start_to_lock_s``.
    """
    control = await open_row(fault_env, tag)
    try:
        seconds = await _control_worker_start_to_lock_s(control)
    finally:
        cleanup = await control.cleanup()
    return seconds, cleanup


@pytest.mark.fault_row('L31')
@pytest.mark.asyncio(loop_scope='session')
async def test_l31_workers_without_a_line(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L31'
    fault = 'Workers of horsies 0.8.2 live; horsies upgrade and a worker of the first build with the release line'
    invariant = (
        'horsies upgrade returns WORKERS_WITHOUT_RELEASE_LINE naming them in its report line; nothing migrated; '
        'the new worker is refused with exit 1 and RELEASE_LINE_NOT_YET_ADVANCED within the start-to-lock time '
        'of a worker of this build plus one connect and one statement; the 0.8.2 fleet keeps working'
    )
    precondition = 'horsies 0.8.2 venv (hash-pinned) in the harness image'
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition,
        builds=[LineBuild.BEFORE_LINE_0_8_2],
    )
    if identities is None:
        return
    allowance_s = refusal_allowance_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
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
    control_s: float | None = None
    upgrade: LineProcess | None = None
    new_worker: LineProcess | None = None
    new_code: int | None = None
    new_took_lock = False
    inv1: list[str] = []
    cleanup_errors: list[str] = []
    control_cleanup: list[str] = []
    legacy: LineProcess | None = None
    try:
        try:
            control_s, control_cleanup = await _control_start_to_lock_s(fault_env, f'{tag}c')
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
        if setup_error is None and run is not None and legacy is not None and control_s is not None:
            try:
                upgrade = await run.start_upgrade(f'{tag}_up', OLDER)
                fault_env.mark_fault_injected('horsies upgrade with 0.8.2 workers live')
                if await upgrade.wait_exit(timeout_s=control_s + allowance_s + REFUSAL_WAIT_MARGIN_S) is None:
                    _ = await upgrade.stop()
                migrations_after = read_migration_versions(run.observer_url)
                line_table_absent_after = stored_state(read_line(run.observer_url))[0] == 'NO_TABLE'
                new_worker, new_code, new_took_lock = await _boot_and_watch(
                    run, f'{tag}_new1', OLDER, timeout_s=control_s + allowance_s + REFUSAL_WAIT_MARGIN_S,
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
        cleanup_errors = [*control_cleanup, *cleanup_errors]
    report = None if upgrade is None else parse_upgrade_report(upgrade.output())
    new_cause = None if new_worker is None else parse_worker_start_cause(new_worker.output())
    obs = L31Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error,
        legacy_worker_ids=legacy_ids,
        schema_before_line=schema_before_line,
        probe_before_ok=probe_before,
        upgrade_exit_code=None if upgrade is None else upgrade.returncode,
        upgrade_outcome=None if report is None else report.outcome,
        upgrade_report_text=None if report is None else report.text,
        migrations_unchanged=migrations_after == migrations_before,
        line_table_absent_after=line_table_absent_after,
        control_start_to_lock_s=control_s,
        refusal_allowance_s=allowance_s,
        new_worker_exit=new_code,
        new_worker_runtime_s=None if new_worker is None else new_worker.runtime_s(),
        new_worker_cause=new_cause,
        new_worker_took_lock=new_took_lock,
        probe_after_ok=probe_after,
    )
    decision = decide_l31_verdict(obs)
    record = _record(
        fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
        decision=decision, started=started, cleanup_errors=cleanup_errors,
        note=(
            'invariants run: INV-1 (direct rows of the 0.8.2 probe tasks) and INV-5 only; INV-2, INV-3, '
            'INV-4 and INV-6 not run: this build does not read a database before the release line'
        ),
        metrics={
            'legacy_worker_ids': list(legacy_ids),
            'migrations_before': list(migrations_before),
            'upgrade': f'{obs.upgrade_exit_code}/{obs.upgrade_outcome}',
            'upgrade_report_text': obs.upgrade_report_text,
            'new_worker_exit': new_code,
            'new_worker_cause': new_cause,
            'new_worker_runtime_s': obs.new_worker_runtime_s,
            'control_start_to_lock_s': control_s,
            'refusal_allowance_s': allowance_s,
            'probes': f'before={probe_before} after={probe_after}',
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
        },
    )
    inv = invariant_report(None, [] if run is None else run.exits)
    inv.violations.extend(inv1)
    _finish(fault_env, [(record, inv)], cleanup_errors)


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
    hold_s = min(fault_env.timing.drain_timeout_s * L32_DRAIN_HOLD_FRACTION, L32_DRAIN_HOLD_MAX_S)
    tag = 'rl_l32a'
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    control_s: float | None = None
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
            (older,), (control_s,) = await _start_older_workers(run, 1)
            long_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[long_id] = f'{tag}-held'
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and tasks is not None and control_s is not None:
            boot_timeout_s = (
                control_s
                + refusal_allowance_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
                + REFUSAL_WAIT_MARGIN_S
            )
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
                holder_gone = await _wait_backends_gone(run, list(command_session_names(upgrade.label)))
                draining_exit = await older.wait_exit(
                    timeout_s=hold_s + fault_env.timing.drain_timeout_s + L32_DRAIN_EXIT_MARGIN_S,
                )
                if draining_exit is not None:
                    run.exits.append(_exit(older.label, draining_exit, ExitExpectation.SUPERSEDED))
                proc1, code1, lock1 = await _boot_and_watch(run, f'{tag}_b1', OLDER, timeout_s=boot_timeout_s)
                boots['b1'] = (code1, lock1)
                run.record_exit(proc1, ExitExpectation.SUPERSEDED)
                line1 = read_line(run.observer_url)
                seen_at = line1.holder_free_seen_at if isinstance(line1, StoredLine) else None
                if seen_at is not None:
                    await _sleep_until_pg(run, seen_at + ADVANCE_ABANDONMENT_GRACE_S - L32_LOWER_MARGIN_S)
                    proc2, code2, lock2 = await _boot_and_watch(run, f'{tag}_b2', OLDER, timeout_s=boot_timeout_s)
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
    inv = invariant_report(report, [] if run is None else run.exits)
    _finish(fault_env, [(record, inv)], cleanup_errors)


@pytest.mark.fault_row('L32-killed-after-migrating')
@pytest.mark.asyncio(loop_scope='session')
async def test_l32_upgrade_killed_after_migrating(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    row = 'L32-killed-after-migrating'
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = 'kill -9 of horsies upgrade after MIGRATING; an older worker starts; the command runs again'
    invariant = 'The older worker is refused with 82; the rerun runs the chain and returns SETTLED'
    precondition = (
        'Build of the next line with an Exclusive migration; install lock held from the request to stop at MIGRATING'
    )
    identities = await _gate_builds(
        fault_env, rows=[row], fault=fault, invariant=invariant, precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    newer_line = identities[build].line
    fault_version = identities[OLDER].migrations[-1] + 1
    tag = 'rl_l32b'
    hold = InstallHold(command_label=f'{tag}_up1')
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    control_s: float | None = None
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
            (older,), (control_s,) = await _start_older_workers(run, 1)
            for index in range(3):
                record = await send_work(tasks, label=f'{tag}-warm-{index}', hold_ms=0)
                if record.task_id is None or record.outcome is not SendOutcome.APPLIED:
                    raise _SetupError(f'warm send refused: {record}')
                task_labels[record.task_id] = record.label
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and control_s is not None:
            try:
                first = await run.start_upgrade(f'{tag}_up1', build)
                watch = await _watch_advance(
                    run, upgrade=first, older_line=older_line, older_labels=(),
                    timeout_s=_advance_timeout_s(fault_env), hold=hold,
                    hold_after_migrating_s=INSTALL_LOCK_WAIT_S, stop_when_migrating=True,
                )
                migrating_before_kill = watch.timeline.migrating_observed_at is not None and first.running
                _ = first.signal(signal.SIGKILL)
                fault_env.mark_fault_injected('kill -9 of horsies upgrade after MIGRATING')
                _ = await first.wait_exit(timeout_s=BACKENDS_GONE_TIMEOUT_S)
                killed_gone = await _wait_backends_gone(run, list(command_session_names(first.label)))
                code = await older.wait_exit(timeout_s=_advance_timeout_s(fault_env))
                if code is not None:
                    run.exits.append(_exit(older.label, code, ExitExpectation.SUPERSEDED))
                migrating_after_kill = stored_state(read_line(run.observer_url))[0] == 'MIGRATING'
                boot, older_boot_code, older_boot_lock = await _boot_and_watch(
                    run, f'{tag}_b1', OLDER,
                    timeout_s=(
                        control_s
                        + refusal_allowance_s(fault_env.timing, caller_work_bound_s=CALLER_WORK_BOUND_S)
                        + REFUSAL_WAIT_MARGIN_S
                    ),
                    hold_poll=_HoldPoll(hold=hold, timeline=watch.timeline, older_line=older_line),
                )
                run.record_exit(boot, ExitExpectation.SUPERSEDED)
                hold.release(run)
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
            hold.release(run)
            cleanup_errors = await run.cleanup()
    obs = L32MigratingObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        install_hold_violation=hold.violation,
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
        note=(
            'a partly applied chain: not exercised (the kill lands before any advance migration commits, '
            'so the rerun runs the whole chain)'
        ),
        metrics={
            'older_boot_exit': older_boot_code,
            'rerun': f'{obs.rerun_exit}/{obs.rerun_outcome}',
            'settled_line_after': settled_after,
            'migration_version': fault_version,
            **hold.metrics(),
            'setup_error': setup_error,
            'post_fault_error': obs.post_fault_error,
        },
    )
    inv = invariant_report(report, [] if run is None else run.exits)
    _finish(fault_env, [(record, inv)], cleanup_errors)


# ---------------------------------------------------------------------------
# L33: an older worker loses its session during the drain
# ---------------------------------------------------------------------------


L33_ROWS: Final = ('L33-owner-gone-wait', 'L33-exit-79')


def _drain_loss_expectation(expected: DrainLossExit) -> ExitExpectation:
    """The exit expectation (invariant 5) of a worker that lost its lock in its drain. Pure."""
    match expected:
        case DrainLossExit.LIVENESS_LOST:
            return ExitExpectation.FAIL_CLOSED
        case DrainLossExit.DRAIN_ENDS_FIRST:
            return ExitExpectation.SUPERSEDED
        case _ as unreachable:
            assert_never(unreachable)


async def _wait_draining(run: RowRun, *, session_name: str, timeout_s: float) -> bool | None:
    """The drain flag of the liveness row whose lock ``session_name`` holds:
    ``True`` as soon as a read finds it set within ``timeout_s``, else the
    last value read (``None``: no row held by that session was read)."""
    last: bool | None = None
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = await asyncio.to_thread(read_liveness, run.observer_url)
        held = [r for r in rows if r.holder_application_name == session_name]
        last = held[0].draining if held else None
        if last is True:
            return True
        await asyncio.sleep(MONITOR_POLL_S)
    return last


@pytest.mark.fault_row('L33-owner-gone-wait')
@pytest.mark.fault_row('L33-exit-79')
@pytest.mark.asyncio(loop_scope='session')
async def test_l33_older_worker_loses_its_session_in_the_drain(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    # A pending migration makes step 5 take the install lock, so MIGRATING is read while it is held.
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    timing = fault_env.timing
    fault = 'pg_terminate_backend of an older worker lock session during its drain for an advance'
    invariants = {
        'L33-owner-gone-wait': (
            'The worker cannot take its lock again; MIGRATING no earlier than its owner-gone span after the kill '
            'and no later than the span plus the observation slack; the held task ends WORKER_CRASHED once'
        ),
        'L33-exit-79': 'The worker exits 79 within its regain bound after the kill',
    }
    precondition = (
        'Build of the next line; a held task longer than the regain bound; the liveness row draining at the kill; '
        'install lock held from the request to MIGRATING'
    )
    identities = await _gate_builds(
        fault_env, rows=list(L33_ROWS), fault=fault, invariant=invariants['L33-owner-gone-wait'],
        precondition=precondition, builds=[build],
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
    hold = InstallHold(command_label=f'{tag}_up')
    timeline = LineTimeline()
    setup_error: str | None = None
    post_fault_error: str | None = None
    run: RowRun | None = None
    killed_in_drain = False
    draining_at_kill: bool | None = None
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
    older_exits: list[WorkerExitObservation] = []
    newer_exits: list[WorkerExitObservation] = []
    try:
        try:
            run = await open_row(fault_env, tag)
            app, tasks = await run.producer()
            (older,), _controls = await _start_older_workers(run, 1)
            session_name = f'{older.label}_session'
            recorded = [r for r in read_liveness(run.observer_url) if r.holder_application_name == session_name]
            recorded_rb_ms = recorded[0].regain_bound_ms if recorded else None
            held_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[held_id] = f'{tag}-held'
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and held_id is not None and older is not None and app is not None:
            try:
                upgrade = await run.start_upgrade(hold.command_label, build)
                deadline = time.monotonic() + _advance_timeout_s(fault_env)
                while time.monotonic() < deadline and timeline.requested_observed_at is None and upgrade.running:
                    _ = await poll_line(run, timeline, older_line=older_line, hold=hold)
                    await asyncio.sleep(MONITOR_POLL_S)
                # The worker reads the request at its next liveness probe and marks its row draining.
                draining_at_kill = await _wait_draining(
                    run, session_name=session_name, timeout_s=PROBE_INTERVAL_S + L33_DRAINING_WAIT_ALLOWANCE_S,
                )
                state = stored_state(read_line(run.observer_url))[0]
                detail = await read_task_detail(app, UUID(held_id))
                pids = sorted(advisory_lock_holder_pids(run.observer_url, application_name=session_name))
                if (
                    state == 'ADVANCE_REQUESTED'
                    and draining_at_kill is True
                    and pids
                    and detail is not None
                    and detail.task_row.status == 'RUNNING'
                ):
                    signalled, kill_at = terminate_backend(run.observer_url, pid=pids[0])
                    killed_in_drain = signalled
                fault_env.mark_fault_injected('pg_terminate_backend of the lock session in the drain')
                while time.monotonic() < deadline and upgrade.running:
                    _ = await poll_line(run, timeline, older_line=older_line, hold=hold)
                    if kill_at is not None and await asyncio.to_thread(lock_held_by, run, older.label):
                        regained = True
                    if timeline.migrating_observed_at is not None:
                        migrating_at = timeline.migrating_at
                        await asyncio.sleep(HOLD_AFTER_MIGRATING_S)
                        hold.release(run)
                        break
                    await asyncio.sleep(MONITOR_POLL_S)
                hold.release(run)
                if await upgrade.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{upgrade.label} did not end: {upgrade.output_tail()}')
                upgrade_settled = upgrade.returncode == 0 and upgrade_outcome(upgrade) == 'SETTLED'
                older_code = await older.wait_exit(timeout_s=hold_s + EXIT_MARGIN_S)
                older_exited_at = older.exited_epoch
                if older_code is not None:
                    older_exits.append(_exit(older.label, older_code, _drain_loss_expectation(expected_exit)))
                if upgrade_settled:
                    newer = await run.start_worker(f'{tag}_n1', build)
                    if not await wait_lock_held(run, newer):
                        raise RuntimeError(f'{newer.label} did not take its lock: {newer.output_tail()}')
                    recovery_wait_s = timing.owner_gone_span_s + 2 * timing.check_interval_s + VERIFY_EXTRA_S
                    report = await verify_row(
                        run, build=build, task_ids=list(task_labels), wait_terminal_s=recovery_wait_s,
                    )
                    newer_exits.append(_exit(newer.label, await newer.stop(), ExitExpectation.CLEAN_STOP))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = _err(exc)
    finally:
        if run is not None:
            hold.release(run)
            cleanup_errors = await run.cleanup()
    ends = () if report is None else task_ends(report, task_labels)
    obs = L33Observation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        install_hold_violation=hold.violation,
        killed_during_drain=killed_in_drain,
        draining_at_kill=draining_at_kill,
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
    metrics: dict[str, Any] = {
        'expected_exit': expected_exit.value,
        'drain_timeout_s': timing.drain_timeout_s,
        'regain_bound_s': timing.liveness_regain_bound_s,
        'recorded_regain_bound_ms': recorded_rb_ms,
        'held_task_s': hold_s,
        'draining_at_kill': draining_at_kill,
        'kill_at': kill_at,
        'older_exit_code': older_code,
        'older_exit_after_kill_s': (
            None if older_exited_at is None or kill_at is None else round(older_exited_at - kill_at, 3)
        ),
        'migrating_after_kill_s': (
            None if migrating_at is None or kill_at is None else round(migrating_at - kill_at, 3)
        ),
        'held_task': None if not ends else {'status': ends[0].status, 'error_code': ends[0].error_code},
        **hold.metrics(),
        'setup_error': setup_error,
        'post_fault_error': obs.post_fault_error,
    }
    owner_gone = _record(
        fault_env, row='L33-owner-gone-wait', fault=fault, invariant=invariants['L33-owner-gone-wait'],
        precondition=precondition, decision=decide_l33_owner_gone_wait_verdict(obs), started=started,
        cleanup_errors=cleanup_errors, metrics=metrics,
    )
    exit_79_decision = decide_l33_exit_79_verdict(obs)
    exit_79 = _record(
        fault_env, row='L33-exit-79', fault=fault, invariant=invariants['L33-exit-79'],
        precondition=precondition, decision=exit_79_decision, started=started,
        cleanup_errors=cleanup_errors, metrics={**metrics, 'verdict_reason': exit_79_decision.reason},
    )
    _finish(
        fault_env,
        [(owner_gone, invariant_report(report, newer_exits)), (exit_79, invariant_report(None, older_exits))],
        cleanup_errors,
    )


# ---------------------------------------------------------------------------
# L35: send_in of older-line producers across the advance
# ---------------------------------------------------------------------------


L35_ROWS: Final[dict[L35Kind, str]] = {
    L35Kind.DRAIN_READ_COMMITTED: 'L35-drain-read-committed',
    L35Kind.DRAIN_OPEN_ACROSS_MIGRATING: 'L35-drain-open-across-migrating',
    L35Kind.MIGRATING_READ_COMMITTED: 'L35-migrating-read-committed',
    L35Kind.MIGRATING_REPEATABLE_READ: 'L35-migrating-repeatable-read',
}


type _SendCommandId = CommandId[TaskSendApplied[str, str], TaskSendRefused]


@dataclass(slots=True)
class _SendInRun:
    kind: L35Kind
    error: str | None = None
    ran: bool = False
    started_at: float | None = None
    ended_at: float | None = None
    snapshot_at: float | None = None
    answer: SendInAnswer | None = None
    answer_code: str | None = None
    fence_answered: bool = False
    committed: bool = False
    commit_started_at: float | None = None
    hold_end: OpenHoldEnd = OpenHoldEnd.NOT_HELD
    task_id: str | None = None
    label: str = ''


async def _send_in_call(
    tasks: ReleaseLineTasks,
    conn: psycopg.AsyncConnection[Any],
    sub: _SendInRun,
    *,
    order_key: str,
) -> _SendCommandId | None:
    """Insert an order row and ``send_in`` one task in the open transaction of
    ``conn``; the command id of a queued send. Does not commit."""
    await conn.execute('INSERT INTO fault_send_in_orders (order_key) VALUES (%s)', (order_key,))
    sub.label = order_key
    sub.started_at = time.time()
    result = await tasks.work.send_in_async(
        AppTransaction(conn, database=SEND_IN_APP_DATABASE), label=order_key, hold_ms=0,
    )
    sub.ended_at = time.time()
    sub.ran = True
    match result:
        case Ok(ok_value=Queued(command_id=queued_id)):
            sub.answer = SendInAnswer.QUEUED
            return queued_id
        case (
            Err(err_value=TaskSendInReleaseLineNewer(seen=seen) as err)
            | Err(err_value=TaskSendInReleaseLineSuperseded(seen=seen) as err)
        ):
            sub.answer = SendInAnswer.LINE_ADVANCED
            sub.fence_answered = isinstance(seen, FenceAnswered)
            sub.answer_code = err.code.value
        case Err(err_value=err):
            sub.answer = SendInAnswer.OTHER
            sub.answer_code = type(err).__name__
        case _:
            sub.answer = SendInAnswer.OTHER
    return None


async def _commit_send_in(
    app: Horsies,
    conn: psycopg.AsyncConnection[Any],
    sub: _SendInRun,
    command_id: _SendCommandId | None,
) -> None:
    """Commit the transaction of ``conn``; then read the command's answer."""
    sub.commit_started_at = time.time()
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


async def _send_in(
    app: Horsies,
    tasks: ReleaseLineTasks,
    conn: psycopg.AsyncConnection[Any],
    sub: _SendInRun,
    *,
    order_key: str,
) -> None:
    """``send_in`` one task in the open transaction of ``conn``, then commit."""
    command_id = await _send_in_call(tasks, conn, sub, order_key=order_key)
    await _commit_send_in(app, conn, sub, command_id)


async def _hold_until_migrating_waits(
    run: RowRun,
    *,
    hold: InstallHold,
    upgrade: LineProcess,
    deadline: float,
) -> OpenHoldEnd:
    """Poll until a session of the command waits for a lock on
    ``horsies_release_line`` (the ``MIGRATING`` write), the command ends, or
    ``deadline`` (``open_hold_step``), while a queued drain transaction of the
    row stays open.

    Each poll reads ``pg_locks`` and ``pg_stat_activity`` only, never
    ``horsies_release_line``: the open transaction holds the fence lock
    (ACCESS SHARE) that the ``MIGRATING`` write (ACCESS EXCLUSIVE) waits for,
    and a read of the table queues behind that waiting request. Such a read
    would wait for the row's own commit until the command's lock wait (the
    caller work bound) ends, and ``MIGRATING`` would not be written.

    Raises:
        psycopg.Error: a read failed.
    """
    commands = command_session_names(upgrade.label)
    while True:
        waiters = await asyncio.to_thread(
            table_lock_waiters, run.observer_url, table=RELEASE_LINE_TABLE, application_names=commands,
        )
        hold.check_before_migrating(await asyncio.to_thread(hold.read_tries, run))
        step = open_hold_step(
            waiters=waiters, command_running=upgrade.running, now=time.monotonic(), deadline=deadline,
        )
        match step:
            case KeepHolding():
                await asyncio.sleep(MONITOR_POLL_S)
            case OpenHoldEnd() as end:
                return end


async def _send_in_open_across(
    run: RowRun,
    app: Horsies,
    tasks: ReleaseLineTasks,
    sub: _SendInRun,
    *,
    hold: InstallHold,
    upgrade: LineProcess,
    deadline: float,
) -> None:
    """``send_in`` in the drain; when it is queued, keep the transaction open
    until the hold ends (``_hold_until_migrating_waits``); then commit. A send
    that is not queued holds no fence lock and commits at once."""
    async with await psycopg.AsyncConnection.connect(run.url(f'{run.tag}_rc_open')) as conn:
        command_id = await _send_in_call(tasks, conn, sub, order_key=f'{run.tag}-rc-open')
        match sub.answer:
            case SendInAnswer.QUEUED:
                sub.hold_end = await _hold_until_migrating_waits(run, hold=hold, upgrade=upgrade, deadline=deadline)
            case SendInAnswer.LINE_ADVANCED | SendInAnswer.OTHER | None:
                sub.hold_end = OpenHoldEnd.NOT_HELD
        await _commit_send_in(app, conn, sub, command_id)


def _command_end(upgrade: LineProcess | None) -> CommandEnd:
    """How ``horsies upgrade`` ended when the row decides."""
    match upgrade:
        case None:
            return CommandNotStarted()
        case LineProcess() as process:
            match process.returncode:
                case None:
                    return CommandRunning()
                case int() as code:
                    return CommandExited(returncode=code, outcome=upgrade_outcome(process))


@pytest.mark.fault_row('L35-drain-read-committed')
@pytest.mark.fault_row('L35-drain-open-across-migrating')
@pytest.mark.fault_row('L35-migrating-read-committed')
@pytest.mark.fault_row('L35-migrating-repeatable-read')
@pytest.mark.asyncio(loop_scope='session')
async def test_l35_send_in_across_the_advance(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    build = LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
    fault = 'send_in of an older-line producer during horsies upgrade (drain, then MIGRATING)'
    invariant = (
        'During the drain send_in applies; a drain transaction open at the MIGRATING write makes it wait for '
        'the commit; after MIGRATING send_in is refused as advanced by the write fence, writes nothing, also '
        'in repeatable read with a snapshot before MIGRATING, and the caller transaction commits'
    )
    precondition = (
        'Build of the next line with an Exclusive migration; install lock held from the request to MIGRATING'
    )
    identities = await _gate_builds(
        fault_env, rows=list(L35_ROWS.values()), fault=fault, invariant=invariant,
        precondition=precondition, builds=[build],
    )
    if identities is None:
        return
    older_line = identities[OLDER].line
    hold_s = min(fault_env.timing.drain_timeout_s * L32_DRAIN_HOLD_FRACTION, L32_DRAIN_HOLD_MAX_S)
    tag = 'rl_l35'
    hold = InstallHold(command_label=f'{tag}_up')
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
            (older,), _controls = await _start_older_workers(run, 1)
            long_id = await _start_long_task(app, tasks, label=f'{tag}-held', hold_ms=int(hold_s * 1_000))
            task_labels[long_id] = f'{tag}-held'
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _err(exc)
        if setup_error is None and run is not None and older is not None and app is not None and tasks is not None:
            try:
                upgrade = await run.start_upgrade(hold.command_label, build)
                fault_env.mark_fault_injected('horsies upgrade with older-line send_in producers')
                deadline = time.monotonic() + _advance_timeout_s(fault_env)
                while time.monotonic() < deadline and timeline.requested_observed_at is None and upgrade.running:
                    _ = await poll_line(run, timeline, older_line=older_line, hold=hold)
                    await asyncio.sleep(MONITOR_POLL_S)
                rc_drain = subs[L35Kind.DRAIN_READ_COMMITTED]
                try:
                    async with await psycopg.AsyncConnection.connect(run.url(f'{tag}_rc_drain')) as conn:
                        await _send_in(app, tasks, conn, rc_drain, order_key=f'{tag}-rc-drain')
                except _OPERATIONAL_ERRORS as exc:
                    rc_drain.error = _err(exc)
                rr = subs[L35Kind.MIGRATING_REPEATABLE_READ]
                try:
                    rr_conn = await psycopg.AsyncConnection.connect(run.url(f'{tag}_rr'))
                    await rr_conn.set_isolation_level(psycopg.IsolationLevel.REPEATABLE_READ)
                    snapshot_row = await (
                        await rr_conn.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())')
                    ).fetchone()
                    rr.snapshot_at = None if snapshot_row is None else float(snapshot_row[0])
                except _OPERATIONAL_ERRORS as exc:
                    rr.error = _err(exc)
                open_across = subs[L35Kind.DRAIN_OPEN_ACROSS_MIGRATING]
                try:
                    await _send_in_open_across(
                        run, app, tasks, open_across, hold=hold, upgrade=upgrade, deadline=deadline,
                    )
                except _OPERATIONAL_ERRORS as exc:
                    open_across.error = _err(exc)
                while time.monotonic() < deadline and timeline.migrating_observed_at is None and upgrade.running:
                    _ = await poll_line(run, timeline, older_line=older_line, hold=hold)
                    await asyncio.sleep(MONITOR_POLL_S)
                if timeline.migrating_observed_at is not None:
                    rc_migrating = subs[L35Kind.MIGRATING_READ_COMMITTED]
                    try:
                        async with await psycopg.AsyncConnection.connect(run.url(f'{tag}_rc_mig')) as conn:
                            await _send_in(app, tasks, conn, rc_migrating, order_key=f'{tag}-rc-migrating')
                    except _OPERATIONAL_ERRORS as exc:
                        rc_migrating.error = _err(exc)
                    if rr_conn is not None and rr.error is None:
                        try:
                            await _send_in(app, tasks, rr_conn, rr, order_key=f'{tag}-rr-migrating')
                        except _OPERATIONAL_ERRORS as exc:
                            rr.error = _err(exc)
                hold.release(run)
                if await upgrade.wait_exit(timeout_s=_advance_timeout_s(fault_env)) is None:
                    raise RuntimeError(f'{upgrade.label} did not end: {upgrade.output_tail()}')
                upgrade_settled = upgrade.returncode == 0 and upgrade_outcome(upgrade) == 'SETTLED'
                code = await older.wait_exit(timeout_s=hold_s + EXIT_MARGIN_S)
                if code is not None:
                    run.exits.append(_exit(older.label, code, ExitExpectation.SUPERSEDED))
                for drained in (rc_drain, open_across):
                    if drained.task_id is not None:
                        task_labels[drained.task_id] = drained.label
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
            hold.release(run)
            cleanup_errors = await run.cleanup()
    ends = {} if report is None else {e.task_id: e for e in task_ends(report, task_labels)}
    shared = L35SharedObservation(
        setup_error=setup_error,
        post_fault_error=post_fault_error or (None if report is None else report.error),
        install_hold_violation=hold.violation,
        requested_at=timeline.requested_at,
        migrating_at=timeline.migrating_at,
        migrating_observed_at=timeline.migrating_observed_at,
        upgrade_settled=upgrade_settled,
        command_end=_command_end(upgrade),
        unexpected_listed_task_ids=(
            () if report is None else tuple(t for t in report.listed_task_ids if t not in task_labels)
        ),
    )
    pairs: list[tuple[RowRecord, InvariantReport]] = []
    inv = invariant_report(report, [] if run is None else run.exits)
    for kind, row in L35_ROWS.items():
        sub = subs[kind]
        end = None if sub.task_id is None else ends.get(sub.task_id)
        decision = decide_l35_subcase(
            shared,
            L35SubcaseObservation(
                kind=kind,
                error=sub.error,
                ran=sub.ran,
                send_started_at=sub.started_at,
                send_ended_at=sub.ended_at,
                snapshot_at=sub.snapshot_at,
                answer=sub.answer,
                answer_code=sub.answer_code,
                fence_answered=sub.fence_answered,
                committed_after=sub.committed,
                commit_started_at=sub.commit_started_at,
                hold_end=sub.hold_end,
                task_completed_once=end is not None and completed_once(end),
            ),
        )
        record = _record(
            fault_env, row=row, fault=fault, invariant=invariant, precondition=precondition,
            decision=decision, started=started, cleanup_errors=cleanup_errors,
            note='no row of the old format after the settle: not exercised (the advance migration converts no rows)',
            metrics={
                'kind': kind.value,
                'answer': None if sub.answer is None else sub.answer.value,
                'answer_code': sub.answer_code,
                'fence_answered': sub.fence_answered,
                'committed': sub.committed,
                'commit_started_at': sub.commit_started_at,
                'hold_end': sub.hold_end.value,
                'snapshot_at': sub.snapshot_at,
                'send_started_at': sub.started_at,
                'requested_at': timeline.requested_at,
                'migrating_at': timeline.migrating_at,
                'migrating_observed_at': timeline.migrating_observed_at,
                'command_end': describe_command_end(shared.command_end),
                **hold.metrics(),
                'subcase_error': sub.error,
                'setup_error': setup_error,
                'post_fault_error': shared.post_fault_error,
            },
        )
        pairs.append((record, inv))
    _finish(fault_env, pairs, cleanup_errors)
