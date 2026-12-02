"""Verdicts of the release-line rows (L14, L29-L35). Pure.

Each row records one observation of public data (database rows and
timestamps on the PostgreSQL clock, process exit codes, the documented
``horsies upgrade`` report line and ``Worker start failed (<CAUSE>)`` line,
public monitoring reads) and decides one verdict: ``SETUP_FAILED`` before
injection, ``INCONCLUSIVE`` when the fault did not hit its window or a sample
that proves a claim is missing, ``RED`` for a failed claim, else ``GREEN``.
A fact that does not depend on a window (an exit code, the command outcome,
the settled line, a send that raised) is decided before the window gates, so
a product failure that removes a stage is ``RED``, not ``INCONCLUSIVE``.

Clocks: the runner's ``time.time()`` and PostgreSQL's ``clock_timestamp()``
read one kernel clock (one Docker host); ``CLOCK_TOLERANCE_S`` covers the read
granularity between them.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final, assert_never

from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import VerdictDecision

CLOCK_TOLERANCE_S: Final = 0.05
SUPERSEDED_EXIT_CODE: Final = 82
NOT_YET_ADVANCED_EXIT_CODE: Final = 1
LIVENESS_LOCK_LOST_EXIT_CODE: Final = 79
WORKER_STOPPED_EXIT_CODE: Final = 0
UPGRADE_SETTLED_EXIT_CODE: Final = 0
UPGRADE_REFUSED_EXIT_CODE: Final = 1
OUTCOME_SETTLED: Final = 'SETTLED'
OUTCOME_ALREADY_SETTLED: Final = 'ALREADY_SETTLED'
OUTCOME_WORKERS_WITHOUT_RELEASE_LINE: Final = 'WORKERS_WITHOUT_RELEASE_LINE'
CAUSE_NOT_YET_ADVANCED: Final = 'RELEASE_LINE_NOT_YET_ADVANCED'
STATUS_COMPLETED: Final = 'COMPLETED'
STATUS_FAILED: Final = 'FAILED'
WORKER_CRASHED: Final = 'WORKER_CRASHED'


# ---- Sends and tasks ----


class SendOutcome(str, Enum):
    """How one plain send ended."""

    APPLIED = 'APPLIED'
    REFUSED_ADVANCED = 'REFUSED_ADVANCED'
    REFUSED_OTHER = 'REFUSED_OTHER'


@dataclass(frozen=True, slots=True)
class SendRecord:
    """One plain send of an older-line producer; times on the runner clock."""

    label: str
    task_id: str | None
    outcome: SendOutcome
    code: str | None
    started_at: float
    ended_at: float


class SendWindow(str, Enum):
    """Where a send falls against the stored stages of the advance."""

    BEFORE_REQUEST = 'BEFORE_REQUEST'
    DRAIN = 'DRAIN'
    AFTER_MIGRATING = 'AFTER_MIGRATING'
    STRADDLING = 'STRADDLING'


def classify_send_window(
    send: SendRecord,
    *,
    requested_at: float,
    drain_end_at: float,
    post_drain_observed_at: float,
) -> SendWindow:
    """The window of ``send``: before the request, inside the drain (started
    after the request was written, ended before ``drain_end_at``: the write
    of ``MIGRATING`` when it was read, else the last read that still found
    the request), after the first read of ``MIGRATING`` or of the new settled
    line (``post_drain_observed_at``), or across a boundary. Pure."""
    if send.ended_at <= requested_at - CLOCK_TOLERANCE_S:
        return SendWindow.BEFORE_REQUEST
    if (
        send.started_at >= requested_at + CLOCK_TOLERANCE_S
        and send.ended_at <= drain_end_at - CLOCK_TOLERANCE_S
    ):
        return SendWindow.DRAIN
    if send.started_at >= post_drain_observed_at + CLOCK_TOLERANCE_S:
        return SendWindow.AFTER_MIGRATING
    return SendWindow.STRADDLING


@dataclass(frozen=True, slots=True)
class TaskEnd:
    """One task as the verifier read it, with the value it must return.
    ``claimed_at`` is the claim of its last attempt and ``worker_id`` the
    claiming worker (public monitoring data, PostgreSQL clock)."""

    task_id: str
    found: bool
    status: str | None
    error_code: str | None
    attempts: int
    first_started_at: float | None
    result_value: str | None
    expected_value: str
    claimed_at: float | None
    worker_id: str | None


def completed_once(task: TaskEnd) -> bool:
    """``COMPLETED`` with one attempt and the expected value. Pure."""
    return (
        task.found
        and task.status == STATUS_COMPLETED
        and task.attempts == 1
        and task.result_value == task.expected_value
    )


def completed_once_by(task: TaskEnd, worker_id: str) -> bool:
    """``completed_once`` and claimed by ``worker_id``. Pure."""
    return completed_once(task) and task.worker_id == worker_id


def crashed_once(task: TaskEnd) -> bool:
    """``FAILED`` with ``WORKER_CRASHED`` and one attempt. Pure."""
    return (
        task.found
        and task.status == STATUS_FAILED
        and task.error_code == WORKER_CRASHED
        and task.attempts == 1
    )


def _decision(verdict: Verdict, proof: str | None, reason: str) -> VerdictDecision:
    return VerdictDecision(verdict=verdict, fault_proof=proof, reason=reason)


def _optional(value: float | None) -> str:
    return 'not read' if value is None else f'{value:.3f}'


# ---- L34: a worker of the newer line before the settle ----


@dataclass(frozen=True, slots=True)
class L34Observation:
    """``refusal_allowance_s``: one connect, one statement and the end of a
    refused process, added to ``control_start_to_lock_s`` (the start-to-lock
    time of a worker of this build in the same row) to bound the refusal."""

    setup_error: str | None
    post_fault_error: str | None
    older_line: int
    newer_line: int
    older_lock_held_at_start: bool
    line_settled_at_older_before: bool
    control_start_to_lock_s: float | None
    refusal_allowance_s: float
    newer_exit_code: int | None
    newer_runtime_s: float | None
    newer_cause: str | None
    newer_took_lock: bool
    line_unchanged_after: bool
    older_running_after: bool
    tasks_after_sent: int
    tasks: tuple[TaskEnd, ...]


def decide_l34_verdict(obs: L34Observation) -> VerdictDecision:
    """L34. INCONCLUSIVE when the older worker did not hold its lock on a line
    settled at its own line before the newer start, no start-to-lock control
    was measured, or no task was sent after the refusal; RED when the newer
    worker was not refused with exit 1 and the cause
    ``RELEASE_LINE_NOT_YET_ADVANCED`` within the control plus one connect and
    one statement, took a lock, changed the stored line, or the older worker
    stopped or left a task unfinished. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.older_lock_held_at_start or not obs.line_settled_at_older_before:
        return _decision(Verdict.INCONCLUSIVE, None, 'precondition: older worker live on a settled older line')
    if obs.control_start_to_lock_s is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'no start-to-lock control of a worker of this build')
    if obs.tasks_after_sent < 1:
        return _decision(Verdict.INCONCLUSIVE, None, 'no task sent after the refusal')
    bound_s = obs.control_start_to_lock_s + obs.refusal_allowance_s
    proof = (
        f'line={obs.older_line} settled, older lock held; newer line {obs.newer_line} worker '
        f'exit={obs.newer_exit_code} cause={obs.newer_cause} in {obs.newer_runtime_s}s '
        f'(bound {bound_s:.3f}s = control {obs.control_start_to_lock_s:.3f}s + {obs.refusal_allowance_s:g}s)'
    )
    if obs.newer_exit_code is None or obs.newer_runtime_s is None:
        return _decision(Verdict.RED, proof, 'newer worker did not exit within the refusal bound')
    if obs.newer_exit_code != NOT_YET_ADVANCED_EXIT_CODE:
        return _decision(Verdict.RED, proof, f'newer worker exit {obs.newer_exit_code}, expected 1')
    if obs.newer_cause != CAUSE_NOT_YET_ADVANCED:
        return _decision(Verdict.RED, proof, f'refusal cause {obs.newer_cause}, expected {CAUSE_NOT_YET_ADVANCED}')
    if obs.newer_runtime_s > bound_s:
        return _decision(Verdict.RED, proof, 'refusal later than the control plus one connect and one statement')
    if obs.newer_took_lock:
        return _decision(Verdict.RED, proof, 'newer worker took a liveness lock')
    if not obs.line_unchanged_after:
        return _decision(Verdict.RED, proof, 'stored line changed (a request was written)')
    if not obs.older_running_after or not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'older worker stopped or left a task unfinished')
    return _decision(Verdict.GREEN, proof, 'refused at once; older line undisturbed')


# ---- L14 and L30: the handshake of an advance ----


@dataclass(frozen=True, slots=True)
class HandshakeObservation:
    """One advance under load. Times on the PostgreSQL clock unless named:
    ``migrating_at`` is the stored ``migrating_at`` when a read found
    ``MIGRATING``: the start of the statement that wrote it
    (``statement_timestamp()`` in ``horsies_begin_line_migration``), after the
    command's last drain read found every older lock free, and a lower bound
    of the write; ``drain_end_at`` a lower bound of the write
    (``migrating_at``, else the last read that still found the request);
    ``post_drain_observed_at`` an upper bound of its commit (the first read of
    ``MIGRATING`` or of the new settled line). ``last_older_lock_held_at`` is the clock before the
    last read that saw an older lock held; ``first_all_free_at`` the clock
    after the first read, after the request, that saw every older lock free
    (a deleted row is free; an older worker cannot take its lock again after
    the request); ``first_no_older_backend_at`` the clock after the first read,
    after the request, that saw no backend of an older worker."""

    setup_error: str | None
    post_fault_error: str | None
    install_hold_violation: str | None
    producer_error: str | None
    expects_migration: bool
    older_worker_ids: tuple[str, ...]
    older_held_at_request: int
    requested_at: float | None
    migrating_at: float | None
    drain_end_at: float | None
    post_drain_observed_at: float | None
    last_older_lock_held_at: float | None
    first_all_free_at: float | None
    first_no_older_backend_at: float | None
    older_exit_codes: tuple[int | None, ...]
    older_rows_left: int
    upgrade_exit_code: int | None
    upgrade_outcome: str | None
    expected_new_line: int
    settled_line_after: int | None
    migrations_before: tuple[int, ...]
    migrations_after: tuple[int, ...]
    fault_migration_version: int
    fault_constraint_present: bool
    sends: tuple[SendRecord, ...]
    tasks: tuple[TaskEnd, ...]
    listed_task_ids: tuple[str, ...]
    newer_worker_started_at: float | None
    probe_interval_s: float
    stop_claim_allowance_s: float
    min_after_migrating_sends: int


def _migrations_as_expected(obs: HandshakeObservation) -> bool:
    if not obs.expects_migration:
        return obs.migrations_after == obs.migrations_before
    return (
        obs.migrations_after == (*obs.migrations_before, obs.fault_migration_version)
        and obs.fault_constraint_present
    )


def _handshake_proof(obs: HandshakeObservation) -> str:
    return (
        f'requested_at={_optional(obs.requested_at)}, migrating_at={_optional(obs.migrating_at)}, '
        f'drain_end_at={_optional(obs.drain_end_at)}, post_drain_read={_optional(obs.post_drain_observed_at)}, '
        f'last_older_lock_held={_optional(obs.last_older_lock_held_at)}, '
        f'first_all_free={_optional(obs.first_all_free_at)}, '
        f'first_no_older_backend={_optional(obs.first_no_older_backend_at)}; '
        f'sends={len(obs.sends)} producer_error={obs.producer_error}; tasks={len(obs.tasks)}; '
        f'older_exits={list(obs.older_exit_codes)} rows_left={obs.older_rows_left}; '
        f'upgrade={obs.upgrade_exit_code}/{obs.upgrade_outcome}; line_after={obs.settled_line_after}; '
        f'migrations {len(obs.migrations_before)}->{len(obs.migrations_after)}'
    )


def _handshake_unwindowed(obs: HandshakeObservation, proof: str) -> VerdictDecision | None:
    """The facts that no window decides: a send that raised, the command
    outcome, the older exits and rows, the settled line and the chain."""
    if obs.producer_error is not None:
        return _decision(Verdict.RED, proof, f'an older-line send raised: {obs.producer_error}')
    if obs.upgrade_exit_code != UPGRADE_SETTLED_EXIT_CODE or obs.upgrade_outcome != OUTCOME_SETTLED:
        return _decision(Verdict.RED, proof, 'horsies upgrade did not return SETTLED')
    if any(code != SUPERSEDED_EXIT_CODE for code in obs.older_exit_codes) or obs.older_rows_left:
        return _decision(Verdict.RED, proof, 'an older worker did not end superseded with its row deleted')
    if obs.settled_line_after != obs.expected_new_line:
        return _decision(Verdict.RED, proof, 'stored line is not the new line')
    if not _migrations_as_expected(obs):
        return _decision(Verdict.RED, proof, 'migrations differ from the chain of the new build')
    return None


def decide_handshake_verdict(obs: HandshakeObservation) -> VerdictDecision:
    """L14 (with an ``Exclusive`` migration) and L30 (no SQL migration).

    - RED, decided before any window: a send that raised, the command not
      ``SETTLED``, an older worker not ended 82 with its row deleted, the
      stored line not the new line, the migrations not the new build's chain.
    - INCONCLUSIVE: a stage not observed, an older worker without its lock at
      the request, no send inside the drain or too few after ``MIGRATING``, no
      task waited through the drain.
    - RED in the windows: a drain send refused, a send after ``MIGRATING`` not
      refused as advanced, a refused send that left a task, an older lock seen
      held at or after the start of the ``MIGRATING`` statement (or, when no
      read found ``MIGRATING``, the first read of the new line), or after a
      sample with every older lock free (an older worker cannot take its lock
      again after the request), an older worker that claimed past ``P_probe``
      plus the allowance after the request, a task not completed once.
    - INCONCLUSIVE: no sample with every older lock free, or with no backend
      of an older worker, before a lower bound of ``MIGRATING``; a task with
      no claim time or claimer. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if obs.install_hold_violation is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'install lock hold: {obs.install_hold_violation}')
    proof = _handshake_proof(obs)
    unwindowed = _handshake_unwindowed(obs, proof)
    if unwindowed is not None:
        return unwindowed
    if obs.requested_at is None or obs.drain_end_at is None or obs.post_drain_observed_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'the request or the end of the drain not observed')
    older_count = len(obs.older_worker_ids)
    if older_count < 1 or obs.older_held_at_request < older_count:
        return _decision(Verdict.INCONCLUSIVE, None, 'an older worker did not hold its lock at the request')
    windows = [
        (
            send,
            classify_send_window(
                send,
                requested_at=obs.requested_at,
                drain_end_at=obs.drain_end_at,
                post_drain_observed_at=obs.post_drain_observed_at,
            ),
        )
        for send in obs.sends
    ]
    drain = [send for send, window in windows if window is SendWindow.DRAIN]
    after = [send for send, window in windows if window is SendWindow.AFTER_MIGRATING]
    if not drain:
        return _decision(Verdict.INCONCLUSIVE, None, 'no send inside the drain')
    if len(after) < obs.min_after_migrating_sends:
        return _decision(Verdict.INCONCLUSIVE, None, 'too few sends after MIGRATING')
    if obs.newer_worker_started_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'no worker of the new line started')
    waited = [
        task
        for task in obs.tasks
        if task.first_started_at is not None
        and task.first_started_at >= obs.newer_worker_started_at - CLOCK_TOLERANCE_S
    ]
    if not waited:
        return _decision(Verdict.INCONCLUSIVE, None, 'no task waited through the drain')
    proof = (
        f'{proof}; drain_sends={len(drain)} after_migrating_sends={len(after)} waited_tasks={len(waited)}'
    )
    if any(send.outcome is not SendOutcome.APPLIED for send in drain):
        return _decision(Verdict.RED, proof, 'an older-line send was refused during the drain')
    if any(send.outcome is not SendOutcome.REFUSED_ADVANCED for send in after):
        return _decision(Verdict.RED, proof, 'an older-line send after MIGRATING was not refused as advanced')
    applied_ids = {send.task_id for send in obs.sends if send.outcome is SendOutcome.APPLIED}
    refused_ids = {
        send.task_id
        for send in obs.sends
        if send.outcome is not SendOutcome.APPLIED and send.task_id is not None
    }
    listed = set(obs.listed_task_ids)
    if listed & refused_ids or not listed <= applied_ids:
        return _decision(Verdict.RED, proof, 'a refused send left a task')
    migrating_upper_at = obs.migrating_at if obs.migrating_at is not None else obs.post_drain_observed_at
    if obs.last_older_lock_held_at is not None and obs.last_older_lock_held_at >= migrating_upper_at:
        return _decision(Verdict.RED, proof, 'an older lock was held at or after MIGRATING')
    if (
        obs.first_all_free_at is not None
        and obs.last_older_lock_held_at is not None
        and obs.last_older_lock_held_at > obs.first_all_free_at
    ):
        return _decision(Verdict.RED, proof, 'an older lock was held again after every older lock was free')
    older_ids = set(obs.older_worker_ids)
    claim_bound_at = obs.requested_at + obs.probe_interval_s + obs.stop_claim_allowance_s
    late = [
        task
        for task in obs.tasks
        if task.worker_id in older_ids and task.claimed_at is not None and task.claimed_at > claim_bound_at
    ]
    if late:
        return _decision(Verdict.RED, proof, 'an older worker claimed a task past P_probe after the request')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a sent task did not complete once with its value')
    if obs.first_all_free_at is None or obs.first_all_free_at + CLOCK_TOLERANCE_S > obs.drain_end_at:
        return _decision(Verdict.INCONCLUSIVE, None, 'no sample with every older lock free before MIGRATING')
    if (
        obs.first_no_older_backend_at is None
        or obs.first_no_older_backend_at + CLOCK_TOLERANCE_S > obs.drain_end_at
    ):
        return _decision(Verdict.INCONCLUSIVE, None, 'no sample with no older worker backend before MIGRATING')
    if any(task.worker_id is None or task.claimed_at is None for task in obs.tasks):
        return _decision(Verdict.INCONCLUSIVE, None, 'a task without its claim time or its claiming worker')
    return _decision(Verdict.GREEN, proof, 'drained, migrated and settled; older producers fenced')


# ---- L35: send_in of older-line producers across the advance ----


class L35Kind(str, Enum):
    DRAIN_READ_COMMITTED = 'drain-read-committed'
    DRAIN_OPEN_ACROSS_MIGRATING = 'drain-open-across-migrating'
    MIGRATING_READ_COMMITTED = 'migrating-read-committed'
    MIGRATING_REPEATABLE_READ = 'migrating-repeatable-read'


class SendInAnswer(str, Enum):
    QUEUED = 'QUEUED'
    LINE_ADVANCED = 'LINE_ADVANCED'
    OTHER = 'OTHER'


class OpenHoldEnd(str, Enum):
    """How the row ended the hold of the open drain transaction
    (``DRAIN_OPEN_ACROSS_MIGRATING``) before its commit."""

    # Not held: another sub-case, or a drain send that was not queued (its
    # transaction holds no fence lock for MIGRATING to wait for).
    NOT_HELD = 'not-held'
    # A session of the command waited for a lock on horsies_release_line.
    WAITER_SEEN = 'waiter-seen'
    # The command exited first.
    COMMAND_ENDED = 'command-ended'
    # The advance deadline of the row passed first.
    DEADLINE = 'deadline'


@dataclass(frozen=True, slots=True)
class KeepHolding:
    """One poll of the hold found no end: the transaction stays open."""


def open_hold_step(*, waiters: int, command_running: bool, now: float, deadline: float) -> OpenHoldEnd | KeepHolding:
    """One poll of the hold of a queued drain transaction: ``waiters`` sessions
    of the command wait for a lock on ``horsies_release_line``. A waiter ends
    the hold before the other ends, because the transaction must commit
    before the command's lock wait does. Pure."""
    if waiters >= 1:
        return OpenHoldEnd.WAITER_SEEN
    if not command_running:
        return OpenHoldEnd.COMMAND_ENDED
    if now >= deadline:
        return OpenHoldEnd.DEADLINE
    return KeepHolding()


@dataclass(frozen=True, slots=True)
class CommandExited:
    """``horsies upgrade`` exited: its exit code and the outcome name of its
    report line (``None``: it printed no report line)."""

    returncode: int
    outcome: str | None


@dataclass(frozen=True, slots=True)
class CommandRunning:
    """``horsies upgrade`` had not exited when the row decided."""


@dataclass(frozen=True, slots=True)
class CommandNotStarted:
    """``horsies upgrade`` was not started: a step before it failed."""


type CommandEnd = CommandExited | CommandRunning | CommandNotStarted


def describe_command_end(end: CommandEnd) -> str:
    """The command's end in a verdict reason. Pure."""
    match end:
        case CommandExited(returncode=code, outcome=None):
            return f'exited {code} with no report line'
        case CommandExited(returncode=code, outcome=outcome):
            return f'exited {code} with {outcome}'
        case CommandRunning():
            return 'still running'
        case CommandNotStarted():
            return 'not started'
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class L35SharedObservation:
    """The shared steps of the L35 sub-cases: the advance and the verifier."""

    setup_error: str | None
    post_fault_error: str | None
    install_hold_violation: str | None
    requested_at: float | None
    migrating_at: float | None
    migrating_observed_at: float | None
    upgrade_settled: bool
    command_end: CommandEnd
    unexpected_listed_task_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class L35SubcaseObservation:
    """One sub-case: ``error`` is an operational error of its own steps;
    ``commit_started_at`` (runner clock) the start of its commit;
    ``hold_end`` how the hold of the open transaction ended
    (``DRAIN_OPEN_ACROSS_MIGRATING`` only; ``NOT_HELD`` for the others)."""

    kind: L35Kind
    error: str | None
    ran: bool
    send_started_at: float | None
    send_ended_at: float | None
    snapshot_at: float | None
    answer: SendInAnswer | None
    answer_code: str | None
    fence_answered: bool
    committed_after: bool
    commit_started_at: float | None
    hold_end: OpenHoldEnd
    task_completed_once: bool


def _l35_inside_drain(shared: L35SharedObservation, sub: L35SubcaseObservation) -> bool:
    assert shared.requested_at is not None and shared.migrating_at is not None
    assert sub.send_started_at is not None and sub.send_ended_at is not None
    return (
        sub.send_started_at >= shared.requested_at + CLOCK_TOLERANCE_S
        and sub.send_ended_at <= shared.migrating_at - CLOCK_TOLERANCE_S
    )


def _l35_open_across(shared: L35SharedObservation, sub: L35SubcaseObservation, proof: str) -> VerdictDecision:
    """``DRAIN_OPEN_ACROSS_MIGRATING``: a ``send_in`` whose fence passed in the
    drain, its transaction open when the command reached the ``MIGRATING``
    write. ``horsies_begin_line_migration`` takes ACCESS EXCLUSIVE on
    ``horsies_release_line``, which every fence call holds in ACCESS SHARE,
    so ``MIGRATING`` waits for the commit and the row is in ``horsies_tasks``
    before ``MIGRATING`` and before every advance migration. ``migrating_at``
    is the start of the waiting statement, so it may precede the commit; the
    first read of ``MIGRATING`` is an upper bound of its commit."""
    assert shared.migrating_at is not None
    if not _l35_inside_drain(shared, sub):
        return _decision(Verdict.INCONCLUSIVE, None, 'send not inside the drain')
    if sub.answer is not SendInAnswer.QUEUED:
        return _decision(Verdict.RED, proof, 'drain send_in not queued')
    if not sub.committed_after or sub.commit_started_at is None:
        return _decision(Verdict.RED, proof, 'the drain transaction did not commit')
    assert shared.migrating_observed_at is not None
    if shared.migrating_observed_at + CLOCK_TOLERANCE_S < sub.commit_started_at:
        return _decision(Verdict.RED, proof, 'MIGRATING committed while the drain transaction was open')
    if sub.hold_end is not OpenHoldEnd.WAITER_SEEN:
        return _decision(
            Verdict.INCONCLUSIVE,
            None,
            f'the MIGRATING write was not seen waiting for the open transaction (hold ended: {sub.hold_end.value})',
        )
    if not sub.task_completed_once:
        return _decision(Verdict.RED, proof, 'drain send_in task did not complete once')
    return _decision(Verdict.GREEN, proof, 'MIGRATING waited for the open drain transaction; its task completed once')


def decide_l35_subcase(shared: L35SharedObservation, sub: L35SubcaseObservation) -> VerdictDecision:
    """One L35 sub-case. INCONCLUSIVE when a shared or an own step failed,
    the request or ``MIGRATING`` was not read (the reason names the
    command's end), the send did not run or did not fall in its window
    (inside the drain, or after ``MIGRATING`` was read as committed, with a
    snapshot taken before ``MIGRATING`` for repeatable read), the advance did
    not settle, or (open across ``MIGRATING``) the wait of ``MIGRATING`` was
    not seen; RED when a drain send was not applied and completed once,
    ``MIGRATING`` committed while a drain transaction was open, or a send
    after ``MIGRATING`` was not refused as advanced by the fence with the
    caller transaction still able to commit and no task left. Pure."""
    if shared.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {shared.setup_error}')
    if shared.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {shared.post_fault_error}')
    if shared.install_hold_violation is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'install lock hold: {shared.install_hold_violation}')
    if sub.error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness ({sub.kind.value}): {sub.error}')
    command = describe_command_end(shared.command_end)
    if shared.requested_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, f'the advance request was not read; the command {command}')
    if shared.migrating_at is None or shared.migrating_observed_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, f'MIGRATING was not read; the command {command}')
    if not sub.ran or sub.send_started_at is None or sub.send_ended_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, f'the send of {sub.kind.value} did not run')
    if not shared.upgrade_settled:
        return _decision(Verdict.INCONCLUSIVE, None, 'the advance did not settle; nothing verified after it')
    proof = (
        f'{sub.kind.value}: send {sub.send_started_at:.3f}-{sub.send_ended_at:.3f}, '
        f'requested_at={shared.requested_at:.3f}, migrating_at={shared.migrating_at:.3f} '
        f'(observed {shared.migrating_observed_at:.3f}), snapshot_at={sub.snapshot_at}, '
        f'answer={None if sub.answer is None else sub.answer.value}/{sub.answer_code}, '
        f'fence={sub.fence_answered}, commit={sub.committed_after}@{sub.commit_started_at}, '
        f'hold_end={sub.hold_end.value}; old-format rows not exercised'
    )
    match sub.kind:
        case L35Kind.DRAIN_READ_COMMITTED:
            if not _l35_inside_drain(shared, sub):
                return _decision(Verdict.INCONCLUSIVE, None, 'send not inside the drain')
            if sub.answer is not SendInAnswer.QUEUED or not sub.committed_after:
                return _decision(Verdict.RED, proof, 'drain send_in not queued and committed')
            if not sub.task_completed_once:
                return _decision(Verdict.RED, proof, 'drain send_in task did not complete once')
            return _decision(Verdict.GREEN, proof, 'drain send_in applied')
        case L35Kind.DRAIN_OPEN_ACROSS_MIGRATING:
            return _l35_open_across(shared, sub, proof)
        case L35Kind.MIGRATING_READ_COMMITTED | L35Kind.MIGRATING_REPEATABLE_READ:
            if sub.send_started_at < shared.migrating_observed_at + CLOCK_TOLERANCE_S:
                return _decision(Verdict.INCONCLUSIVE, None, 'send not after MIGRATING was read')
            if sub.kind is L35Kind.MIGRATING_REPEATABLE_READ and (
                sub.snapshot_at is None or sub.snapshot_at >= shared.migrating_at - CLOCK_TOLERANCE_S
            ):
                return _decision(Verdict.INCONCLUSIVE, None, 'snapshot not taken before MIGRATING')
            if sub.answer is not SendInAnswer.LINE_ADVANCED or not sub.fence_answered:
                return _decision(Verdict.RED, proof, 'send_in after MIGRATING not refused by the fence')
            if not sub.committed_after:
                return _decision(Verdict.RED, proof, 'caller transaction not usable after the refusal')
            if shared.unexpected_listed_task_ids:
                return _decision(Verdict.RED, proof, 'a refused send_in left a task')
            return _decision(Verdict.GREEN, proof, 'send_in refused as advanced; nothing written')
        case _ as unreachable:
            assert_never(unreachable)


# ---- L32: the upgrade command dies ----


@dataclass(frozen=True, slots=True)
class L32WaitObservation:
    """L32 sub-case (a): killed during the wait, then older workers restart."""

    setup_error: str | None
    post_fault_error: str | None
    killed_during_wait: bool
    holder_gone_after_kill: bool
    draining_worker_exit: int | None
    holder_free_seen_at: float | None
    grace_s: float
    boot1_exit: int | None
    boot1_took_lock: bool
    boot2_exit: int | None
    boot2_exited_at: float | None
    boot2_took_lock: bool
    boot3_started_at: float | None
    boot3_took_lock: bool
    boot3_exit_before_stop: int | None
    withdrawn_to_older_line: bool
    task_after_completed: bool
    migrations_unchanged: bool


def decide_l32_wait_verdict(obs: L32WaitObservation) -> VerdictDecision:
    """L32 (a). INCONCLUSIVE when the kill did not land in the drain wait, the
    holder lock did not end with the command, or the restarts missed their
    side of the grace; RED when a restart before the grace was not refused
    with 82 or took a lock, the first refused restart did not record the read
    with no holder, the restart after the grace did not withdraw the request
    and claim, or a migration ran. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.killed_during_wait or not obs.holder_gone_after_kill:
        return _decision(Verdict.INCONCLUSIVE, None, 'kill not during the drain wait, or holder lock kept')
    proof = (
        f'kill -9 during the drain; draining worker exit={obs.draining_worker_exit}; '
        f'holder_free_seen_at={obs.holder_free_seen_at}; restarts: boot1 exit={obs.boot1_exit}, '
        f'boot2 exit={obs.boot2_exit}@{obs.boot2_exited_at} (grace {obs.grace_s:g}s), '
        f'boot3 started {obs.boot3_started_at} lock={obs.boot3_took_lock}; '
        f'withdrawn={obs.withdrawn_to_older_line}'
    )
    if obs.boot1_exit != SUPERSEDED_EXIT_CODE or obs.boot1_took_lock:
        return _decision(Verdict.RED, proof, 'restart with no holder before the grace not refused with 82')
    if obs.holder_free_seen_at is None:
        return _decision(Verdict.RED, proof, 'the read with no holder was not recorded')
    grace_ends = obs.holder_free_seen_at + obs.grace_s
    if obs.boot2_exited_at is None or obs.boot2_exited_at >= grace_ends - CLOCK_TOLERANCE_S:
        return _decision(Verdict.INCONCLUSIVE, None, 'second restart not inside the grace')
    if obs.boot3_started_at is None or obs.boot3_started_at < grace_ends + CLOCK_TOLERANCE_S:
        return _decision(Verdict.INCONCLUSIVE, None, 'third restart not after the grace')
    if obs.boot2_exit != SUPERSEDED_EXIT_CODE or obs.boot2_took_lock:
        return _decision(Verdict.RED, proof, 'restart inside the grace not refused with 82')
    if not obs.boot3_took_lock or obs.boot3_exit_before_stop is not None:
        return _decision(Verdict.RED, proof, 'restart after the grace did not start')
    if not obs.withdrawn_to_older_line:
        return _decision(Verdict.RED, proof, 'request not withdrawn to the settled older line')
    if not obs.task_after_completed:
        return _decision(Verdict.RED, proof, 'restarted older worker did not claim')
    if not obs.migrations_unchanged:
        return _decision(Verdict.RED, proof, 'a migration ran')
    return _decision(Verdict.GREEN, proof, 'self-healing withdraw after the grace; 2 refused restarts')


@dataclass(frozen=True, slots=True)
class L32MigratingObservation:
    """L32 sub-case (b): killed after ``MIGRATING``, an older worker starts,
    then the command runs again. The kill lands before any advance migration
    commits, so the rerun runs the whole appended chain; a partly applied
    chain is not exercised."""

    setup_error: str | None
    post_fault_error: str | None
    install_hold_violation: str | None
    migrating_observed_before_kill: bool
    killed_backends_gone: bool
    line_migrating_after_kill: bool
    older_boot_exit: int | None
    older_boot_took_lock: bool
    rerun_exit: int | None
    rerun_outcome: str | None
    expected_new_line: int
    settled_line_after: int | None
    fault_migration_applied: bool
    tasks: tuple[TaskEnd, ...]


def decide_l32_migrating_verdict(obs: L32MigratingObservation) -> VerdictDecision:
    """L32 (b). INCONCLUSIVE when the install lock hold had another waiter,
    the kill was not after ``MIGRATING`` or the killed command's sessions
    stayed; RED when the line left ``MIGRATING`` with no command, the older
    worker was not refused with 82 or took a lock, the rerun did not settle
    the new line with its migration, or a task did not complete once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if obs.install_hold_violation is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'install lock hold: {obs.install_hold_violation}')
    if not obs.migrating_observed_before_kill or not obs.killed_backends_gone:
        return _decision(Verdict.INCONCLUSIVE, None, 'kill not after MIGRATING, or killed sessions stayed')
    proof = (
        f'kill -9 after MIGRATING; line MIGRATING after kill={obs.line_migrating_after_kill}; '
        f'older start exit={obs.older_boot_exit}; rerun={obs.rerun_exit}/{obs.rerun_outcome}; '
        f'line_after={obs.settled_line_after}; migration applied={obs.fault_migration_applied}; '
        'a partly applied chain is not exercised'
    )
    if not obs.line_migrating_after_kill:
        return _decision(Verdict.RED, proof, 'line left MIGRATING with no command')
    if obs.older_boot_exit != SUPERSEDED_EXIT_CODE or obs.older_boot_took_lock:
        return _decision(Verdict.RED, proof, 'older worker not refused as superseded')
    if obs.rerun_exit != UPGRADE_SETTLED_EXIT_CODE or obs.rerun_outcome != OUTCOME_SETTLED:
        return _decision(Verdict.RED, proof, 'rerun did not return SETTLED')
    if obs.settled_line_after != obs.expected_new_line or not obs.fault_migration_applied:
        return _decision(Verdict.RED, proof, 'rerun did not run the chain to the new line')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a sent task did not complete once')
    return _decision(Verdict.GREEN, proof, 'older start refused; rerun ran the chain and settled')


# ---- L33: an older worker loses its session during the drain ----


class DrainLossExit(str, Enum):
    """The exit that a profile allows a worker that lost its lock in its drain."""

    # The drain outlives the regain bound: the watchdog kills the held task and exits 79.
    LIVENESS_LOST = 'LIVENESS_LOST'
    # The drain timeout ends the drain before the regain bound: the stop ends superseded (82).
    DRAIN_ENDS_FIRST = 'DRAIN_ENDS_FIRST'


def drain_loss_exit(*, drain_timeout_s: float, regain_bound_s: float, stop_allowance_s: float) -> DrainLossExit:
    """The exit of a worker whose lock is lost early in its drain: 79 when its
    drain can outlive its regain bound, else the drain timeout ends it first. Pure."""
    if drain_timeout_s > regain_bound_s + stop_allowance_s:
        return DrainLossExit.LIVENESS_LOST
    return DrainLossExit.DRAIN_ENDS_FIRST


@dataclass(frozen=True, slots=True)
class L33Observation:
    """``draining_at_kill`` is the drain flag of the worker's liveness row,
    read just before the kill (``None`` when not read)."""

    setup_error: str | None
    post_fault_error: str | None
    install_hold_violation: str | None
    killed_during_drain: bool
    draining_at_kill: bool | None
    kill_at: float | None
    regained_after_kill: bool
    expected_exit: DrainLossExit
    older_exit_code: int | None
    older_exited_at: float | None
    regain_bound_s: float
    probe_interval_s: float
    exit_margin_s: float
    recorded_regain_bound_ms: int | None
    owner_gone_margin_s: float
    observation_slack_s: float
    migrating_at: float | None
    upgrade_settled: bool
    held_task: TaskEnd | None


class L33Gate(str, Enum):
    """A fact that no claim of L33 decides, which closes the gate before the claims."""

    SETUP_FAILED = 'setup_failed'
    HARNESS_ERROR = 'harness_error'
    INSTALL_LOCK_HOLD_VIOLATED = 'install_lock_hold_violated'
    SESSION_NOT_KILLED_IN_DRAIN = 'session_not_killed_in_drain'
    REGAIN_BOUND_NOT_READ = 'regain_bound_not_read'


@dataclass(frozen=True, slots=True)
class L33GateClosed:
    """The gate closed on ``gate``: its verdict and the sentence that names the cause."""

    gate: L33Gate
    verdict: Verdict
    sentence: str


@dataclass(frozen=True, slots=True)
class L33GateOpen:
    """The session was killed in the drain with the lock held, and the recorded regain bound was read."""


class L33Exit79Reason(str, Enum):
    """The reason of an ``L33-exit-79`` verdict after an open gate (``metrics.verdict_reason``).
    A closed gate gives its ``L33Gate`` value."""

    NO_EXIT_79 = 'no_exit_79'
    EXIT_79_OUTSIDE_REGAIN_BOUND = 'exit_79_outside_regain_bound'
    EXIT_79_WITHIN_REGAIN_BOUND = 'exit_79_within_regain_bound'
    NOT_SUPERSEDED_AT_DRAIN_TIMEOUT = 'not_superseded_at_drain_timeout'
    DRAIN_TIMEOUT_ENDS_DRAIN_BEFORE_REGAIN_BOUND = 'drain_timeout_ends_drain_before_regain_bound'


def _l33_gate(obs: L33Observation) -> L33GateClosed | L33GateOpen:
    """The facts that no claim of L33 decides: setup, harness, the hold,
    the kill in the drain with the lock held, the recorded regain bound."""
    if obs.setup_error is not None:
        return L33GateClosed(L33Gate.SETUP_FAILED, Verdict.SETUP_FAILED, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return L33GateClosed(L33Gate.HARNESS_ERROR, Verdict.INCONCLUSIVE, f'harness: {obs.post_fault_error}')
    if obs.install_hold_violation is not None:
        return L33GateClosed(
            L33Gate.INSTALL_LOCK_HOLD_VIOLATED,
            Verdict.INCONCLUSIVE,
            f'install lock hold: {obs.install_hold_violation}',
        )
    if not obs.killed_during_drain or obs.kill_at is None or obs.draining_at_kill is not True:
        return L33GateClosed(
            L33Gate.SESSION_NOT_KILLED_IN_DRAIN,
            Verdict.INCONCLUSIVE,
            'session not killed in the drain (liveness row draining) with the lock held',
        )
    if obs.recorded_regain_bound_ms is None:
        return L33GateClosed(L33Gate.REGAIN_BOUND_NOT_READ, Verdict.INCONCLUSIVE, 'recorded regain bound not read')
    return L33GateOpen()


def _l33_proof(obs: L33Observation, span_s: float) -> str:
    assert obs.kill_at is not None
    exit_after = None if obs.older_exited_at is None else round(obs.older_exited_at - obs.kill_at, 3)
    wait = None if obs.migrating_at is None else round(obs.migrating_at - obs.kill_at, 3)
    return (
        f'pg_terminate_backend of the lock session at {obs.kill_at:.3f} in the drain (draining=true); '
        f'exit={obs.older_exit_code} after {exit_after}s (expected {obs.expected_exit.value}); '
        f'MIGRATING {wait}s after the kill (owner-gone span {span_s:g}s, slack {obs.observation_slack_s:g}s); '
        f'regained={obs.regained_after_kill}; settled={obs.upgrade_settled}'
    )


def decide_l33_owner_gone_wait_verdict(obs: L33Observation) -> VerdictDecision:
    """L33-owner-gone-wait (both profiles). RED when the worker took its lock
    again, the advance did not settle, ``MIGRATING`` was not written within
    the advance wait or came earlier than the owner-gone span after the kill
    or later than the span plus the observation slack, or the held task did
    not end ``WORKER_CRASHED`` once. Pure."""
    match _l33_gate(obs):
        case L33GateClosed(verdict=verdict, sentence=sentence):
            return _decision(verdict, None, sentence)
        case L33GateOpen():
            pass
    assert obs.kill_at is not None and obs.recorded_regain_bound_ms is not None
    span_s = obs.recorded_regain_bound_ms / 1_000.0 + obs.owner_gone_margin_s
    proof = _l33_proof(obs, span_s)
    if obs.regained_after_kill:
        return _decision(Verdict.RED, proof, 'older worker regained its lock during the advance')
    if not obs.upgrade_settled:
        return _decision(Verdict.RED, proof, 'horsies upgrade did not return SETTLED')
    if obs.migrating_at is None:
        return _decision(Verdict.RED, proof, 'no MIGRATING within the advance wait')
    wait_s = obs.migrating_at - obs.kill_at
    if wait_s < span_s:
        return _decision(Verdict.RED, proof, 'MIGRATING before the owner-gone span')
    if wait_s > span_s + obs.observation_slack_s:
        return _decision(Verdict.RED, proof, 'MIGRATING later than the span plus the slack')
    if obs.held_task is None or not crashed_once(obs.held_task):
        return _decision(Verdict.RED, proof, 'the held task did not end WORKER_CRASHED once')
    return _decision(Verdict.GREEN, proof, 'no regain; migration after the owner-gone span')


def decide_l33_exit_79_verdict(obs: L33Observation) -> VerdictDecision:
    """L33-exit-79 (``default-bounds``). RED when the worker did not exit 79
    within its regain bound after the kill. On a profile whose drain timeout
    ends the drain before the regain bound, INCONCLUSIVE when it ends 82 (exit
    79 cannot happen there), RED otherwise. The reason is a code
    (``L33Gate`` or ``L33Exit79Reason`` value) that the fault judge reads. Pure."""
    match _l33_gate(obs):
        case L33GateClosed(gate=gate, verdict=verdict):
            return _decision(verdict, None, gate.value)
        case L33GateOpen():
            pass
    assert obs.kill_at is not None and obs.recorded_regain_bound_ms is not None
    proof = _l33_proof(obs, obs.recorded_regain_bound_ms / 1_000.0 + obs.owner_gone_margin_s)
    match obs.expected_exit:
        case DrainLossExit.LIVENESS_LOST:
            if obs.older_exit_code != LIVENESS_LOCK_LOST_EXIT_CODE or obs.older_exited_at is None:
                return _decision(Verdict.RED, proof, L33Exit79Reason.NO_EXIT_79.value)
            since_kill = obs.older_exited_at - obs.kill_at
            lower = obs.regain_bound_s - obs.probe_interval_s - obs.exit_margin_s
            upper = obs.regain_bound_s + obs.exit_margin_s
            if not lower <= since_kill <= upper:
                return _decision(Verdict.RED, proof, L33Exit79Reason.EXIT_79_OUTSIDE_REGAIN_BOUND.value)
            return _decision(Verdict.GREEN, proof, L33Exit79Reason.EXIT_79_WITHIN_REGAIN_BOUND.value)
        case DrainLossExit.DRAIN_ENDS_FIRST:
            if obs.older_exit_code != SUPERSEDED_EXIT_CODE:
                return _decision(Verdict.RED, proof, L33Exit79Reason.NOT_SUPERSEDED_AT_DRAIN_TIMEOUT.value)
            return _decision(
                Verdict.INCONCLUSIVE,
                proof,
                L33Exit79Reason.DRAIN_TIMEOUT_ENDS_DRAIN_BEFORE_REGAIN_BOUND.value,
            )
        case _ as unreachable:
            assert_never(unreachable)


# ---- L29: a release that keeps the line ----


@dataclass(frozen=True, slots=True)
class L29Observation:
    """``migration_installed_on`` is the start of the ``Online`` migration's
    transaction (a lower bound of its commit, the boundary for "before");
    ``migration_seen_at`` the clock of the first read that found its
    bookkeeping row (an upper bound of its commit, the boundary for
    "after"). PostgreSQL clock."""

    setup_error: str | None
    post_fault_error: str | None
    older_worker_ids: tuple[str, ...]
    older_held_before_migration: int
    older_held_after_migration: int
    migration_installed_on: float | None
    migration_seen_at: float | None
    newer_took_lock: bool
    older_exits_before_stop: tuple[int | None, ...]
    newer_exit_before_stop: int | None
    stop_exit_codes: tuple[int, ...]
    line_unchanged: bool
    producer_error: str | None
    sends: tuple[SendRecord, ...]
    tasks: tuple[TaskEnd, ...]


def _older_workers_without_task_after(obs: L29Observation, seen_at: float) -> list[str]:
    return [
        worker_id
        for worker_id in obs.older_worker_ids
        if not any(
            task.worker_id == worker_id
            and task.first_started_at is not None
            and task.first_started_at > seen_at
            for task in obs.tasks
        )
    ]


def decide_l29_verdict(obs: L29Observation) -> VerdictDecision:
    """L29. INCONCLUSIVE when the older workers did not hold their locks
    before the ``Online`` migration or no task started before it; RED when the
    build of the same line did not start with its migration recorded, a send
    of the build under test raised or was refused, an older worker stopped,
    lost its lock or started no task after the migration commit, a stop was
    not clean, the line changed, or a task did not complete once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    older_count = len(obs.older_worker_ids)
    if older_count < 1 or obs.older_held_before_migration < older_count:
        return _decision(Verdict.INCONCLUSIVE, None, 'older workers not live before the migration')
    started_before = sum(
        1
        for task in obs.tasks
        if obs.migration_installed_on is not None
        and task.first_started_at is not None
        and task.first_started_at < obs.migration_installed_on
    )
    proof = (
        f'online migration installed_on={_optional(obs.migration_installed_on)} '
        f'first seen {_optional(obs.migration_seen_at)} by the same-line build (lock={obs.newer_took_lock}); '
        f'older locks before/after={obs.older_held_before_migration}/{obs.older_held_after_migration} '
        f'of {older_count}; tasks started before={started_before} of {len(obs.tasks)}; '
        f'sends={len(obs.sends)} refused={sum(1 for s in obs.sends if s.outcome is not SendOutcome.APPLIED)}; '
        f'stop exits={list(obs.stop_exit_codes)}'
    )
    if (
        not obs.newer_took_lock
        or obs.migration_installed_on is None
        or obs.migration_seen_at is None
        or obs.newer_exit_before_stop is not None
    ):
        return _decision(Verdict.RED, proof, 'the build of the same line did not start with its migration')
    if started_before < 1:
        return _decision(Verdict.INCONCLUSIVE, proof, 'no task started before the migration')
    if obs.producer_error is not None:
        return _decision(Verdict.RED, proof, f'a send of the build under test raised: {obs.producer_error}')
    if any(send.outcome is not SendOutcome.APPLIED for send in obs.sends):
        return _decision(Verdict.RED, proof, 'a send of the build under test was refused')
    if obs.older_held_after_migration < older_count or any(
        code is not None for code in obs.older_exits_before_stop
    ):
        return _decision(Verdict.RED, proof, 'an older worker stopped')
    idle = _older_workers_without_task_after(obs, obs.migration_seen_at)
    if idle:
        return _decision(Verdict.RED, proof, f'older workers started no task after the migration: {idle}')
    if any(code != WORKER_STOPPED_EXIT_CODE for code in obs.stop_exit_codes):
        return _decision(Verdict.RED, proof, 'a worker did not stop cleanly')
    if not obs.line_unchanged:
        return _decision(Verdict.RED, proof, 'the stored line changed')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a task did not complete once')
    return _decision(Verdict.GREEN, proof, 'same-line release with an Online migration beside live workers')


@dataclass(frozen=True, slots=True)
class InstallAdmitted:
    """``install_schema_async`` returned ``Ok``."""


@dataclass(frozen=True, slots=True)
class InstallRefused:
    """``install_schema_async`` returned ``Err``: the variant name and its text."""

    error: str


@dataclass(frozen=True, slots=True)
class InstallNotRun:
    """The install step did not run (an earlier step failed)."""


type InstallAnswer = InstallAdmitted | InstallRefused | InstallNotRun


@dataclass(frozen=True, slots=True)
class L29OlderBuildObservation:
    """L29-older-build-starts-after-migration: a fresh worker (``x3``), a fresh
    producer and ``horsies upgrade`` of the build under test, started after
    the same-line build recorded its ``Online`` migration. PostgreSQL clock:
    ``migration_seen_at`` (an upper bound of the migration commit) and
    ``x3_started_at`` (read before the spawn)."""

    setup_error: str | None
    post_fault_error: str | None
    control_held_before_migration: bool
    migration_seen_at: float | None
    x3_started_at: float | None
    line_settled_own_at_start: bool
    x3_took_lock: bool
    x3_exit_before_stop: int | None
    x3_start_cause: str | None
    x3_worker_id: str | None
    install: InstallAnswer
    upgrade_exit_code: int | None
    upgrade_outcome: str | None
    sends: tuple[SendRecord, ...]
    min_sends: int
    tasks: tuple[TaskEnd, ...]
    chain_unchanged_by_older_build: bool
    line_unchanged_by_older_build: bool
    x3_stop_exit: int | None


def _install_text(answer: InstallAnswer) -> str:
    match answer:
        case InstallAdmitted():
            return 'Ok'
        case InstallRefused(error=error):
            return f'Err {error}'
        case InstallNotRun():
            return 'not run'
        case _ as unreachable:
            assert_never(unreachable)


def decide_l29_older_build_verdict(obs: L29OlderBuildObservation) -> VerdictDecision:
    """L29-older-build-starts-after-migration (invariant 5: a release that
    keeps the line never refuses a process of its line). INCONCLUSIVE when
    the control failed (the older workers did not hold their locks before the
    migration), the start was not after the migration commit, or the line was
    not settled at its own line with no request then; RED when the fresh
    worker exited before its stop or took no lock, the install was refused, a
    send was refused, a task was not completed once by the fresh worker, the
    build changed the chain or the line, its stop was not clean, or its
    ``horsies upgrade`` did not end ``ALREADY_SETTLED`` with exit 0. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.control_held_before_migration:
        return _decision(Verdict.INCONCLUSIVE, None, 'control: older workers not live before the migration')
    if (
        obs.migration_seen_at is None
        or obs.x3_started_at is None
        or obs.x3_started_at <= obs.migration_seen_at + CLOCK_TOLERANCE_S
    ):
        return _decision(Verdict.INCONCLUSIVE, None, 'the older build did not start after the migration commit')
    if not obs.line_settled_own_at_start:
        return _decision(Verdict.INCONCLUSIVE, None, 'the line was not settled at its own line with no request')
    applied = sum(1 for send in obs.sends if send.outcome is SendOutcome.APPLIED)
    proof = (
        f'migration seen {obs.migration_seen_at:.3f}; older build started {obs.x3_started_at:.3f}; '
        f'worker lock={obs.x3_took_lock} exit before stop={obs.x3_exit_before_stop} '
        f'(cause {obs.x3_start_cause}); install={_install_text(obs.install)}; '
        f'upgrade={obs.upgrade_exit_code}/{obs.upgrade_outcome}; sends applied {applied}/{len(obs.sends)}; '
        f'tasks by the fresh worker {sum(1 for t in obs.tasks if obs.x3_worker_id is not None and completed_once_by(t, obs.x3_worker_id))}'
        f'/{len(obs.tasks)}; chain unchanged={obs.chain_unchanged_by_older_build} '
        f'line unchanged={obs.line_unchanged_by_older_build}; stop exit={obs.x3_stop_exit}'
    )
    if obs.x3_exit_before_stop is not None:
        return _decision(
            Verdict.RED,
            proof,
            f'the fresh worker exited {obs.x3_exit_before_stop} before its stop (cause {obs.x3_start_cause})',
        )
    if not obs.x3_took_lock or obs.x3_worker_id is None:
        return _decision(Verdict.RED, proof, 'the fresh worker took no liveness lock within its bound')
    match obs.install:
        case InstallAdmitted():
            pass
        case InstallRefused(error=error):
            return _decision(Verdict.RED, proof, f'install_schema_async refused: {error}')
        case InstallNotRun():
            return _decision(Verdict.INCONCLUSIVE, None, 'the install of the older build did not run')
        case _ as unreachable:
            assert_never(unreachable)
    if len(obs.sends) < obs.min_sends or applied < len(obs.sends):
        return _decision(Verdict.RED, proof, 'a send of the older build was refused')
    if len(obs.tasks) < obs.min_sends or not all(completed_once_by(task, obs.x3_worker_id) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a task was not completed once by the fresh worker')
    if not obs.chain_unchanged_by_older_build or not obs.line_unchanged_by_older_build:
        return _decision(Verdict.RED, proof, 'the older build changed the migrations or the line')
    if obs.x3_stop_exit != WORKER_STOPPED_EXIT_CODE:
        return _decision(Verdict.RED, proof, f'the fresh worker stop exit {obs.x3_stop_exit}, expected 0')
    if obs.upgrade_exit_code != UPGRADE_SETTLED_EXIT_CODE or obs.upgrade_outcome != OUTCOME_ALREADY_SETTLED:
        return _decision(Verdict.RED, proof, 'horsies upgrade of the older build did not end ALREADY_SETTLED')
    return _decision(Verdict.GREEN, proof, 'the older build starts, installs, sends and runs beside the later migration')


# ---- L31: workers of a build before the release line ----


@dataclass(frozen=True, slots=True)
class L31Observation:
    """``upgrade_report_text`` is the text of the command's report line
    ``horsies upgrade: <OUTCOME>: <text>``; ``refusal_allowance_s`` as in
    ``L34Observation``."""

    setup_error: str | None
    post_fault_error: str | None
    legacy_worker_ids: tuple[str, ...]
    schema_before_line: bool
    probe_before_ok: bool
    upgrade_exit_code: int | None
    upgrade_outcome: str | None
    upgrade_report_text: str | None
    migrations_unchanged: bool
    line_table_absent_after: bool
    control_start_to_lock_s: float | None
    refusal_allowance_s: float
    new_worker_exit: int | None
    new_worker_runtime_s: float | None
    new_worker_cause: str | None
    new_worker_took_lock: bool
    probe_after_ok: bool


def decide_l31_verdict(obs: L31Observation) -> VerdictDecision:
    """L31. INCONCLUSIVE when no worker of the build before the line held its
    lock on its own schema, its fleet did not work before the command, or no
    start-to-lock control was measured; RED when the command did not refuse
    with ``WORKERS_WITHOUT_RELEASE_LINE`` and a report text naming each such
    worker, anything was migrated, the new worker was not refused with exit
    1 and ``RELEASE_LINE_NOT_YET_ADVANCED`` within the control plus one connect
    and one statement, or the old fleet stopped working. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.legacy_worker_ids or not obs.schema_before_line or not obs.probe_before_ok:
        return _decision(Verdict.INCONCLUSIVE, None, 'no 0.8.2 worker live on a 0.8.2 schema')
    if obs.control_start_to_lock_s is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'no start-to-lock control of a worker of this build')
    bound_s = obs.control_start_to_lock_s + obs.refusal_allowance_s
    report_text = obs.upgrade_report_text or ''
    named = all(worker_id in report_text for worker_id in obs.legacy_worker_ids)
    proof = (
        f'0.8.2 workers live={len(obs.legacy_worker_ids)}; upgrade={obs.upgrade_exit_code}/'
        f'{obs.upgrade_outcome} report names all={named}; new worker exit={obs.new_worker_exit} '
        f'cause={obs.new_worker_cause} in {obs.new_worker_runtime_s}s (bound {bound_s:.3f}s = control '
        f'{obs.control_start_to_lock_s:.3f}s + {obs.refusal_allowance_s:g}s); '
        'invariants run: INV-1 for the 0.8.2 probe tasks and INV-5'
    )
    if (
        obs.upgrade_exit_code != UPGRADE_REFUSED_EXIT_CODE
        or obs.upgrade_outcome != OUTCOME_WORKERS_WITHOUT_RELEASE_LINE
        or obs.upgrade_report_text is None
        or not named
    ):
        return _decision(Verdict.RED, proof, 'upgrade did not refuse naming the workers without a line')
    if not obs.migrations_unchanged or not obs.line_table_absent_after:
        return _decision(Verdict.RED, proof, 'something was migrated')
    if (
        obs.new_worker_exit != NOT_YET_ADVANCED_EXIT_CODE
        or obs.new_worker_cause != CAUSE_NOT_YET_ADVANCED
        or obs.new_worker_runtime_s is None
        or obs.new_worker_runtime_s > bound_s
        or obs.new_worker_took_lock
    ):
        return _decision(Verdict.RED, proof, f'new worker not refused at once with exit 1 and {CAUSE_NOT_YET_ADVANCED}')
    if not obs.probe_after_ok:
        return _decision(Verdict.RED, proof, 'the 0.8.2 fleet stopped working')
    return _decision(Verdict.GREEN, proof, 'refused naming the lineless workers; nothing migrated')


SEND_TIMELINE_MAX: Final = 200


def send_timeline(sends: Sequence[SendRecord], *, origin: float | None) -> list[tuple[float, float, str]]:
    """``(start - origin, duration, outcome)`` of each send that started after
    ``origin``, at most ``SEND_TIMELINE_MAX`` (a metric). Pure."""
    if origin is None:
        return []
    timeline = [
        (round(send.started_at - origin, 3), round(send.ended_at - send.started_at, 3), send.outcome.value)
        for send in sends
        if send.started_at >= origin
    ]
    return timeline[:SEND_TIMELINE_MAX]


def sends_summary(sends: Sequence[SendRecord]) -> dict[str, int]:
    """Count of sends per outcome (a metric). Pure."""
    counts: dict[str, int] = {outcome.value: 0 for outcome in SendOutcome}
    for send in sends:
        counts[send.outcome.value] += 1
    return counts
