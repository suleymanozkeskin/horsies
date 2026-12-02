"""Verdicts of the release-line rows (L14, L29-L35). Pure.

Each row records one observation of public data (database rows and
timestamps on the PostgreSQL clock, process exit codes, the ``horsies
upgrade`` report line, public monitoring reads) and decides one verdict:
``SETUP_FAILED`` before injection, ``INCONCLUSIVE`` when the fault did not hit
its window, then ``RED`` for a failed claim, else ``GREEN``.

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
UPGRADE_SETTLED_EXIT_CODE: Final = 0
UPGRADE_REFUSED_EXIT_CODE: Final = 1
OUTCOME_SETTLED: Final = 'SETTLED'
OUTCOME_WORKERS_WITHOUT_RELEASE_LINE: Final = 'WORKERS_WITHOUT_RELEASE_LINE'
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
    """One task as the verifier read it, with the value it must return."""

    task_id: str
    found: bool
    status: str | None
    error_code: str | None
    attempts: int
    first_started_at: float | None
    result_value: str | None
    expected_value: str


def completed_once(task: TaskEnd) -> bool:
    """``COMPLETED`` with one attempt and the expected value. Pure."""
    return (
        task.found
        and task.status == STATUS_COMPLETED
        and task.attempts == 1
        and task.result_value == task.expected_value
    )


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


# ---- L34: a worker of the newer line before the settle ----


@dataclass(frozen=True, slots=True)
class L34Observation:
    setup_error: str | None
    post_fault_error: str | None
    older_line: int
    newer_line: int
    older_lock_held_at_start: bool
    line_settled_at_older_before: bool
    newer_exit_code: int | None
    newer_runtime_s: float | None
    refusal_bound_s: float
    newer_took_lock: bool
    line_unchanged_after: bool
    older_running_after: bool
    tasks_after_sent: int
    tasks: tuple[TaskEnd, ...]


def decide_l34_verdict(obs: L34Observation) -> VerdictDecision:
    """L34. INCONCLUSIVE when the older worker did not hold its lock on a line
    settled at its own line before the newer start, or no task was sent
    after the refusal; RED when the newer worker was not refused at once with
    exit 1, took a lock, changed the stored line, or the older worker stopped
    or left a task unfinished. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.older_lock_held_at_start or not obs.line_settled_at_older_before:
        return _decision(Verdict.INCONCLUSIVE, None, 'precondition: older worker live on a settled older line')
    if obs.tasks_after_sent < 1:
        return _decision(Verdict.INCONCLUSIVE, None, 'no task sent after the refusal')
    proof = (
        f'line={obs.older_line} settled, older lock held; newer line {obs.newer_line} worker '
        f'exit={obs.newer_exit_code} in {obs.newer_runtime_s}s (bound {obs.refusal_bound_s:g}s)'
    )
    if obs.newer_exit_code is None or obs.newer_runtime_s is None:
        return _decision(Verdict.RED, proof, 'newer worker did not exit within the refusal bound')
    if obs.newer_exit_code != NOT_YET_ADVANCED_EXIT_CODE:
        return _decision(Verdict.RED, proof, f'newer worker exit {obs.newer_exit_code}, expected 1')
    if obs.newer_runtime_s > obs.refusal_bound_s:
        return _decision(Verdict.RED, proof, 'refusal later than one connect and one statement')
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
    setup_error: str | None
    post_fault_error: str | None
    expects_migration: bool
    older_worker_count: int
    older_held_at_request: int
    requested_at: float | None
    # The write of MIGRATING when a read found it, else the last read that still found the
    # request: MIGRATING was written no earlier.
    drain_end_at: float | None
    # The first read of MIGRATING or of the new settled line: MIGRATING committed no later.
    post_drain_observed_at: float | None
    last_older_lock_held_at: float | None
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
    stop_claim_bound_s: float
    min_after_migrating_sends: int


def _migrations_as_expected(obs: HandshakeObservation) -> bool:
    if not obs.expects_migration:
        return obs.migrations_after == obs.migrations_before
    return (
        obs.migrations_after == (*obs.migrations_before, obs.fault_migration_version)
        and obs.fault_constraint_present
    )


def decide_handshake_verdict(obs: HandshakeObservation) -> VerdictDecision:
    """L14 (with an ``Exclusive`` migration) and L30 (no SQL migration).
    INCONCLUSIVE when a stage was not observed, an older worker did not hold
    its lock at the request, no send fell inside the drain or after
    ``MIGRATING``, or no task waited through the drain; RED when a drain send
    was refused, a send after ``MIGRATING`` was applied or refused otherwise,
    a refused send wrote a task, ``MIGRATING`` came before the last older
    lock was free, an older worker claimed past its stop bound or did not
    exit 82 with its row deleted, the command did not settle the new line,
    the migrations differ from the build's chain, or a task did not complete
    once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if obs.requested_at is None or obs.drain_end_at is None or obs.post_drain_observed_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'the request or the end of the drain not observed')
    if obs.older_held_at_request < obs.older_worker_count or obs.older_worker_count < 1:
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
        f'requested_at={obs.requested_at:.3f}, drain_end_at={obs.drain_end_at:.3f}, '
        f'post_drain_read={obs.post_drain_observed_at:.3f}, last_older_lock={obs.last_older_lock_held_at}; '
        f'drain_sends={len(drain)} applied={sum(s.outcome is SendOutcome.APPLIED for s in drain)}; '
        f'after_migrating_sends={len(after)}; waited_tasks={len(waited)}; '
        f'older_exits={list(obs.older_exit_codes)}; upgrade={obs.upgrade_exit_code}/{obs.upgrade_outcome}; '
        f'line_after={obs.settled_line_after}; migrations {len(obs.migrations_before)}->{len(obs.migrations_after)}'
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
    if obs.last_older_lock_held_at is not None and obs.drain_end_at <= obs.last_older_lock_held_at:
        return _decision(Verdict.RED, proof, 'MIGRATING not proven after the last older lock was free')
    late = [
        task
        for task in obs.tasks
        if task.first_started_at is not None
        and obs.requested_at + obs.stop_claim_bound_s < task.first_started_at
        < obs.newer_worker_started_at - CLOCK_TOLERANCE_S
    ]
    if late:
        return _decision(Verdict.RED, proof, 'an older worker started a task past its stop bound')
    if any(code != SUPERSEDED_EXIT_CODE for code in obs.older_exit_codes) or obs.older_rows_left:
        return _decision(Verdict.RED, proof, 'an older worker did not end superseded with its row deleted')
    if obs.upgrade_exit_code != UPGRADE_SETTLED_EXIT_CODE or obs.upgrade_outcome != OUTCOME_SETTLED:
        return _decision(Verdict.RED, proof, 'horsies upgrade did not return SETTLED')
    if obs.settled_line_after != obs.expected_new_line:
        return _decision(Verdict.RED, proof, 'stored line is not the new line')
    if not _migrations_as_expected(obs):
        return _decision(Verdict.RED, proof, 'migrations differ from the chain of the new build')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a sent task did not complete once with its value')
    return _decision(Verdict.GREEN, proof, 'drained, migrated and settled; older producers fenced')


# ---- L35: send_in of older-line producers across the advance ----


class L35Kind(str, Enum):
    DRAIN_READ_COMMITTED = 'drain-read-committed'
    MIGRATING_READ_COMMITTED = 'migrating-read-committed'
    MIGRATING_REPEATABLE_READ = 'migrating-repeatable-read'


class SendInAnswer(str, Enum):
    QUEUED = 'QUEUED'
    LINE_ADVANCED = 'LINE_ADVANCED'
    OTHER = 'OTHER'


@dataclass(frozen=True, slots=True)
class L35SharedObservation:
    setup_error: str | None
    post_fault_error: str | None
    requested_at: float | None
    migrating_at: float | None
    migrating_observed_at: float | None
    upgrade_settled: bool
    unexpected_listed_task_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class L35SubcaseObservation:
    kind: L35Kind
    ran: bool
    send_started_at: float | None
    send_ended_at: float | None
    snapshot_at: float | None
    answer: SendInAnswer | None
    answer_code: str | None
    fence_answered: bool
    committed_after: bool
    task_completed_once: bool


def decide_l35_subcase(shared: L35SharedObservation, sub: L35SubcaseObservation) -> VerdictDecision:
    """One L35 sub-case. INCONCLUSIVE when the send did not fall in its window
    (inside the drain, or after ``MIGRATING`` was read as committed, with a
    snapshot taken before ``MIGRATING`` for repeatable read) or the advance
    did not settle; RED when a drain send was not applied and completed once,
    or a send after ``MIGRATING`` was not refused as advanced by the fence
    with the caller transaction still able to commit and no task left. Pure."""
    if shared.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {shared.setup_error}')
    if shared.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {shared.post_fault_error}')
    if (
        not sub.ran
        or shared.requested_at is None
        or shared.migrating_at is None
        or shared.migrating_observed_at is None
        or sub.send_started_at is None
        or sub.send_ended_at is None
    ):
        return _decision(Verdict.INCONCLUSIVE, None, 'stage or send not observed')
    if not shared.upgrade_settled:
        return _decision(Verdict.INCONCLUSIVE, None, 'the advance did not settle; nothing verified after it')
    proof = (
        f'{sub.kind.value}: send {sub.send_started_at:.3f}-{sub.send_ended_at:.3f}, '
        f'requested_at={shared.requested_at:.3f}, migrating_at={shared.migrating_at:.3f} '
        f'(observed {shared.migrating_observed_at:.3f}), snapshot_at={sub.snapshot_at}, '
        f'answer={None if sub.answer is None else sub.answer.value}/{sub.answer_code}, '
        f'fence={sub.fence_answered}, commit={sub.committed_after}'
    )
    match sub.kind:
        case L35Kind.DRAIN_READ_COMMITTED:
            if not (
                sub.send_started_at >= shared.requested_at + CLOCK_TOLERANCE_S
                and sub.send_ended_at <= shared.migrating_at - CLOCK_TOLERANCE_S
            ):
                return _decision(Verdict.INCONCLUSIVE, None, 'send not inside the drain')
            if sub.answer is not SendInAnswer.QUEUED or not sub.committed_after:
                return _decision(Verdict.RED, proof, 'drain send_in not queued and committed')
            if not sub.task_completed_once:
                return _decision(Verdict.RED, proof, 'drain send_in task did not complete once')
            return _decision(Verdict.GREEN, proof, 'drain send_in applied')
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
    then the command runs again."""

    setup_error: str | None
    post_fault_error: str | None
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
    """L32 (b). INCONCLUSIVE when the kill was not after ``MIGRATING`` or the
    killed command's sessions stayed; RED when the line left ``MIGRATING``
    with no command, the older worker was not refused with 82 or took a
    lock, the rerun did not settle the new line with its migration, or a task
    did not complete once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.migrating_observed_before_kill or not obs.killed_backends_gone:
        return _decision(Verdict.INCONCLUSIVE, None, 'kill not after MIGRATING, or killed sessions stayed')
    proof = (
        f'kill -9 after MIGRATING; line MIGRATING after kill={obs.line_migrating_after_kill}; '
        f'older start exit={obs.older_boot_exit}; rerun={obs.rerun_exit}/{obs.rerun_outcome}; '
        f'line_after={obs.settled_line_after}; migration applied={obs.fault_migration_applied}'
    )
    if not obs.line_migrating_after_kill:
        return _decision(Verdict.RED, proof, 'line left MIGRATING with no command')
    if obs.older_boot_exit != SUPERSEDED_EXIT_CODE or obs.older_boot_took_lock:
        return _decision(Verdict.RED, proof, 'older worker not refused as superseded')
    if obs.rerun_exit != UPGRADE_SETTLED_EXIT_CODE or obs.rerun_outcome != OUTCOME_SETTLED:
        return _decision(Verdict.RED, proof, 'rerun did not return SETTLED')
    if obs.settled_line_after != obs.expected_new_line or not obs.fault_migration_applied:
        return _decision(Verdict.RED, proof, 'rerun did not continue the chain to the new line')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a sent task did not complete once')
    return _decision(Verdict.GREEN, proof, 'older start refused; rerun continued the chain')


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
    setup_error: str | None
    post_fault_error: str | None
    killed_during_drain: bool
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


def decide_l33_verdict(obs: L33Observation) -> VerdictDecision:
    """L33. INCONCLUSIVE when the session kill did not land in the drain with
    the lock held, the recorded regain bound or ``MIGRATING`` was not read,
    or (a profile whose drain timeout ends the drain before the regain bound)
    the exit-79 claim cannot be reached; RED when the worker regained its
    lock, ended with another exit or outside its bound, ``MIGRATING`` came
    earlier than the owner-gone span after the kill or later than the span
    plus the observation slack, the advance did not settle, or the held task
    did not end ``WORKER_CRASHED`` once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.killed_during_drain or obs.kill_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'session not killed during the drain with the lock held')
    if obs.recorded_regain_bound_ms is None or obs.migrating_at is None:
        return _decision(Verdict.INCONCLUSIVE, None, 'recorded regain bound or MIGRATING not read')
    span_s = obs.recorded_regain_bound_ms / 1_000.0 + obs.owner_gone_margin_s
    wait_s = obs.migrating_at - obs.kill_at
    proof = (
        f'pg_terminate_backend of the lock session at {obs.kill_at:.3f} in the drain; '
        f'exit={obs.older_exit_code} after {None if obs.older_exited_at is None else round(obs.older_exited_at - obs.kill_at, 3)}s '
        f'(expected {obs.expected_exit.value}); MIGRATING {wait_s:.3f}s after the kill '
        f'(owner-gone span {span_s:g}s, slack {obs.observation_slack_s:g}s); regained={obs.regained_after_kill}'
    )
    if obs.regained_after_kill:
        return _decision(Verdict.RED, proof, 'older worker regained its lock during the advance')
    if wait_s < span_s:
        return _decision(Verdict.RED, proof, 'MIGRATING before the owner-gone span')
    if wait_s > span_s + obs.observation_slack_s:
        return _decision(Verdict.RED, proof, 'MIGRATING later than the span plus the slack')
    if not obs.upgrade_settled:
        return _decision(Verdict.RED, proof, 'the advance did not settle')
    if obs.held_task is None or not crashed_once(obs.held_task):
        return _decision(Verdict.RED, proof, 'the held task did not end WORKER_CRASHED once')
    match obs.expected_exit:
        case DrainLossExit.LIVENESS_LOST:
            if obs.older_exit_code != LIVENESS_LOCK_LOST_EXIT_CODE or obs.older_exited_at is None:
                return _decision(Verdict.RED, proof, 'older worker did not exit 79')
            since_kill = obs.older_exited_at - obs.kill_at
            lower = obs.regain_bound_s - obs.probe_interval_s - obs.exit_margin_s
            upper = obs.regain_bound_s + obs.exit_margin_s
            if not lower <= since_kill <= upper:
                return _decision(Verdict.RED, proof, 'exit 79 outside the regain bound')
            return _decision(Verdict.GREEN, proof, 'exit 79 within RB; migration after the owner-gone span')
        case DrainLossExit.DRAIN_ENDS_FIRST:
            if obs.older_exit_code != SUPERSEDED_EXIT_CODE:
                return _decision(Verdict.RED, proof, 'older worker did not end superseded at its drain timeout')
            return _decision(
                Verdict.INCONCLUSIVE,
                proof,
                'drain timeout ends the drain before the regain bound; exit 79 not reachable on this profile',
            )
        case _ as unreachable:
            assert_never(unreachable)


# ---- L29: a release that keeps the line ----


@dataclass(frozen=True, slots=True)
class L29Observation:
    setup_error: str | None
    post_fault_error: str | None
    older_worker_count: int
    older_held_before_migration: int
    older_held_after_migration: int
    migration_applied_at: float | None
    newer_took_lock: bool
    older_exits_before_stop: tuple[int | None, ...]
    newer_exit_before_stop: int | None
    stop_exit_codes: tuple[int, ...]
    line_unchanged: bool
    tasks_started_before_migration: int
    tasks_started_after_migration: int
    tasks: tuple[TaskEnd, ...]


def decide_l29_verdict(obs: L29Observation) -> VerdictDecision:
    """L29. INCONCLUSIVE when the older workers did not hold their locks
    before the ``Online`` migration or no task ran on each side of it; RED
    when the build of the same line did not start with its migration
    applied, a worker stopped or failed closed, the line changed, or a task
    did not complete once. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if obs.older_worker_count < 1 or obs.older_held_before_migration < obs.older_worker_count:
        return _decision(Verdict.INCONCLUSIVE, None, 'older workers not live before the migration')
    proof = (
        f'online migration applied at {obs.migration_applied_at} by the same-line build '
        f'(lock={obs.newer_took_lock}); older locks before/after={obs.older_held_before_migration}/'
        f'{obs.older_held_after_migration} of {obs.older_worker_count}; tasks started before/after='
        f'{obs.tasks_started_before_migration}/{obs.tasks_started_after_migration}; '
        f'stop exits={list(obs.stop_exit_codes)}'
    )
    if not obs.newer_took_lock or obs.migration_applied_at is None or obs.newer_exit_before_stop is not None:
        return _decision(Verdict.RED, proof, 'the build of the same line did not start with its migration')
    if obs.tasks_started_before_migration < 1 or obs.tasks_started_after_migration < 1:
        return _decision(Verdict.INCONCLUSIVE, proof, 'load did not run on both sides of the migration')
    if obs.older_held_after_migration < obs.older_worker_count or any(
        code is not None for code in obs.older_exits_before_stop
    ):
        return _decision(Verdict.RED, proof, 'an older worker stopped')
    if any(code != 0 for code in obs.stop_exit_codes):
        return _decision(Verdict.RED, proof, 'a worker did not stop cleanly')
    if not obs.line_unchanged:
        return _decision(Verdict.RED, proof, 'the stored line changed')
    if not all(completed_once(task) for task in obs.tasks):
        return _decision(Verdict.RED, proof, 'a task did not complete once')
    return _decision(Verdict.GREEN, proof, 'same-line release with an Online migration beside live workers')


# ---- L31: workers of a build before the release line ----


@dataclass(frozen=True, slots=True)
class L31Observation:
    setup_error: str | None
    post_fault_error: str | None
    legacy_worker_ids: tuple[str, ...]
    schema_before_line: bool
    probe_before_ok: bool
    upgrade_exit_code: int | None
    upgrade_outcome: str | None
    upgrade_report: str
    migrations_unchanged: bool
    line_table_absent_after: bool
    new_worker_exit: int | None
    new_worker_runtime_s: float | None
    refusal_bound_s: float
    new_worker_took_lock: bool
    probe_after_ok: bool


def decide_l31_verdict(obs: L31Observation) -> VerdictDecision:
    """L31. INCONCLUSIVE when no worker of the build before the line held its
    lock on its own schema, or its fleet did not work before the command;
    RED when the command did not refuse with ``WORKERS_WITHOUT_RELEASE_LINE``
    naming each such worker, anything was migrated, the new worker was not
    refused at once with exit 1, or the old fleet stopped working. Pure."""
    if obs.setup_error is not None:
        return _decision(Verdict.SETUP_FAILED, None, f'setup: {obs.setup_error}')
    if obs.post_fault_error is not None:
        return _decision(Verdict.INCONCLUSIVE, None, f'harness: {obs.post_fault_error}')
    if not obs.legacy_worker_ids or not obs.schema_before_line or not obs.probe_before_ok:
        return _decision(Verdict.INCONCLUSIVE, None, 'no 0.8.2 worker live on a 0.8.2 schema')
    named = all(worker_id in obs.upgrade_report for worker_id in obs.legacy_worker_ids)
    proof = (
        f'0.8.2 workers live={len(obs.legacy_worker_ids)}; upgrade={obs.upgrade_exit_code}/'
        f'{obs.upgrade_outcome} names_all={named}; new worker exit={obs.new_worker_exit} in '
        f'{obs.new_worker_runtime_s}s (bound {obs.refusal_bound_s:g}s)'
    )
    if (
        obs.upgrade_exit_code != UPGRADE_REFUSED_EXIT_CODE
        or obs.upgrade_outcome != OUTCOME_WORKERS_WITHOUT_RELEASE_LINE
        or not named
    ):
        return _decision(Verdict.RED, proof, 'upgrade did not refuse naming the workers without a line')
    if not obs.migrations_unchanged or not obs.line_table_absent_after:
        return _decision(Verdict.RED, proof, 'something was migrated')
    if (
        obs.new_worker_exit != NOT_YET_ADVANCED_EXIT_CODE
        or obs.new_worker_runtime_s is None
        or obs.new_worker_runtime_s > obs.refusal_bound_s
        or obs.new_worker_took_lock
    ):
        return _decision(Verdict.RED, proof, 'new worker not refused at once with exit 1')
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
