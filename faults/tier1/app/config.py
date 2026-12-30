"""Configuration and timing profiles for the Tier 1 fault harness.

Two timing profiles are supported via ``FAULT_PROFILE``:

- ``fast``: short worker times, so that the Tier 1 rows run in a few minutes on CI. It changes
  settings of the worker only, no product code.
- ``default-bounds``: worker times of the length that a deployment uses.

The times that follow from the settings are those of the worker of today: it beats, it stops itself
after a silence, and a peer declares it dead after its death span
(``core/model/src/core/worker_liveness.rs``).
"""

from __future__ import annotations

import os
import urllib.parse
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal

import perennial

from faults.tier1.app.core_durations import CoreDuration, core_duration_ms

ProfileName = Literal['fast', 'default-bounds']

DEFAULT_DB_URL: Final = (
    'postgresql://perennial:perennial@postgres:5432/perennial_faults?application_name=fault_default'
)
# core/db/src/db/url.rs DEFAULT_CONNECT_TIMEOUT.
DEFAULT_CONNECT_TIMEOUT_MS: Final = 10_000
# The waits between two sends of one end: END_RESEND_FIRST_WAIT and END_RESEND_LONGEST_WAIT of
# core/durable/src/durable/inline_step.rs, in `wait_after` of core/worker/src/worker/end_write_span.rs.
# Pinned against the core in faults/tier1/tests_unit/test_rubric_and_invariants.py.
END_SEND_FIRST_WAIT_MS: Final = 500
END_SEND_LONGEST_WAIT_MS: Final = 5_000
# START_RETRY_FIRST_WAIT, START_RETRY_LONGEST_WAIT and 1 + START_RETRY_JITTER_SHARE of core/worker/src/worker/backoff.rs: the
# delay of attempt n is min(longest, first * 2^(n-1)) with jitter up to the factor.
# Pinned against the core in faults/tier1/tests_unit/test_claim_link.py.
CLAIM_RETRY_INITIAL_MS: Final = 500
CLAIM_RETRY_MAX_MS: Final = 30_000
CLAIM_RETRY_JITTER_MAX_FACTOR: Final = 1.25
# Parts of the stop of a worker (`ProfileTiming.worker_stop_bound_ms`). The parts below are pinned against the core in
# faults/tier1/tests_unit/test_rubric_and_invariants.py; the others are read from the core (core_durations.py).
# core/db/src/db/statement.rs CANCEL_REQUEST_BOUND and CANCEL_GRACE.
CANCEL_REQUEST_BOUND_MS: Final = 5_000
CANCEL_GRACE_MS: Final = 5_000
WORST_END_AFTER_DEADLINE_MS: Final = CANCEL_REQUEST_BOUND_MS + CANCEL_GRACE_MS
# Mirrors CALLER_WORK_BOUND of core/store/src/broker/pools.rs: the time of one unit of work for a caller
# (a send, a start, a read). `acquire_timeout` bounds only its wait for a connection, and it
# makes this time longer when it is longer itself.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
CALLER_WORK_BOUND_MS: Final = 30_000
# core/worker/src/worker/executor/supervisor/channel.rs CHILD_STOP_TIMEOUT.
CHILD_STOP_TIMEOUT_MS: Final = 10_000
# Child crash detection bounds mirroring core/worker/src/worker/executor/supervisor/exit_watch.rs
# (POLLED_EXIT_INTERVAL) and channel.rs (CHANNEL_LOST_GRACE, DRAIN_DEADLINE).
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
CHILD_POLLED_EXIT_INTERVAL_MS: Final = 50
CHILD_CHANNEL_LOST_GRACE_MS: Final = 200
CHILD_DRAIN_DEADLINE_MS: Final = 5_000
CHILD_CRASH_DETECT_BOUND_MS: Final = (
    CHILD_POLLED_EXIT_INTERVAL_MS + CHILD_CHANNEL_LOST_GRACE_MS + CHILD_DRAIN_DEADLINE_MS
)
# core/worker/src/worker/finalize_batch.rs FINALIZE_BATCH_CLOSE_TIMEOUT.
FINALIZE_BATCH_CLOSE_TIMEOUT_MS: Final = WORST_END_AFTER_DEADLINE_MS
# core/worker/src/worker/executor/handler_child/mod.rs HANDLER_STOP_FLUSH and STOP_KILL_WAITS.
HANDLER_STOP_FLUSH_MS: Final = 2_000
HANDLER_STOP_KILL_WAITS: Final = 2
# core/worker/src/worker/liveness.rs SELF_STOPPED_BY_LIVENESS_EXIT_CODE.
LIVENESS_LOCK_LOST_EXIT_CODE: Final = 5
# core/worker/src/worker/executor/protocol/exit_codes.rs RUN_LEASE_ENDED_EXIT_CODE.
RUN_LEASE_ENDED_EXIT_CODE: Final = 83
ACCEPTED_PG_SCHEMES: Final[frozenset[str]] = frozenset({'postgresql', 'postgres'})
WEB_POOL_TIMEOUT_FAST_S: Final = 5
WEB_POOL_TIMEOUT_DEFAULT_S: Final = 30
# Runner-beat retry and fail-closed divisor bounds mirroring core/src
# (core/model/src/core/config/recovery.rs, core/worker/src/worker/runner_beats.rs,
# core/worker/src/worker/executor/protocol/exit_codes.rs).
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
FAIL_CLOSED_WINDOW_DIVISOR: Final = 2
RUNNER_BEAT_LANDING_ALLOWANCE_MS: Final = 2_000
BEAT_RETRY_FIRST_DELAY_MS: Final = 250
BEAT_RETRY_MAX_DELAY_MS: Final = 5_000
FAIL_CLOSED_KILL_MARGIN_MS: Final = 500
# Child run-lease watch bounds mirroring core/worker/src/worker/executor/child_host/run_lease.rs.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
RUN_LEASE_WATCH_TICK_MS: Final = 100
RUN_LEASE_END_LOG_BOUND_MS: Final = 100
# Finalize batcher and worker pool sizing bounds mirroring core/worker/src/worker/finalize_batch.rs,
# core/worker/src/worker/reconnect_flush.rs, core/model/src/core/config/child_sizing.rs, core/db/src/db/pool.rs
# and core/worker/src/worker/runner_beats.rs (the runner heartbeat pool on the main URL).
# Pinned against core/src in faults/tier2/tests_unit/test_l49_failover_under_load_verdicts.py.
FUSED_BATCH_MAX_ROWS: Final = 64
FUSED_BATCH_MAX_BYTES: Final = 8 * 1024 * 1024
RECONNECT_JITTER_MS: Final = 5_000
FINALIZE_BATCH_FLUSHERS: Final = 2
PARENT_POOL_CLAIM_CONNECTIONS: Final = 1
WORKER_RESERVED_CONNECTIONS: Final = 2
SHARED_ASYNC_SEATS_PER_POOL_CONNECTION: Final = 10
POOL_CONNECTIONS_FLOOR: Final = 2
SHARED_ASYNC_POOL_CONNECTIONS_CAP: Final = 40
RUNNER_HEARTBEAT_POOL_CONNECTIONS: Final = 1


def end_send_wait_s(failed_sends: int) -> float:
    """Wait in seconds after the ``failed_sends``-th failed send of one end (first is 1). Pure.

    Mirrors ``wait_after`` in ``core/worker/src/worker/end_write_span.rs``: the first wait doubled per
    earlier failed send, at most ``END_SEND_LONGEST_WAIT_MS``.
    """
    if failed_sends < 1:
        raise ValueError(f'failed_sends must be >= 1, got {failed_sends}')
    doubled_ms = END_SEND_FIRST_WAIT_MS * (2 ** (failed_sends - 1))
    return min(doubled_ms, END_SEND_LONGEST_WAIT_MS) / 1000.0


def shared_async_pool_connections(seats: int) -> int:
    """Pool size that a shared async child with ``seats`` seats derives. Pure.

    Mirrors ``SHARED_ASYNC_POOL_RULE`` in ``core/model/src/core/config/child_sizing.rs``: the seats
    divided by ``SHARED_ASYNC_SEATS_PER_POOL_CONNECTION`` rounded up, at least
    ``POOL_CONNECTIONS_FLOOR`` and at most ``SHARED_ASYNC_POOL_CONNECTIONS_CAP``.
    """
    if seats < 1:
        raise ValueError(f'seats must be >= 1, got {seats}')
    per_seats = -(-seats // SHARED_ASYNC_SEATS_PER_POOL_CONNECTION)
    return min(max(per_seats, POOL_CONNECTIONS_FLOOR), SHARED_ASYNC_POOL_CONNECTIONS_CAP)


def finalize_flusher_bound(parent_pool_connections: int) -> int:
    """Flusher bound of a worker whose parent pool has ``parent_pool_connections`` connections. Pure.

    Mirrors ``FlusherBound::of_worker_pool`` in ``core/worker/src/worker/finalize_batch.rs``: the batch
    limit of the worker pool (the pool less ``WORKER_RESERVED_CONNECTIONS``, ``core/db/src/db/pool.rs``)
    less ``PARENT_POOL_CLAIM_CONNECTIONS``.
    """
    bound = parent_pool_connections - WORKER_RESERVED_CONNECTIONS - PARENT_POOL_CLAIM_CONNECTIONS
    if bound < 1:
        raise ValueError(
            f'parent pool of {parent_pool_connections} connections leaves no flusher connection',
        )
    return bound


@dataclass(frozen=True, slots=True)
class ProfileTiming:
    """Resolved timing bounds derived from the active ``FAULT_PROFILE``."""

    name: ProfileName
    runner_heartbeat_interval_ms: int
    claimer_heartbeat_interval_ms: int
    running_stale_threshold_ms: int
    finalizing_stale_threshold_ms: int
    claimed_stale_threshold_ms: int
    check_interval_ms: int
    crashed_worker_recovery_grace_ms: int
    worker_state_snapshot_interval_ms: int
    claim_lease_ms: int | None
    max_claim_renew_age_ms: int
    notify_poll_interval_ms: int
    held_results_budget_mib: int
    connect_timeout_s: int | None
    drain_timeout_s: int
    workflow_recovery_failure_limit: int

    @property
    def survivable_outage_s(self) -> float:
        """The outage in seconds that a worker lives through in every case: ``self_stop_after - beat_interval``.

        A worker stops itself ``self_stop_after`` after the send of its last committed beat, and that beat can be one
        beat interval older than the outage.
        """
        return self.self_stop_after_s - self.runner_heartbeat_s

    @property
    def self_stop_after_ms(self) -> int:
        """Worker self-stop bound ``T_self`` in ms (``_worker_profile``)."""
        return self.running_stale_threshold_ms // FAIL_CLOSED_WINDOW_DIVISOR

    @property
    def self_stop_after_s(self) -> float:
        """Worker self-stop bound ``T_self`` in seconds."""
        return self.self_stop_after_ms / 1000.0

    @property
    def liveness_margin_s(self) -> float:
        """Worker liveness margin in seconds (``_worker_profile``)."""
        return self.crashed_worker_recovery_grace_s

    @property
    def death_span_ms(self) -> int:
        """Peer worker death span ``T_dead = T_self + T_beat + T_kill + T_margin`` in ms.

        Mirrors ``death_span`` of core/model/src/core/worker_liveness.rs.
        """
        return (
            self.self_stop_after_ms
            + self.runner_heartbeat_interval_ms
            + core_duration_ms(CoreDuration.CHILD_KILL_WAIT)
            + self.crashed_worker_recovery_grace_ms
        )

    @property
    def death_span_s(self) -> float:
        """Peer worker death span ``T_dead`` in seconds."""
        return self.death_span_ms / 1000.0

    @property
    def settle_span_ms(self) -> int:
        """Span from the declared death to the end of the running attempts, ``T_beat + T_kill``, in ms.

        Mirrors ``settle_span`` of core/model/src/core/worker_liveness.rs.
        """
        return self.runner_heartbeat_interval_ms + core_duration_ms(CoreDuration.CHILD_KILL_WAIT)

    @property
    def lost_attempt_end_span_s(self) -> float:
        """Span from the last beat of a dead worker to the end of its running attempts, in seconds."""
        return (self.death_span_ms + self.settle_span_ms) / 1000.0

    @property
    def recovery_tick_s(self) -> float:
        """Recovery and death-watch wake interval: min(check interval, beat interval)."""
        return min(self.check_interval_s, self.runner_heartbeat_s)

    @property
    def fail_closed_window_s(self) -> float:
        """``running_stale_threshold_ms / FAIL_CLOSED_WINDOW_DIVISOR`` (``recovery.rs``)."""
        return (self.running_stale_threshold_ms / FAIL_CLOSED_WINDOW_DIVISOR) / 1000.0

    @property
    def running_stale_s(self) -> float:
        return self.running_stale_threshold_ms / 1000.0

    @property
    def finalizing_stale_s(self) -> float:
        return self.finalizing_stale_threshold_ms / 1000.0

    @property
    def claimed_stale_s(self) -> float:
        return self.claimed_stale_threshold_ms / 1000.0

    @property
    def effective_claim_lease_s(self) -> float:
        return (self.claim_lease_ms if self.claim_lease_ms is not None else 60_000) / 1000.0

    @property
    def max_claim_renew_age_s(self) -> float:
        return self.max_claim_renew_age_ms / 1000.0

    @property
    def runner_heartbeat_s(self) -> float:
        return self.runner_heartbeat_interval_ms / 1000.0

    @property
    def check_interval_s(self) -> float:
        return self.check_interval_ms / 1000.0

    @property
    def crashed_worker_recovery_grace_s(self) -> float:
        return self.crashed_worker_recovery_grace_ms / 1000.0

    @property
    def effective_connect_timeout_ms(self) -> int:
        """Single-host session connect timeout in ms (defaults to 10 s in core/db/src/db/url.rs)."""
        return (
            self.connect_timeout_s * 1_000
            if self.connect_timeout_s is not None
            else DEFAULT_CONNECT_TIMEOUT_MS
        )

    @property
    def effective_connect_timeout_s(self) -> float:
        """Single-host session connect timeout in seconds."""
        return self.effective_connect_timeout_ms / 1000.0

    @property
    def held_span_ms(self) -> int:
        """The longest hold of an end in its worker, in ms: ``self_stop_after`` (core/worker/src/worker/end_write_span.rs)."""
        return self.self_stop_after_ms

    @property
    def held_span_s(self) -> float:
        """The longest hold of an end in its worker, in seconds."""
        return self.held_span_ms / 1000.0

    @property
    def worker_stop_bound_ms(self) -> int:
        """The longest graceful stop of a worker of this profile, in ms.

        Mirrors ``stop_grace`` of core/worker/src/worker/from_manifest/stop_grace.rs, the sum that a worker logs at its
        boot: the same steps in the same order.
        """
        child_kill_wait_ms = core_duration_ms(CoreDuration.CHILD_KILL_WAIT)
        # POOL_STOP_AFTER_DRAIN_DEADLINE of core/worker/src/worker/executor/slots/pool.rs: two waits for killed children.
        pool_stop_after_drain_ms = child_kill_wait_ms * 2
        one_database_step_ms = self.runner_heartbeat_interval_ms + WORST_END_AFTER_DEADLINE_MS
        handler_stop_ms = HANDLER_STOP_FLUSH_MS + CHILD_STOP_TIMEOUT_MS + child_kill_wait_ms * HANDLER_STOP_KILL_WAITS
        return (
            one_database_step_ms
            + self.drain_timeout_s * 1_000
            + pool_stop_after_drain_ms
            + self.self_stop_after_ms
            + FINALIZE_BATCH_CLOSE_TIMEOUT_MS
            + handler_stop_ms
            + core_duration_ms(CoreDuration.SPAWNER_STOP)
            + one_database_step_ms
            + core_duration_ms(CoreDuration.CLOSE_WRITE)
            + core_duration_ms(CoreDuration.CLOSE_NOTICE_DRAIN)
        )

    @property
    def worker_stop_bound_s(self) -> float:
        """The longest graceful stop of a worker of this profile, in seconds."""
        return self.worker_stop_bound_ms / 1000.0

    def liveness_bounds_note(self) -> str:
        """The times of the worker liveness of this profile, for the report. Pure after the first read of the core."""
        return (
            f'Profile {self.name}: a worker beats every {self.runner_heartbeat_s:g}s, stops itself with exit code '
            f'{LIVENESS_LOCK_LOST_EXIT_CODE} after {self.self_stop_after_s:g}s without a committed beat, and is dead for a '
            f'peer after death_span={self.death_span_s:g}s; its begun attempts end '
            f'settle_span={self.settle_span_ms / 1_000:g}s later.'
        )


FAST_TIMING: Final = ProfileTiming(
    name='fast',
    runner_heartbeat_interval_ms=1_000,
    claimer_heartbeat_interval_ms=1_000,
    # self_stop_after is the half: 25 s.
    running_stale_threshold_ms=50_000,
    finalizing_stale_threshold_ms=30_000,
    claimed_stale_threshold_ms=4_000,
    check_interval_ms=1_000,
    crashed_worker_recovery_grace_ms=1_000,
    worker_state_snapshot_interval_ms=1_000,
    claim_lease_ms=4_000,
    max_claim_renew_age_ms=6_000,
    notify_poll_interval_ms=1_000,
    held_results_budget_mib=32,
    connect_timeout_s=1,
    drain_timeout_s=10,
    workflow_recovery_failure_limit=25,
)

DEFAULT_BOUNDS_TIMING: Final = ProfileTiming(
    name='default-bounds',
    runner_heartbeat_interval_ms=30_000,
    claimer_heartbeat_interval_ms=30_000,
    running_stale_threshold_ms=300_000,
    finalizing_stale_threshold_ms=300_000,
    claimed_stale_threshold_ms=120_000,
    check_interval_ms=30_000,
    crashed_worker_recovery_grace_ms=10_000,
    worker_state_snapshot_interval_ms=30_000,
    claim_lease_ms=None,
    max_claim_renew_age_ms=180_000,
    notify_poll_interval_ms=5_000,
    held_results_budget_mib=256,
    connect_timeout_s=None,
    drain_timeout_s=300,
    workflow_recovery_failure_limit=25,
)


def load_profile_timing(profile_name: str | None = None) -> ProfileTiming:
    """Resolve ``ProfileTiming`` from ``profile_name`` or ``FAULT_PROFILE``."""
    raw = (profile_name or os.environ.get('FAULT_PROFILE', 'fast')).strip().lower()
    if raw == 'fast':
        return FAST_TIMING
    if raw == 'default-bounds':
        return DEFAULT_BOUNDS_TIMING
    raise ValueError(f'Unknown FAULT_PROFILE={raw!r}; expected "fast" or "default-bounds"')


WORKER_ISOLATED_COUNT: Final = 4
WORKER_SHARED_ASYNC_COUNT: Final = 1
# FUSED_BATCH_MAX_ROWS rows plus one single SHARED_ASYNC task (L1-lock).
WORKER_SHARED_ASYNC_SEATS: Final = FUSED_BATCH_MAX_ROWS + 1
WORKER_SHARED_THREAD_COUNT: Final = 1
WORKER_SHARED_THREAD_SEATS: Final = 4
REAPER_ISOLATED_COUNT: Final = 2
REAPER_SHARED_ASYNC_COUNT: Final = 1
REAPER_SHARED_ASYNC_SEATS: Final = 4
REAPER_SHARED_THREAD_COUNT: Final = 1
REAPER_SHARED_THREAD_SEATS: Final = 4


def with_connect_timeout(url: str, seconds: int | None) -> str:
    """``url`` with ``connect_timeout=seconds`` when the profile sets one and
    the URL has none. Pure."""
    if seconds is None or 'connect_timeout=' in url:
        return url
    separator = '&' if '?' in url else '?'
    return f'{url}{separator}connect_timeout={seconds}'


def resolve_effective_session_url(
    timing: ProfileTiming,
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
) -> str:
    """Resolve the session URL a worker/runner uses for ``timing`` (including ``connect_timeout``)."""
    raw_db = db_url if db_url is not None else os.environ.get('FAULT_DB_URL', DEFAULT_DB_URL)
    raw_session = (
        session_db_url
        if session_db_url is not None
        else os.environ.get('FAULT_SESSION_DB_URL', '')
    )
    chosen = raw_session if raw_session else raw_db
    return with_connect_timeout(chosen, timing.connect_timeout_s)


def validate_session_url_for_profile(
    url: str,
    timing: ProfileTiming,
    *,
    source: str = 'session_url',
) -> None:
    """Validate that ``url`` has exactly one host and matches ``timing.connect_timeout_s``.

    The rows wait for a reconnect of one host (``effective_connect_timeout_s``), while core multiplies
    ``connect_timeout`` by the URL's host count. Raising ``ValueError`` at startup fails the row with
    ``SETUP_FAILED``, not with a wait that is too short.
    """
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ACCEPTED_PG_SCHEMES:
        raise ValueError(
            f'{source} (profile={timing.name!r}) must use postgresql:// or postgres:// scheme, '
            f'got {parsed.scheme!r}',
        )

    authority_hostspec = parsed.netloc.rsplit('@', 1)[-1]
    query_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)

    query_host_params = [v for k, v in query_pairs if k == 'host']
    if len(query_host_params) > 1:
        raise ValueError(
            f'{source} (profile={timing.name!r}) repeats the query parameter "host"',
        )
    if authority_hostspec and query_host_params:
        raise ValueError(
            f'{source} (profile={timing.name!r}) sets hosts in both authority and query "host"',
        )

    raw_hosts = authority_hostspec if authority_hostspec else (
        query_host_params[0] if query_host_params else ''
    )
    if not raw_hosts:
        raise ValueError(
            f'{source} (profile={timing.name!r}) names no host; expected exactly 1 host',
        )
    host_entries = raw_hosts.split(',')
    if len(host_entries) != 1 or not host_entries[0].strip():
        raise ValueError(
            f'{source} (profile={timing.name!r}) lists {len(host_entries)} hosts; '
            'Tier 1 profile bounds assume exactly 1 host (core scales by connect_timeout x host_count)',
        )
    entry = host_entries[0]
    if entry.startswith('['):
        if ']' not in entry or entry[1:entry.index(']')].strip() == '':
            raise ValueError(
                f'{source} (profile={timing.name!r}) has a malformed IPv6 host entry',
            )
    else:
        host_only = entry.split(':', 1)[0]
        if not host_only.strip():
            raise ValueError(
                f'{source} (profile={timing.name!r}) has an empty host entry',
            )

    ct_values = [v for k, v in query_pairs if k == 'connect_timeout']
    if len(ct_values) > 1:
        raise ValueError(
            f'{source} (profile={timing.name!r}) repeats the query parameter "connect_timeout"',
        )
    if timing.connect_timeout_s is None:
        if ct_values:
            raise ValueError(
                f'{source} (profile={timing.name!r}) sets connect_timeout={ct_values[0]!r}; '
                'expected connect_timeout to be absent so core default (10s) applies',
            )
        return

    if not ct_values:
        raise ValueError(
            f'{source} (profile={timing.name!r}) omits connect_timeout; '
            f'expected connect_timeout={timing.connect_timeout_s}',
        )
    ct_raw = ct_values[0]
    if not (ct_raw.isascii() and ct_raw.isdigit()) or int(ct_raw) != timing.connect_timeout_s:
        raise ValueError(
            f'{source} (profile={timing.name!r}) has connect_timeout={ct_raw!r}; '
            f'expected connect_timeout={timing.connect_timeout_s}',
        )


@dataclass(frozen=True, slots=True)
class Tier1RecoveryConfig:
    """Recovery values that the harness reads from the active profile."""

    workflow_recovery_failure_limit: int


@dataclass(frozen=True, slots=True)
class Tier1AppConfig:
    """The redesigned public configuration for one Tier 1 fault process."""

    timing: ProfileTiming
    database: perennial.Database
    worker_profiles: dict[str, perennial.Worker]
    recovery: Tier1RecoveryConfig
    telemetry: perennial.Telemetry

    @property
    def worker(self) -> perennial.Worker:
        return self.worker_profiles['fault-worker']

    @property
    def reaper(self) -> perennial.Worker:
        return self.worker_profiles['fault-reaper']


def _worker_profile(
    name: str,
    timing: ProfileTiming,
    *,
    isolated_count: int,
    shared_async_count: int,
    shared_async_seats: int,
    shared_thread_count: int,
    shared_thread_seats: int,
) -> perennial.Worker:
    """Build one redesigned worker profile for ``name`` from the timing values."""
    claim_lease_ms = timing.claim_lease_ms if timing.claim_lease_ms is not None else 60_000
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=isolated_count),
        shared_async=perennial.SharedAsyncProcesses(
            count=shared_async_count,
            seats_per_process=shared_async_seats,
            max_drain_time=timedelta(seconds=timing.drain_timeout_s),
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=shared_thread_count,
            seats_per_process=shared_thread_seats,
            max_drain_time=timedelta(seconds=timing.drain_timeout_s),
        ),
        workflows=perennial.WorkflowPolicy(
            wake_up_crash_limit=timing.workflow_recovery_failure_limit,
        ),
        claim_lease=timedelta(milliseconds=claim_lease_ms),
        beat_interval=timedelta(milliseconds=timing.runner_heartbeat_interval_ms),
        self_stop_after=timedelta(milliseconds=timing.running_stale_threshold_ms // FAIL_CLOSED_WINDOW_DIVISOR),
        liveness_margin=timedelta(milliseconds=timing.crashed_worker_recovery_grace_ms),
        shutdown_wait_limit=timedelta(seconds=timing.drain_timeout_s),
    )


def fault_worker_profiles(
    timing: ProfileTiming,
) -> dict[str, perennial.Worker]:
    """Worker profiles used by the ``worker`` and ``reaper`` containers."""
    return {
        'fault-worker': _worker_profile(
            'fault-worker',
            timing,
            isolated_count=WORKER_ISOLATED_COUNT,
            shared_async_count=WORKER_SHARED_ASYNC_COUNT,
            shared_async_seats=WORKER_SHARED_ASYNC_SEATS,
            shared_thread_count=WORKER_SHARED_THREAD_COUNT,
            shared_thread_seats=WORKER_SHARED_THREAD_SEATS,
        ),
        'fault-reaper': _worker_profile(
            'fault-reaper',
            timing,
            isolated_count=REAPER_ISOLATED_COUNT,
            shared_async_count=REAPER_SHARED_ASYNC_COUNT,
            shared_async_seats=REAPER_SHARED_ASYNC_SEATS,
            shared_thread_count=REAPER_SHARED_THREAD_COUNT,
            shared_thread_seats=REAPER_SHARED_THREAD_SEATS,
        ),
    }


def resolve_web_pool_timeout_s(timing: ProfileTiming) -> int:
    """Resolve the monitoring web pool timeout under ``timing``. Pure."""
    return WEB_POOL_TIMEOUT_DEFAULT_S if timing.name == 'default-bounds' else WEB_POOL_TIMEOUT_FAST_S


def _metrics_port() -> int | None:
    raw = os.environ.get('FAULT_METRICS_PORT', '').strip()
    return int(raw) if raw else None


def build_app_config(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    profile_name: str | None = None,
    pgbouncer_transaction_mode: bool = False,
    pool_pre_ping: bool = True,
    pool_size: int = 5,
    max_overflow: int = 5,
    pool_timeout_seconds: int | None = None,
    app_databases: dict[str, object] | None = None,
    retain_rerun_input_default: bool = False,
) -> Tier1AppConfig:
    """Build the redesigned Tier 1 harness configuration from ``FAULT_PROFILE``."""
    _ = (
        pgbouncer_transaction_mode,
        pool_pre_ping,
        max_overflow,
        pool_timeout_seconds,
        app_databases,
        retain_rerun_input_default,
    )
    timing = load_profile_timing(profile_name)
    resolved_db_url = with_connect_timeout(
        db_url or os.environ.get('FAULT_DB_URL', DEFAULT_DB_URL),
        timing.connect_timeout_s,
    )
    raw_session = (
        session_db_url
        if session_db_url is not None
        else os.environ.get('FAULT_SESSION_DB_URL', '')
    )
    resolved_session_url = with_connect_timeout(raw_session, timing.connect_timeout_s) if raw_session else ''
    database = perennial.Database(
        url=resolved_db_url,
        pool_size=pool_size,
        pooler_session_url=resolved_session_url or None,
    )
    profiles = fault_worker_profiles(timing)
    metrics = _metrics_port()
    telemetry = perennial.Telemetry(
        logs=perennial.LogFormat.TEXT,
        metrics=None if metrics is None else perennial.MetricsEndpoint(port=metrics),
    )
    return Tier1AppConfig(
        timing=timing,
        database=database,
        worker_profiles=profiles,
        recovery=Tier1RecoveryConfig(
            workflow_recovery_failure_limit=timing.workflow_recovery_failure_limit,
        ),
        telemetry=telemetry,
    )
