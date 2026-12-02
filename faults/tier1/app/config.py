"""Configuration and timing profiles for the Tier 1 fault harness.

Two timing profiles are supported via ``FAULT_PROFILE``:

- ``fast``: short ``RecoveryConfig`` thresholds so all 10 Tier 1 rows run in a
  few minutes on CI, with ``tolerate`` 8 s and a 32 MiB budget. The regain
  bound of a worker follows the declared tolerance; ``fast`` does not alter
  product code.
- ``default-bounds``: production ``v0.8.2`` defaults, with ``tolerate`` 60 s
  and a 256 MiB budget.
"""

from __future__ import annotations

import math
import os
import urllib.parse
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal

from pydantic import SecretStr

from horsies import (
    AppConfig,
    AppDatabase,
    ByteSize,
    ChildPreload,
    IsolatedChildren,
    IsolatedRecycle,
    NoTaskLimit,
    OutageTolerance,
    OutageToleranceSetting,
    PostgresConfig,
    RecoveryConfig,
    SessionDatabaseSameAsDatabaseUrl,
    SessionDatabaseSeparate,
    SharedAsyncChildren,
    SharedRecycle,
    SharedThreadChildren,
    WorkerProfile,
    WorkerResilienceConfig,
)

ProfileName = Literal['fast', 'default-bounds']

DEFAULT_DB_URL: Final = (
    'postgresql://horsies:horsies@postgres:5432/horsies_faults?application_name=fault_default'
)
# Mirror core/src/worker/liveness.rs, ride_through.rs, core/src/db/listener.rs, and url.rs.
# Guarded against drift by core::worker::liveness::ride_through::tests::
# tier1_fault_harness_profiles_match_core_bounds.
LIVENESS_PROBE_INTERVAL_MS: Final = 5_000
SESSION_CONNECTS_PER_REGAIN: Final = 2
DEFAULT_CONNECT_TIMEOUT_MS: Final = 10_000
SESSION_LOCK_RECONNECT_LIMIT_MS: Final = 5_000
SESSION_LOCK_STATEMENT_BOUND_MS: Final = 5_000
OWNER_GONE_MARGIN_MS: Final = 15_000
# End-send schedule mirroring core/src/worker/end_write_span.rs (`wait_after`) and the
# phase-2 retry delay mirroring core/src/worker/execution.rs (`phase_retry_delay`).
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
END_SEND_FIRST_WAIT_MS: Final = 500
END_SEND_LONGEST_WAIT_MS: Final = LIVENESS_PROBE_INTERVAL_MS
PHASE2_RETRY_BASE_DELAY_S: Final = 0.5
PHASE2_RETRY_MAX_DELAY_S: Final = 15.0
# Claim-pass retry schedule mirroring core/src/core/config/resilience.rs (`Default` of
# `WorkerResilienceConfig`) and core/src/worker/backoff.rs (`RetryBackoff`: the delay of attempt n is
# min(max, initial * 2^(n-1)) with jitter up to the factor below). The fault app keeps these defaults.
# Pinned against core/src in faults/tier1/tests_unit/test_claim_link.py.
CLAIM_RETRY_INITIAL_MS: Final = 500
CLAIM_RETRY_MAX_MS: Final = 30_000
CLAIM_RETRY_JITTER_MAX_FACTOR: Final = 1.25
# Worker stop bounds mirroring core/src/worker/stop_bounds.rs and its referenced modules.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
CANCEL_REQUEST_BOUND_MS: Final = 5_000
CANCEL_GRACE_MS: Final = 5_000
WORST_END_AFTER_DEADLINE_MS: Final = CANCEL_REQUEST_BOUND_MS + CANCEL_GRACE_MS
# Child finalizing marker bounds mirroring core/src/broker/child_writes.rs.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
FINALIZING_MARKER_BOUND_MS: Final = 10_000
FINALIZING_MARKER_END_MS: Final = FINALIZING_MARKER_BOUND_MS + WORST_END_AFTER_DEADLINE_MS
FINALIZING_MARKER_END_S: Final = FINALIZING_MARKER_END_MS / 1_000.0
CHILD_KILL_WAIT_MS: Final = 30_000
CHILD_STOP_TIMEOUT_MS: Final = 10_000
# Child crash detection bounds mirroring core/src/worker/executor/supervisor/{exit_watch,channel}.rs.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
CHILD_POLLED_EXIT_INTERVAL_MS: Final = 50
CHILD_CHANNEL_LOST_GRACE_MS: Final = 200
CHILD_DRAIN_DEADLINE_MS: Final = 5_000
CHILD_CRASH_DETECT_BOUND_MS: Final = (
    CHILD_POLLED_EXIT_INTERVAL_MS + CHILD_CHANNEL_LOST_GRACE_MS + CHILD_DRAIN_DEADLINE_MS
)
POOL_STOP_AFTER_DRAIN_DEADLINE_MS: Final = CHILD_KILL_WAIT_MS * 2
FINALIZE_BATCH_CLOSE_TIMEOUT_MS: Final = WORST_END_AFTER_DEADLINE_MS
HANDLER_STOP_FLUSH_MS: Final = 2_000
HANDLER_STOP_KILL_WAITS: Final = 2
HANDLER_STOP_BOUND_MS: Final = (
    HANDLER_STOP_FLUSH_MS
    + CHILD_STOP_TIMEOUT_MS
    + CHILD_KILL_WAIT_MS * HANDLER_STOP_KILL_WAITS
)
BEAT_WATCH_INTERVAL_MS: Final = 250
LIVENESS_WATCH_INTERVAL_MS: Final = 250
STOP_STEPS_AFTER_BATCHER_CLOSE_MS: Final = (
    HANDLER_STOP_BOUND_MS
    + BEAT_WATCH_INTERVAL_MS
    + LIVENESS_WATCH_INTERVAL_MS
    + SESSION_LOCK_STATEMENT_BOUND_MS
)
SPAWNER_STOP_WAIT_MS: Final = CHILD_KILL_WAIT_MS
MAX_SETTLED_CLAIMS: Final = 1_000
MAX_RELEASED_CLAIMS: Final = 1_000
RECOVERY_BATCH_LIMIT: Final = 10_000
LIVENESS_LOCK_LOST_EXIT_CODE: Final = 79
RUN_LEASE_ENDED_EXIT_CODE: Final = 83
ACCEPTED_PG_SCHEMES: Final[frozenset[str]] = frozenset({'postgresql', 'postgres'})
WEB_POOL_TIMEOUT_FAST_S: Final = 5
WEB_POOL_TIMEOUT_DEFAULT_S: Final = 30
# Runner-beat retry, fail-closed divisor, and migration-locking bounds mirroring core/src
# (core/src/core/config/recovery.rs, core/src/worker/runner_beats.rs,
# core/src/worker/executor/protocol/exit_codes.rs, core/src/broker/migrations.rs).
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
FAIL_CLOSED_WINDOW_DIVISOR: Final = 2
RUNNER_BEAT_LANDING_ALLOWANCE_MS: Final = 2_000
BEAT_RETRY_FIRST_DELAY_MS: Final = 250
BEAT_RETRY_MAX_DELAY_MS: Final = 5_000
FAIL_CLOSED_KILL_MARGIN_MS: Final = 500
# Child run-lease watch bounds mirroring core/src/worker/executor/child_host/run_lease.rs.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
RUN_LEASE_WATCH_TICK_MS: Final = 100
RUN_LEASE_END_LOG_BOUND_MS: Final = 100
MIGRATION_INSTALL_MAX_ATTEMPTS: Final = 5
MIGRATION_LOCK_WAIT_FLOOR_MS: Final = 1
MIGRATION_ONLINE_LOCK_VERSION: Final = 1014
# Mirror core/src/broker/migrations.rs::run_again_backoff:
#   50 ms + rand(0..=200 ms) * 2^(attempt - 1) for attempt = 1..(INSTALL_MAX_ATTEMPTS - 1).
MIGRATION_RETRY_BASE_BACKOFF_MS: Final = 50
MIGRATION_RETRY_JITTER_MAX_MS: Final = 200
_MIGRATION_BACKOFF_PAUSES: Final = MIGRATION_INSTALL_MAX_ATTEMPTS - 1
_MIGRATION_BACKOFF_SCALE_SUM: Final = sum(1 << (attempt - 1) for attempt in range(1, MIGRATION_INSTALL_MAX_ATTEMPTS))
MIGRATION_EXHAUSTED_MIN_BACKOFF_S: Final = (
    _MIGRATION_BACKOFF_PAUSES * MIGRATION_RETRY_BASE_BACKOFF_MS
) / 1_000.0
MIGRATION_EXHAUSTED_MAX_BACKOFF_S: Final = (
    _MIGRATION_BACKOFF_PAUSES * MIGRATION_RETRY_BASE_BACKOFF_MS
    + _MIGRATION_BACKOFF_SCALE_SUM * MIGRATION_RETRY_JITTER_MAX_MS
) / 1_000.0
# Lost-claim read bounds mirroring core/src/broker/run_claim_states.rs.
# Pinned against core/src in faults/tier1/tests_unit/test_rubric_and_invariants.py.
RUN_CLAIM_STATES_CHECKOUT_WAIT_MS: Final = 2_000
RUN_CLAIM_STATES_STATEMENT_BOUND_MS: Final = 5_000
# L18 two-worker peer-threshold settings (peer has shorter running_stale_threshold_ms than owner).
L18_OWNER_RUNNING_STALE_FAST_MS: Final = 120_000
L18_OWNER_RUNNING_STALE_DEFAULT_MS: Final = 300_000
L18_PEER_RUNNING_STALE_FAST_MS: Final = 40_000
L18_PEER_RUNNING_STALE_DEFAULT_MS: Final = 120_000
L18_PEER_OUTAGE_TOLERANCE_FAST_MS: Final = 3_000
L18_PEER_OUTAGE_TOLERANCE_DEFAULT_MS: Final = 15_000
L18_CANCEL_GRACE_MS: Final = 2_000
# Finalize batcher and worker pool sizing bounds mirroring core/src/worker/finalize_batch.rs,
# core/src/worker/reconnect_flush.rs, core/src/core/config/child_sizing.rs, core/src/db/pool.rs
# and core/src/worker/runner_beats.rs (the runner heartbeat pool on the main URL).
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

    Mirrors ``wait_after`` in ``core/src/worker/end_write_span.rs``: the first wait doubled per
    earlier failed send, at most one liveness probe interval.
    """
    if failed_sends < 1:
        raise ValueError(f'failed_sends must be >= 1, got {failed_sends}')
    doubled_ms = END_SEND_FIRST_WAIT_MS * (2 ** (failed_sends - 1))
    return min(doubled_ms, END_SEND_LONGEST_WAIT_MS) / 1000.0


def phase2_retry_delay_s(attempt: int) -> float:
    """Delay in seconds before phase-2 retry ``attempt`` (first is 1). Pure.

    Mirrors ``phase_retry_delay`` in ``core/src/worker/execution.rs``.
    """
    if attempt < 1:
        raise ValueError(f'attempt must be >= 1, got {attempt}')
    return min(PHASE2_RETRY_BASE_DELAY_S * (2 ** (attempt - 1)), PHASE2_RETRY_MAX_DELAY_S)


def shared_async_pool_connections(seats: int) -> int:
    """Pool size that a shared async child with ``seats`` seats derives. Pure.

    Mirrors ``SHARED_ASYNC_POOL_RULE`` in ``core/src/core/config/child_sizing.rs``: the seats
    divided by ``SHARED_ASYNC_SEATS_PER_POOL_CONNECTION`` rounded up, at least
    ``POOL_CONNECTIONS_FLOOR`` and at most ``SHARED_ASYNC_POOL_CONNECTIONS_CAP``.
    """
    if seats < 1:
        raise ValueError(f'seats must be >= 1, got {seats}')
    per_seats = -(-seats // SHARED_ASYNC_SEATS_PER_POOL_CONNECTION)
    return min(max(per_seats, POOL_CONNECTIONS_FLOOR), SHARED_ASYNC_POOL_CONNECTIONS_CAP)


def finalize_flusher_bound(parent_pool_connections: int) -> int:
    """Flusher bound of a worker whose parent pool has ``parent_pool_connections`` connections. Pure.

    Mirrors ``FlusherBound::of_worker_pool`` in ``core/src/worker/finalize_batch.rs``: the batch
    limit of the worker pool (the pool less ``WORKER_RESERVED_CONNECTIONS``, ``core/src/db/pool.rs``)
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
    outage_tolerance_ms: int
    held_results_budget_mib: int
    connect_timeout_s: int | None
    drain_timeout_s: int
    workflow_recovery_failure_limit: int

    def outage_tolerance(self) -> OutageToleranceSetting:
        """The declared outage tolerance of this profile."""
        return OutageTolerance.tolerate(
            duration=timedelta(milliseconds=self.outage_tolerance_ms),
            held_results_budget=ByteSize.mebibytes(self.held_results_budget_mib),
        )

    @property
    def outage_tolerance_s(self) -> float:
        """Declared outage tolerance duration in seconds."""
        return self.outage_tolerance_ms / 1000.0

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
        """Single-host session connect timeout in ms (defaults to 10 s in core/src/db/url.rs)."""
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
    def regain_overhead_ms(self) -> int:
        """Single-host regain overhead ``O`` in ms (``core/src/worker/liveness/ride_through.rs``)."""
        return (
            LIVENESS_PROBE_INTERVAL_MS
            + SESSION_CONNECTS_PER_REGAIN * self.effective_connect_timeout_ms
            + SESSION_LOCK_RECONNECT_LIMIT_MS
            + SESSION_LOCK_STATEMENT_BOUND_MS
        )

    @property
    def regain_overhead_s(self) -> float:
        """Single-host regain overhead ``O`` in seconds."""
        return self.regain_overhead_ms / 1000.0

    @property
    def liveness_regain_bound_ms(self) -> int:
        """Derived worker liveness regain bound ``RB = T + O`` in ms."""
        return self.outage_tolerance_ms + self.regain_overhead_ms

    @property
    def liveness_regain_bound_s(self) -> float:
        """Derived worker liveness regain bound ``RB = T + O`` in seconds."""
        return self.liveness_regain_bound_ms / 1000.0

    @property
    def owner_gone_span_ms(self) -> int:
        """Derived worker owner-gone span ``RB + OWNER_GONE_MARGIN`` in ms."""
        return self.liveness_regain_bound_ms + OWNER_GONE_MARGIN_MS

    @property
    def owner_gone_span_s(self) -> float:
        """Derived worker owner-gone span ``RB + OWNER_GONE_MARGIN`` in seconds."""
        return self.owner_gone_span_ms / 1000.0

    @property
    def held_span_ms(self) -> int:
        """Held end-write span ``min(RB, F)`` in ms (``core/src/worker/end_write_span.rs``)."""
        return min(self.liveness_regain_bound_ms, self.finalizing_stale_threshold_ms)

    @property
    def held_span_s(self) -> float:
        """Held end-write span ``min(RB, F)`` in seconds."""
        return self.held_span_ms / 1000.0

    @property
    def outcome_write_drain_ms(self) -> int:
        """``OutcomeWriteDrain::of_end_writes`` in ms (``core/src/worker/stop_bounds.rs``)."""
        return (
            max(self.held_span_ms, self.runner_heartbeat_interval_ms)
            + WORST_END_AFTER_DEADLINE_MS
        )

    @property
    def outcome_write_drain_s(self) -> float:
        """``OutcomeWriteDrain::of_end_writes`` in seconds."""
        return self.outcome_write_drain_ms / 1000.0

    def lock_release_bound_ms(self, *, claim_budget: int | None = None) -> int:
        """``StopBounds::lock_release`` in ms (``core/src/worker/stop_bounds.rs``)."""
        budget = WORKER_TOTAL_SEATS if claim_budget is None else claim_budget
        if budget < 1:
            raise ValueError(f'claim_budget must be >= 1, got {budget}')
        work_unit_ms = self.runner_heartbeat_interval_ms + WORST_END_AFTER_DEADLINE_MS
        claim_pass_stmts = max(
            math.ceil(budget / MAX_SETTLED_CLAIMS),
            math.ceil(budget / MAX_RELEASED_CLAIMS),
        )
        claim_pass_ms = claim_pass_stmts * work_unit_ms
        own_claims_rows = budget + 1
        own_claims_batch = min(own_claims_rows, RECOVERY_BATCH_LIMIT)
        own_claims_stmts = math.ceil(own_claims_rows / own_claims_batch)
        own_claims_ms = own_claims_stmts * work_unit_ms
        return (
            claim_pass_ms
            + self.drain_timeout_s * 1_000
            + POOL_STOP_AFTER_DRAIN_DEADLINE_MS
            + self.outcome_write_drain_ms
            + FINALIZE_BATCH_CLOSE_TIMEOUT_MS
            + own_claims_ms
            + STOP_STEPS_AFTER_BATCHER_CLOSE_MS
        )

    def worker_stop_bound_ms(self, *, claim_budget: int | None = None) -> int:
        """``StopBounds::worker_stop`` in ms (``core/src/worker/stop_bounds.rs``)."""
        return self.lock_release_bound_ms(claim_budget=claim_budget) + SPAWNER_STOP_WAIT_MS

    @property
    def worker_stop_bound_s(self) -> float:
        """``StopBounds::worker_stop`` for the ``fault-worker`` profile in seconds."""
        return self.worker_stop_bound_ms() / 1000.0

    @property
    def liveness_fail_closed_isolated(self) -> bool:
        """Whether liveness exit-79 is deterministically isolated from runner-heartbeat fail-closed.

        Liveness probes every 5 s (firing at ``[RB - 5, RB]``) while runner heartbeats beat every
        ``I`` (firing at ``[W - I, W]``). When ``W == RB`` (as in ``fast``: 25 s == 25 s), a probe
        that confirmed more recently than the last beat lets the heartbeat watchdog fire first,
        empty ``LiveDispatches``, and exit 1/77 instead of 79. Requiring ``W - I > RB`` (computed
        in exact integer milliseconds as ``running_stale_threshold_ms > 2 * (I + RB)``) isolates
        exit 79 without phase-alignment races.
        """
        return self.running_stale_threshold_ms > 2 * (
            self.runner_heartbeat_interval_ms + self.liveness_regain_bound_ms
        )

    def liveness_bounds_note(self) -> str:
        """Human-readable summary of derived worker and reaper owner-gone bounds."""
        isolation = (
            'isolated'
            if self.liveness_fail_closed_isolated
            else 'not isolated from runner-heartbeat fail-closed (W - I <= RB)'
        )
        return (
            f'Profile {self.name}: derived worker regain_bound={self.liveness_regain_bound_s:g}s, '
            f'owner_gone_span={self.owner_gone_span_s:g}s '
            f'(recorded regain_bound + {OWNER_GONE_MARGIN_MS // 1_000}s OWNER_GONE_MARGIN), '
            f'fail_closed_window={self.fail_closed_window_s:g}s, '
            f'runner_heartbeat={self.runner_heartbeat_s:g}s '
            f'(liveness exit-79 {isolation}).'
        )


FAST_TIMING: Final = ProfileTiming(
    name='fast',
    runner_heartbeat_interval_ms=1_000,
    claimer_heartbeat_interval_ms=1_000,
    # 50000 ms yields a 25 s fail-closed window. It holds the regain overhead
    # of 17 s (connect_timeout=1, one host) and the regain bound of 25 s
    # (outage tolerance 8 s).
    running_stale_threshold_ms=50_000,
    finalizing_stale_threshold_ms=30_000,
    claimed_stale_threshold_ms=4_000,
    check_interval_ms=1_000,
    crashed_worker_recovery_grace_ms=1_000,
    worker_state_snapshot_interval_ms=1_000,
    claim_lease_ms=4_000,
    max_claim_renew_age_ms=6_000,
    notify_poll_interval_ms=1_000,
    outage_tolerance_ms=8_000,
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
    outage_tolerance_ms=60_000,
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
WORKER_SHARED_ASYNC_SEATS: Final = 64
WORKER_SHARED_THREAD_COUNT: Final = 1
WORKER_SHARED_THREAD_SEATS: Final = 4
WORKER_TOTAL_SEATS: Final = (
    WORKER_ISOLATED_COUNT
    + WORKER_SHARED_ASYNC_COUNT * WORKER_SHARED_ASYNC_SEATS
    + WORKER_SHARED_THREAD_COUNT * WORKER_SHARED_THREAD_SEATS
)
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

    The harness derives single-host ``regain_overhead`` / ``regain_bound`` from ``timing``,
    while core multiplies ``connect_timeout`` by the URL's host count. Raising ``ValueError``
    at startup fails the row with ``SETUP_FAILED`` rather than silently miscalibrating L7.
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


def fault_worker_profiles(timing: ProfileTiming) -> dict[str, WorkerProfile]:
    """Worker profiles used by the ``worker`` and ``reaper`` containers, with
    the drain timeout of ``timing``."""
    return {
        'fault-worker': WorkerProfile(
            isolated=IsolatedChildren(
                count=WORKER_ISOLATED_COUNT,
                recycle=IsolatedRecycle(after=NoTaskLimit()),
            ),
            shared_async=SharedAsyncChildren(
                count=WORKER_SHARED_ASYNC_COUNT,
                seats=WORKER_SHARED_ASYNC_SEATS,
                recycle=SharedRecycle(after_per_seat=NoTaskLimit()),
            ),
            shared_thread=SharedThreadChildren(
                count=WORKER_SHARED_THREAD_COUNT,
                seats=WORKER_SHARED_THREAD_SEATS,
                recycle=SharedRecycle(after_per_seat=NoTaskLimit()),
            ),
            drain_timeout=timedelta(seconds=timing.drain_timeout_s),
            preload=ChildPreload.LIBRARY,
        ),
        'fault-reaper': WorkerProfile(
            isolated=IsolatedChildren(
                count=REAPER_ISOLATED_COUNT,
                recycle=IsolatedRecycle(after=NoTaskLimit()),
            ),
            shared_async=SharedAsyncChildren(
                count=REAPER_SHARED_ASYNC_COUNT,
                seats=REAPER_SHARED_ASYNC_SEATS,
                recycle=SharedRecycle(after_per_seat=NoTaskLimit()),
            ),
            shared_thread=SharedThreadChildren(
                count=REAPER_SHARED_THREAD_COUNT,
                seats=REAPER_SHARED_THREAD_SEATS,
                recycle=SharedRecycle(after_per_seat=NoTaskLimit()),
            ),
            drain_timeout=timedelta(seconds=timing.drain_timeout_s),
            preload=ChildPreload.LIBRARY,
        ),
    }


def resolve_web_pool_timeout_s(timing: ProfileTiming) -> int:
    """Resolve ``pool_timeout_seconds`` for monitoring web/metrics services under ``timing``. Pure."""
    return WEB_POOL_TIMEOUT_DEFAULT_S if timing.name == 'default-bounds' else WEB_POOL_TIMEOUT_FAST_S


def _resolve_pool_timeout_override(timing: ProfileTiming) -> int | None:
    raw = os.environ.get('FAULT_POOL_TIMEOUT_S', '').strip()
    if raw:
        val = int(raw)
        if val < 0:
            raise ValueError(f'FAULT_POOL_TIMEOUT_S must be non-negative, got {raw!r}')
        return val
    if os.environ.get('FAULT_WEB_MODE', '').strip() == '1':
        return resolve_web_pool_timeout_s(timing)
    return None


@dataclass(frozen=True, slots=True)
class L18RoleConfig:
    """Resolved owner/peer recovery and outage settings for L18."""

    role: Literal['owner', 'peer']
    running_stale_threshold_ms: int
    outage_tolerance_ms: int

    @property
    def running_stale_s(self) -> float:
        return self.running_stale_threshold_ms / 1_000.0

    @property
    def fail_closed_window_s(self) -> float:
        return (self.running_stale_threshold_ms / 2.0) / 1_000.0


def resolve_l18_role_config(timing: ProfileTiming, role: str) -> L18RoleConfig:
    """Resolve ``L18RoleConfig`` for ``role`` (``'owner'`` or ``'peer'``) under ``timing``. Pure."""
    normalized = role.strip().lower()
    if normalized == 'owner':
        return L18RoleConfig(
            role='owner',
            running_stale_threshold_ms=(
                L18_OWNER_RUNNING_STALE_DEFAULT_MS
                if timing.name == 'default-bounds'
                else L18_OWNER_RUNNING_STALE_FAST_MS
            ),
            outage_tolerance_ms=timing.outage_tolerance_ms,
        )
    if normalized == 'peer':
        return L18RoleConfig(
            role='peer',
            running_stale_threshold_ms=(
                L18_PEER_RUNNING_STALE_DEFAULT_MS
                if timing.name == 'default-bounds'
                else L18_PEER_RUNNING_STALE_FAST_MS
            ),
            outage_tolerance_ms=(
                L18_PEER_OUTAGE_TOLERANCE_DEFAULT_MS
                if timing.name == 'default-bounds'
                else L18_PEER_OUTAGE_TOLERANCE_FAST_MS
            ),
        )
    raise ValueError(f'Unknown FAULT_L18_ROLE={role!r}; expected "owner" or "peer"')


def _resolve_outage_tolerance(
    timing: ProfileTiming,
    override: OutageToleranceSetting | None,
    *,
    l18_role: L18RoleConfig | None = None,
) -> OutageToleranceSetting:
    if override is not None:
        return override
    raw = os.environ.get('FAULT_OUTAGE_TOLERANCE', '').strip().lower()
    if raw == 'none':
        return OutageTolerance.none()
    if raw:
        raise ValueError(f'Unknown FAULT_OUTAGE_TOLERANCE={raw!r}; expected "" or "none"')
    if l18_role is not None:
        return OutageTolerance.tolerate(
            duration=timedelta(milliseconds=l18_role.outage_tolerance_ms),
            held_results_budget=ByteSize.mebibytes(timing.held_results_budget_mib),
        )
    return timing.outage_tolerance()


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
    outage_tolerance: OutageToleranceSetting | None = None,
    l18_role: str | None = None,
    app_databases: dict[str, AppDatabase] | None = None,
    retain_rerun_input_default: bool = False,
) -> AppConfig:
    """Build an ``AppConfig`` for the Tier 1 harness without altering product code."""
    timing = load_profile_timing(profile_name)
    raw_role = (
        l18_role if l18_role is not None else os.environ.get('FAULT_L18_ROLE', '')
    ).strip()
    resolved_l18 = resolve_l18_role_config(timing, raw_role) if raw_role else None
    resolved_tolerance = _resolve_outage_tolerance(
        timing, outage_tolerance, l18_role=resolved_l18,
    )
    resolved_running_stale_ms = (
        resolved_l18.running_stale_threshold_ms
        if resolved_l18 is not None
        else timing.running_stale_threshold_ms
    )
    resolved_db_url = with_connect_timeout(
        db_url or os.environ.get('FAULT_DB_URL', DEFAULT_DB_URL),
        timing.connect_timeout_s,
    )
    resolved_session_url = with_connect_timeout(
        (
            session_db_url
            if session_db_url is not None
            else os.environ.get('FAULT_SESSION_DB_URL', '')
        ),
        timing.connect_timeout_s,
    ) if (session_db_url or os.environ.get('FAULT_SESSION_DB_URL', '')) else ''

    session_db = (
        SessionDatabaseSeparate(url=SecretStr(resolved_session_url))
        if resolved_session_url and resolved_session_url != resolved_db_url
        else SessionDatabaseSameAsDatabaseUrl()
    )

    resolved_pool_timeout = (
        pool_timeout_seconds
        if pool_timeout_seconds is not None
        else _resolve_pool_timeout_override(timing)
    )
    if resolved_pool_timeout is not None:
        database = PostgresConfig(
            database_url=SecretStr(resolved_db_url),
            session_database=session_db,
            pgbouncer_transaction_mode=pgbouncer_transaction_mode,
            pool_pre_ping=pool_pre_ping,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout_seconds=resolved_pool_timeout,
            retain_rerun_input_default=retain_rerun_input_default,
        )
    else:
        database = PostgresConfig(
            database_url=SecretStr(resolved_db_url),
            session_database=session_db,
            pgbouncer_transaction_mode=pgbouncer_transaction_mode,
            pool_pre_ping=pool_pre_ping,
            pool_size=pool_size,
            max_overflow=max_overflow,
            retain_rerun_input_default=retain_rerun_input_default,
        )

    resolved_app_databases = dict(app_databases) if app_databases is not None else {}

    if timing.name == 'default-bounds':
        if resolved_running_stale_ms != timing.running_stale_threshold_ms:
            return AppConfig(
                database_outage_tolerance=resolved_tolerance,
                idempotency_key_horizon=timedelta(days=1),
                database=database,
                recovery=RecoveryConfig(
                    running_stale_threshold_ms=resolved_running_stale_ms,
                ),
                worker_profiles=fault_worker_profiles(timing),
            )
        return AppConfig(
            database_outage_tolerance=resolved_tolerance,
            idempotency_key_horizon=timedelta(days=1),
            database=database,
            app_databases=resolved_app_databases,
            worker_profiles=fault_worker_profiles(timing),
        )

    return AppConfig(
        database_outage_tolerance=resolved_tolerance,
        idempotency_key_horizon=timedelta(days=1),
        database=database,
        app_databases=resolved_app_databases,
        claim_lease_ms=timing.claim_lease_ms,
        max_claim_renew_age_ms=timing.max_claim_renew_age_ms,
        recovery=RecoveryConfig(
            runner_heartbeat_interval_ms=timing.runner_heartbeat_interval_ms,
            claimer_heartbeat_interval_ms=timing.claimer_heartbeat_interval_ms,
            running_stale_threshold_ms=resolved_running_stale_ms,
            finalizing_stale_threshold_ms=timing.finalizing_stale_threshold_ms,
            claimed_stale_threshold_ms=timing.claimed_stale_threshold_ms,
            check_interval_ms=timing.check_interval_ms,
            crashed_worker_recovery_grace_ms=timing.crashed_worker_recovery_grace_ms,
            worker_state_snapshot_interval_ms=timing.worker_state_snapshot_interval_ms,
            workflow_recovery_failure_limit=timing.workflow_recovery_failure_limit,
        ),
        resilience=WorkerResilienceConfig(
            notify_poll_interval_ms=timing.notify_poll_interval_ms,
        ),
        worker_profiles=fault_worker_profiles(timing),
    )
