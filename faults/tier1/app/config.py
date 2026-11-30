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

import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal

from pydantic import SecretStr

from horsies import (
    AppConfig,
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
LIVENESS_REGAIN_BOUND_S: Final = 60.0
OWNER_GONE_SPAN_S: Final = 75.0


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

    def outage_tolerance(self) -> OutageToleranceSetting:
        """The declared outage tolerance of this profile."""
        return OutageTolerance.tolerate(
            duration=timedelta(milliseconds=self.outage_tolerance_ms),
            held_results_budget=ByteSize.mebibytes(self.held_results_budget_mib),
        )

    @property
    def fail_closed_window_s(self) -> float:
        """Half of ``running_stale_threshold_ms`` (runner_beats.rs)."""
        return (self.running_stale_threshold_ms / 2.0) / 1000.0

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


def build_app_config(
    *,
    db_url: str | None = None,
    session_db_url: str | None = None,
    profile_name: str | None = None,
    pool_pre_ping: bool = True,
    pool_size: int = 5,
    max_overflow: int = 5,
) -> AppConfig:
    """Build an ``AppConfig`` for the Tier 1 harness without altering product code."""
    timing = load_profile_timing(profile_name)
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

    database = PostgresConfig(
        database_url=SecretStr(resolved_db_url),
        session_database=session_db,
        pool_pre_ping=pool_pre_ping,
        pool_size=pool_size,
        max_overflow=max_overflow,
    )

    if timing.name == 'default-bounds':
        return AppConfig(
            database_outage_tolerance=timing.outage_tolerance(),
            database=database,
            worker_profiles=fault_worker_profiles(timing),
        )

    return AppConfig(
        database_outage_tolerance=timing.outage_tolerance(),
        database=database,
        claim_lease_ms=timing.claim_lease_ms,
        max_claim_renew_age_ms=timing.max_claim_renew_age_ms,
        recovery=RecoveryConfig(
            runner_heartbeat_interval_ms=timing.runner_heartbeat_interval_ms,
            claimer_heartbeat_interval_ms=timing.claimer_heartbeat_interval_ms,
            running_stale_threshold_ms=timing.running_stale_threshold_ms,
            finalizing_stale_threshold_ms=timing.finalizing_stale_threshold_ms,
            claimed_stale_threshold_ms=timing.claimed_stale_threshold_ms,
            check_interval_ms=timing.check_interval_ms,
            crashed_worker_recovery_grace_ms=timing.crashed_worker_recovery_grace_ms,
            worker_state_snapshot_interval_ms=timing.worker_state_snapshot_interval_ms,
        ),
        resilience=WorkerResilienceConfig(
            notify_poll_interval_ms=timing.notify_poll_interval_ms,
        ),
        worker_profiles=fault_worker_profiles(timing),
    )
