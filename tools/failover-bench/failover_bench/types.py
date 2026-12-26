"""Closed domain types, bounds, and configuration records for the failover benchmark."""

from __future__ import annotations

import random
from dataclasses import dataclass
from enum import Enum
from typing import Final

# Published benchmark client retry budgets: 10 s, then 20 s, then 30 s (60 s total).
CLIENT_ATTEMPT_BUDGETS_S: Final[tuple[float, ...]] = (10.0, 20.0, 30.0)
CLIENT_ACK_DEADLINE_S: Final[float] = 60.0
# Published benchmark clean window for accepting-again time (t_accept).
ACCEPT_CLEAN_WINDOW_S: Final[float] = 30.0
# Published benchmark execution deadline: 30 minutes after scheduled time.
EXECUTION_DEADLINE_S: Final[float] = 1800.0
# Published benchmark generator validity bounds.
GENERATOR_MAX_P99_SEND_LAG_MS: Final[float] = 100.0
GENERATOR_MAX_CPU_PERCENT: Final[float] = 80.0
# Published benchmark step payload size (bytes).
STEP_PAYLOAD_BYTES: Final[int] = 128


def make_step_payload(req_id: str, branch: int, step: int) -> str:
    """Build a deterministic 128-byte ASCII payload for one step. Pure."""
    prefix = f'{req_id}:{branch:02d}:{step:02d}:'
    if len(prefix) >= STEP_PAYLOAD_BYTES:
        return prefix[:STEP_PAYLOAD_BYTES]
    return prefix + ('x' * (STEP_PAYLOAD_BYTES - len(prefix)))


def build_poisson_offsets(rate_rps: float, duration_s: float, *, seed: int) -> list[float]:
    """Generate sorted Poisson arrival offsets in ``[0, duration_s)`` for ``rate_rps``. Pure."""
    if rate_rps <= 0.0 or duration_s <= 0.0:
        return []
    rng = random.Random(seed)
    offsets: list[float] = []
    t = 0.0
    while True:
        t += rng.expovariate(rate_rps)
        if t >= duration_s:
            break
        offsets.append(t)
    return offsets
# Main workload: 10 sequential inline steps.
SEQUENTIAL_STEP_COUNT: Final[int] = 10
# Parallel workload: 8 parallel sub-workflows of 3 sequential inline steps each.
PARALLEL_BRANCH_COUNT: Final[int] = 8
PARALLEL_BRANCH_STEP_COUNT: Final[int] = 3
# Plain task stream offered rate beside the durable stream (requests per second).
DEFAULT_PLAIN_TASK_RATE_RPS: Final[float] = 20.0
# Scenario phase durations (seconds): 5 min load before cut; 3 min before standby return
# + 10 min after (short cut = 18 min); 20 min after cut with no standby (permanent cut = 25 min).
PRE_CUT_DURATION_S: Final[float] = 300.0
SHORT_CUT_REJOIN_DELAY_S: Final[float] = 180.0
SHORT_CUT_POST_REJOIN_S: Final[float] = 600.0
PERMANENT_CUT_POST_CUT_S: Final[float] = 1200.0
# Promotion delays (seconds): 30 s stands for Patroni default ttl; 0 s gives the horsies floor.
MAIN_PROMOTION_DELAY_S: Final[float] = 30.0
FLOOR_PROMOTION_DELAY_S: Final[float] = 0.0
# Worker count and default disjoint CPU sets on a 16-CPU host (0..15).
WORKER_COUNT: Final[int] = 4
DEFAULT_CPU_PRIMARY: Final[str] = '0-2'
DEFAULT_CPU_STANDBY: Final[str] = '3-5'
DEFAULT_CPU_WORKERS: Final[tuple[str, ...]] = ('6-7', '8-9', '10-11', '12-13')
DEFAULT_CPU_GENERATOR: Final[str] = '14-15'
# Pinned PostgreSQL 18 image shared with faults/tier2/compose.yaml.
POSTGRES_IMAGE: Final[str] = (
    'docker.io/library/postgres:18@sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579'
)
BENCH_IMAGE: Final[str] = 'horsies-failover-bench:local'
TIER1_BASE_IMAGE: Final[str] = 'horsies-fault-tier1:local'


class WorkloadKind(str, Enum):
    """Durable workflow shape measured in a run."""

    SEQ_10 = 'seq10'
    PAR_8X3 = 'par8x3'


class ScenarioKind(str, Enum):
    """Failover cut scenario."""

    SHORT_CUT = 'short_cut'
    PERMANENT_CUT = 'permanent_cut'
    STEADY_PROBE = 'steady_probe'


class StreamKind(str, Enum):
    """Request stream written by the open-loop generator."""

    DURABLE = 'durable'
    TASK = 'task'


class AttemptOutcomeKind(str, Enum):
    """Closed outcome of one client submission attempt."""

    ACCEPTED = 'accepted'
    NOT_ACCEPTED = 'not_accepted'
    MAYBE_ACCEPTED = 'maybe_accepted'
    ERROR = 'error'


@dataclass(frozen=True, slots=True)
class CpuLayout:
    """Disjoint Linux cpuset ranges assigned to each tier."""

    primary: str
    standby: str
    workers: tuple[str, ...]
    generator: str

    def generator_cpu_count(self) -> int:
        """Count the logical CPUs listed in ``self.generator``."""
        return count_cpuset_cpus(self.generator)


def count_cpuset_cpus(spec: str) -> int:
    """Count logical CPUs in a Linux cpuset string such as ``'14-15'`` or ``'0,2-3'``. Pure."""
    total = 0
    for part in spec.split(','):
        token = part.strip()
        if not token:
            continue
        if '-' in token:
            start_s, end_s = token.split('-', 1)
            start = int(start_s)
            end = int(end_s)
            if end < start:
                raise ValueError(f'invalid cpuset range: {spec!r}')
            total += end - start + 1
        else:
            _ = int(token)
            total += 1
    if total <= 0:
        raise ValueError(f'empty cpuset specification: {spec!r}')
    return total


@dataclass(frozen=True, slots=True)
class ScenarioTimings:
    """Phase timings of one failover run, in seconds."""

    pre_cut_s: float
    promotion_delay_s: float
    rejoin_delay_s: float | None
    post_cut_total_s: float
    collection_timeout_s: float

    @property
    def total_load_s(self) -> float:
        return self.pre_cut_s + self.post_cut_total_s


def standard_timings(
    scenario: ScenarioKind,
    *,
    promotion_delay_s: float,
    collection_timeout_s: float = EXECUTION_DEADLINE_S,
) -> ScenarioTimings:
    """Build standard timings for ``scenario``. Pure."""
    if scenario is ScenarioKind.SHORT_CUT:
        return ScenarioTimings(
            pre_cut_s=PRE_CUT_DURATION_S,
            promotion_delay_s=promotion_delay_s,
            rejoin_delay_s=SHORT_CUT_REJOIN_DELAY_S,
            post_cut_total_s=SHORT_CUT_REJOIN_DELAY_S + SHORT_CUT_POST_REJOIN_S,
            collection_timeout_s=collection_timeout_s,
        )
    if scenario is ScenarioKind.PERMANENT_CUT:
        return ScenarioTimings(
            pre_cut_s=PRE_CUT_DURATION_S,
            promotion_delay_s=promotion_delay_s,
            rejoin_delay_s=None,
            post_cut_total_s=PERMANENT_CUT_POST_CUT_S,
            collection_timeout_s=collection_timeout_s,
        )
    return ScenarioTimings(
        pre_cut_s=120.0,
        promotion_delay_s=0.0,
        rejoin_delay_s=None,
        post_cut_total_s=0.0,
        collection_timeout_s=120.0,
    )


def rehearsal_timings(scenario: ScenarioKind, *, promotion_delay_s: float = MAIN_PROMOTION_DELAY_S) -> ScenarioTimings:
    """Build 5-minute rehearsal timings for ``scenario``. Pure."""
    if scenario is ScenarioKind.SHORT_CUT:
        return ScenarioTimings(
            pre_cut_s=60.0,
            promotion_delay_s=promotion_delay_s,
            rejoin_delay_s=90.0,
            post_cut_total_s=240.0,
            collection_timeout_s=120.0,
        )
    return ScenarioTimings(
        pre_cut_s=60.0,
        promotion_delay_s=promotion_delay_s,
        rejoin_delay_s=None,
        post_cut_total_s=240.0,
        collection_timeout_s=120.0,
    )


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """One logged submission attempt written by the open-loop generator."""

    stream: StreamKind
    req_id: str
    attempt: int
    scheduled_wall: float
    scheduled_mono: float
    started_mono: float
    ended_mono: float
    send_lag_ms: float
    outcome: AttemptOutcomeKind
    reason_code: str
    run_uuid: str


@dataclass(frozen=True, slots=True)
class GeneratorCpuSample:
    """One 1-second CPU sample recorded inside the generator container."""

    ts_mono: float
    process_cpu_pct: float
    main_thread_cpu_pct: float
    inflight_requests: int


@dataclass(frozen=True, slots=True)
class DbRunOutcome:
    """Terminal or open state of one run read from the promoted PostgreSQL server."""

    run_uuid: str
    completed: bool
    state_label: str
    started_at_epoch: float | None
    ended_at_epoch: float | None


@dataclass(frozen=True, slots=True)
class RecoveredAt:
    """Accepting-again time when a 30 s failure-free window started after the cut."""

    seconds_after_cut: float
    window_start_mono: float


@dataclass(frozen=True, slots=True)
class NeverRecovered:
    """No 30 s failure-free window occurred after the cut."""

    reason: str


type AcceptRecovery = RecoveredAt | NeverRecovered


@dataclass(frozen=True, slots=True)
class ValidRun:
    """Generator met both send-lag and CPU validity bounds."""

    p99_send_lag_ms: float
    max_cpu_pct: float


@dataclass(frozen=True, slots=True)
class VoidRun:
    """Generator broke at least one validity bound."""

    p99_send_lag_ms: float
    max_cpu_pct: float
    reasons: tuple[str, ...]


type RunValidity = ValidRun | VoidRun


@dataclass(frozen=True, slots=True)
class PerSecondPoint:
    """Offered, accepted, completed, failed attempts, and backlog for one second."""

    second: int
    offered: int
    accepted: int
    completed: int
    failed_attempts: int
    accepted_backlog: int
    offered_backlog: int


@dataclass(frozen=True, slots=True)
class StreamMetrics:
    """The published benchmark metrics computed for one stream (durable or task)."""

    stream: StreamKind
    offered_count: int
    acknowledged_count: int
    not_acknowledged_count: int
    not_acknowledged_pct: float
    executed_count: int
    not_executed_count: int
    not_executed_pct: float
    acknowledged_missing_after_failover: int
    accepting_again_by_start: AcceptRecovery
    accepting_again_by_end: AcceptRecovery
    horsies_share_s: float | None
    completion_p50_s: float | None
    completion_p90_s: float | None
    completion_p95_s: float | None
    completion_p99_s: float | None
    completion_max_s: float | None
    p99_send_lag_ms: float
    per_second: tuple[PerSecondPoint, ...]


@dataclass(frozen=True, slots=True)
class ClusterPostFailoverFacts:
    """Database and container facts read after failover and drain."""

    pre_timeline: int
    post_timeline: int
    promotion_duration_s: float | None
    standby_rejoined_after_cut_s: float | None
    worker_restarts_total: int
    worker_restarts_by_service: tuple[tuple[str, int], ...]
    workflow_steps_ran_more_than_once: int
    workflow_step_superseded_attempts: int
    plain_tasks_ran_more_than_once: int
    plain_task_superseded_attempts: int
    drain_releases: int
    quarantined_workflows: int
    failed_workflows: int
    invariants_ok: bool
    invariant_violations: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class RunReport:
    """Complete evaluated metrics of one failover run."""

    run_name: str
    workload: WorkloadKind
    scenario: ScenarioKind
    offered_durable_rps: float
    offered_task_rps: float
    promotion_delay_s: float
    validity: RunValidity
    durable: StreamMetrics
    task: StreamMetrics
    cluster: ClusterPostFailoverFacts
