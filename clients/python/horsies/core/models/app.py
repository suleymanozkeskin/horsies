# app/core/models/app.py
from datetime import timedelta
from typing import ClassVar, List, Optional
from pydantic import BaseModel, model_validator, Field, ConfigDict
from horsies._catalog.worker_manifest import (
    CLAIM_COUNT_MAX,
    MILLISECONDS_MAX,
    QUEUE_CONCURRENCY_MAX,
    TASK_LIMIT_MAX,
)
from horsies._catalog.queue_defaults import DEFAULT_QUEUE_NAME
from horsies.core.models.queues import QueueMode, CustomQueueConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.cluster_cap import ClusterCap, ClusterCapSetting, NoClusterCap
from horsies.core.models.outage_tolerance import (
    NoOutageTolerance,
    OutageToleranceSetting,
    ToleratedOutage,
)
from horsies.core.models.key_horizon import key_horizon_error
from horsies.core.models.app_database import AppDatabase, app_databases_error
from horsies.core.models.payload import PayloadPolicy
from horsies.core.models.recovery import RecoveryConfig
from horsies.core.models.retention import RetentionConfig
from horsies.core.models.resilience import WorkerResilienceConfig
from horsies.core.models.tracing import (
    NoTracing,
    TracingSetting,
    tracing_errors,
    tracing_label,
)
from horsies.core.models.log_format import LogFormat, TextLogs
from horsies.core.models.schedule import (
    ScheduleConfig,
    SchedulePattern,
    interval_summary,
)
from horsies.core.models.worker_profile import (
    WorkerProfile,
    describe_worker_profile,
    worker_profiles_claim_errors,
    worker_profiles_shape_errors,
)
from horsies.core.exception_mapper import (
    ExceptionMapper,
    validate_exception_mapper,
    validate_error_code_string,
)
from horsies.core.errors import (
    ConfigurationError,
    HorsiesErrorCode,
    ValidationReport,
    raise_collected,
)
from horsies.core.defaults import DEFAULT_CLAIM_LEASE_MS, MAX_CLAIM_RENEW_AGE_MS
from horsies.core.utils.url import mask_database_url
import logging
import os


def above_worker_bound(
    path: str,
    value: int,
    maximum: int,
    code: HorsiesErrorCode,
) -> ConfigurationError:
    """The refusal of a config value above the bound that a worker takes
    (the bound of its field in the worker manifest,
    `horsies._catalog.worker_manifest`). `path` names the field as the user
    writes it in `AppConfig`; `code` is the code of the field's own checks.
    Pure."""
    return ConfigurationError(
        message=f'{path} is above the bound that a worker takes',
        code=code,
        notes=[f'got {path}={value}', f'the bound of {path} is {maximum}'],
        help_text=f'set {path} to {maximum} or less',
    )


def worker_bound_errors(
    *,
    prefetch_buffer: int,
    claim_lease_ms: int | None,
    max_claim_renew_age_ms: int,
    cluster_wide_cap: int | None,
    custom_queues: list[CustomQueueConfig],
) -> list[ConfigurationError]:
    """The refusals of the claim values above their worker manifest bounds,
    in field order: `prefetch_buffer`, `claim_lease_ms` and
    `max_claim_renew_age_ms` (`CONFIG_INVALID_PREFETCH`), the tasks of a
    `ClusterCap` (`CONFIG_INVALID_CLUSTER_CAP`), then each queue's `max_concurrency`
    (`CONFIG_INVALID_QUEUE_MODE`). The core's claim takes each count as a
    PostgreSQL `integer` and each time as an unsigned 32-bit number of
    milliseconds, so a larger value never reaches a worker. A `None` value
    has no bound. Pure."""
    prefetch = HorsiesErrorCode.CONFIG_INVALID_PREFETCH
    checks: list[tuple[str, int | None, int, HorsiesErrorCode]] = [
        ('prefetch_buffer', prefetch_buffer, CLAIM_COUNT_MAX, prefetch),
        ('claim_lease_ms', claim_lease_ms, MILLISECONDS_MAX, prefetch),
        ('max_claim_renew_age_ms', max_claim_renew_age_ms, MILLISECONDS_MAX, prefetch),
        (
            'cluster_wide_cap.tasks',
            cluster_wide_cap,
            TASK_LIMIT_MAX,
            HorsiesErrorCode.CONFIG_INVALID_CLUSTER_CAP,
        ),
    ]
    checks.extend(
        (
            f'custom_queues[{position}].max_concurrency',
            queue.max_concurrency,
            QUEUE_CONCURRENCY_MAX,
            HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE,
        )
        for position, queue in enumerate(custom_queues)
    )
    return [
        above_worker_bound(path, value, maximum, code)
        for path, value, maximum, code in checks
        if value is not None and value > maximum
    ]


def held_results_budget_errors(
    tolerance: OutageToleranceSetting,
    profiles: dict[str, WorkerProfile],
) -> list[ConfigurationError]:
    """The refusals of a profile that sets `held_results_budget` while the
    app declares `OutageTolerance.none()`: no budget exists to replace, in
    profile name order. Pure."""
    match tolerance:
        case ToleratedOutage():
            return []
        case NoOutageTolerance():
            return [
                ConfigurationError(
                    message=(
                        f'worker_profiles[{name!r}].held_results_budget needs an '
                        'outage tolerance'
                    ),
                    code=HorsiesErrorCode.HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE,
                    notes=[
                        'database_outage_tolerance is OutageTolerance.none(), '
                        'which holds no result, so there is no budget to replace',
                    ],
                    help_text=(
                        'declare OutageTolerance.tolerate(duration=..., '
                        'held_results_budget=...), or remove the override'
                    ),
                )
                for name, profile in sorted(profiles.items())
                if profile.held_results_budget is not None
            ]


def cluster_cap_tasks(setting: ClusterCap | NoClusterCap) -> int | None:
    """The task count of a cluster cap, for a bound check that takes no
    value for no cap: `None` for `NoClusterCap`. Pure."""
    match setting:
        case ClusterCap(tasks=tasks):
            return tasks
        case NoClusterCap():
            return None


class AppConfig(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(
        arbitrary_types_allowed=True,
        frozen=True,
        extra='forbid',
    )

    queue_mode: QueueMode = QueueMode.DEFAULT
    custom_queues: Optional[List[CustomQueueConfig]] = None
    database: PostgresConfig
    # What the workers do while the database is away: ride through an outage
    # of a declared duration and hold finished results up to a byte budget
    # (`OutageTolerance.tolerate(...)`), or hold none (`OutageTolerance.none()`).
    # Required, with no default: the right value is a choice of the workload.
    database_outage_tolerance: OutageToleranceSetting
    # How long an idempotency key holds its task after the end of that task,
    # for every keyed send of the app: 1 microsecond to 1825 days. A task
    # (`@app.task(..., idempotency_key_horizon=...)`) or a key
    # (`IdempotencyKey(key, horizon=...)`) can replace it. Required, with no
    # default: the right value is how late a repeat of the workload can arrive.
    idempotency_key_horizon: timedelta = Field(strict=True)
    # The databases whose transactions a send in the caller's transaction
    # joins, by the name that `AppTransaction(connection, database=...)`
    # gives: `{"core": SameAsHorsiesDatabase()}`. Empty when the app sends in
    # no caller's transaction.
    app_databases: dict[str, AppDatabase] = Field(default_factory=dict)
    # Cluster-wide cap on concurrently RUNNING tasks across all queues:
    # ClusterCap(tasks=N), or NoClusterCap() (the default).
    cluster_wide_cap: ClusterCapSetting = Field(default_factory=NoClusterCap)
    # Prefetch buffer: 0 = hard cap mode (count RUNNING + CLAIMED), >0 = soft cap with lease
    prefetch_buffer: int = 0
    # Claim lease duration in ms. Required when prefetch_buffer > 0.
    # All claims are lease-bounded for crash-recovery safety.
    # When None, the worker uses a 60s default internally.
    # Explicit values override the default in both hard-cap and soft-cap modes.
    claim_lease_ms: Optional[int] = None
    # Maximum age (ms) of a CLAIMED task that heartbeat will renew.
    # Older claims are left to expire, preventing indefinite renewal of
    # orphaned CLAIMED tasks after dispatch failure + requeue DB error.
    max_claim_renew_age_ms: int = MAX_CLAIM_RENEW_AGE_MS
    payload: PayloadPolicy = Field(default_factory=PayloadPolicy)
    recovery: RecoveryConfig = Field(default_factory=RecoveryConfig)
    retention: RetentionConfig = Field(default_factory=RetentionConfig)
    resilience: WorkerResilienceConfig = Field(default_factory=WorkerResilienceConfig)
    # Named worker settings. `horsies worker <app> --profile <name>` runs the
    # profile of that name. An app that runs no worker defines none.
    worker_profiles: dict[str, WorkerProfile] = Field(default_factory=dict)
    schedule: Optional[ScheduleConfig] = Field(
        default=None, description='Scheduler configuration'
    )
    exception_mapper: ExceptionMapper = Field(
        default_factory=lambda: ExceptionMapper(),
    )
    default_unhandled_error_code: str = 'UNHANDLED_EXCEPTION'
    resend_on_transient_error: bool = False
    # Spans and producer metrics through the OpenTelemetry API
    # (`OtelTracing`, needs `horsies[otel]`), or none (`NoTracing`).
    tracing: TracingSetting = Field(default_factory=NoTracing)
    # The format of the horsies log records in the processes that load the
    # app: one line of text (`TextLogs`) or one JSON object (`JsonLogs`).
    log_format: LogFormat = Field(default_factory=TextLogs)

    @model_validator(mode='after')
    def validate_queue_configuration(self):
        """Validate queue configuration based on queue mode.

        Collects all independent errors and raises them together.
        """
        report = ValidationReport('config')

        match key_horizon_error(
            self.idempotency_key_horizon,
            field='AppConfig.idempotency_key_horizon',
        ):
            case None:
                pass
            case ConfigurationError() as horizon_error:
                report.add(horizon_error)

        match app_databases_error(self.app_databases):
            case None:
                pass
            case ConfigurationError() as app_databases_refused:
                report.add(app_databases_refused)

        if self.queue_mode == QueueMode.DEFAULT:
            if self.custom_queues is not None:
                report.add(
                    ConfigurationError(
                        message='custom_queues must be None in DEFAULT mode',
                        code=HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE,
                        notes=['queue_mode=DEFAULT but custom_queues was provided'],
                        help_text='either remove custom_queues or set queue_mode=CUSTOM',
                    )
                )
        elif self.queue_mode == QueueMode.CUSTOM:
            if self.custom_queues is None or len(self.custom_queues) == 0:
                report.add(
                    ConfigurationError(
                        message='custom_queues required in CUSTOM mode',
                        code=HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE,
                        notes=['queue_mode=CUSTOM but custom_queues is empty or None'],
                        help_text='provide at least one CustomQueueConfig in custom_queues',
                    )
                )
            else:
                # Validate unique queue names (only if queues exist)
                queue_names = [q.name for q in self.custom_queues]
                if len(queue_names) != len(set(queue_names)):
                    report.add(
                        ConfigurationError(
                            message='duplicate queue names in custom_queues',
                            code=HorsiesErrorCode.CONFIG_INVALID_QUEUE_MODE,
                            notes=[f'queue names: {queue_names}'],
                            help_text='each queue name must be unique',
                        )
                    )



        # Validate the tasks of a cluster cap
        match self.cluster_wide_cap:
            case ClusterCap(tasks=tasks) if tasks <= 0:
                report.add(
                    ConfigurationError(
                        message='cluster_wide_cap.tasks must be positive',
                        code=HorsiesErrorCode.CONFIG_INVALID_CLUSTER_CAP,
                        notes=[f'got cluster_wide_cap=ClusterCap(tasks={tasks})'],
                        help_text=(
                            'use ClusterCap(tasks=N) with N >= 1, or '
                            'NoClusterCap() for no cap'
                        ),
                    )
                )
            case ClusterCap() | NoClusterCap():
                pass

        # Validate prefetch_buffer
        if self.prefetch_buffer < 0:
            report.add(
                ConfigurationError(
                    message='prefetch_buffer must be non-negative',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[f'got prefetch_buffer={self.prefetch_buffer}'],
                    help_text='use 0 for hard cap mode or positive integer for soft cap',
                )
            )

        # Validate claim_lease_ms
        if self.prefetch_buffer > 0 and self.claim_lease_ms is None:
            report.add(
                ConfigurationError(
                    message='claim_lease_ms required when prefetch_buffer > 0',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[
                        f'prefetch_buffer={self.prefetch_buffer} but claim_lease_ms is None',
                    ],
                    help_text='set claim_lease_ms (e.g., 30000 for 30 seconds)',
                )
            )
        if self.claim_lease_ms is not None and self.claim_lease_ms <= 0:
            report.add(
                ConfigurationError(
                    message='claim_lease_ms must be positive',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[f'got claim_lease_ms={self.claim_lease_ms}'],
                    help_text='use a positive integer in milliseconds',
                )
            )

        # Note: claim_lease_ms is allowed in hard cap mode (prefetch_buffer=0).
        # When set, it overrides the default 60s lease used for crash-recovery safety.
        # When not set (None), the worker applies a 60s default internally.

        # Validate claim lease vs claimer heartbeat interval.
        # Lease must be >= 2x heartbeat to survive a full heartbeat cycle
        # without premature expiry causing churn.
        # Skip if claim_lease_ms is already invalid (zero/negative) — that error
        # is reported above and the lease value is meaningless for this check.
        effective_lease_ms = (
            self.claim_lease_ms
            if self.claim_lease_ms is not None
            else DEFAULT_CLAIM_LEASE_MS
        )
        lease_value_valid = self.claim_lease_ms is None or self.claim_lease_ms > 0
        min_lease = self.recovery.claimer_heartbeat_interval_ms * 2
        if lease_value_valid and effective_lease_ms < min_lease:
            source = (
                f'claim_lease_ms={self.claim_lease_ms}'
                if self.claim_lease_ms is not None
                else f'default lease={DEFAULT_CLAIM_LEASE_MS}ms'
            )
            report.add(
                ConfigurationError(
                    message='claim lease too short relative to claimer heartbeat',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[
                        f'effective lease: {effective_lease_ms}ms ({source})',
                        f'claimer_heartbeat_interval_ms: {self.recovery.claimer_heartbeat_interval_ms}ms',
                        f'minimum lease: {min_lease}ms (2x heartbeat)',
                    ],
                    help_text=f'set claim_lease_ms >= {min_lease}',
                )
            )

        # Validate max_claim_renew_age_ms
        if self.max_claim_renew_age_ms <= 0:
            report.add(
                ConfigurationError(
                    message='max_claim_renew_age_ms must be positive',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[f'got max_claim_renew_age_ms={self.max_claim_renew_age_ms}'],
                    help_text='use a positive integer in milliseconds (e.g., 180000 for 3 minutes)',
                )
            )
        elif self.max_claim_renew_age_ms < effective_lease_ms:
            report.add(
                ConfigurationError(
                    message='max_claim_renew_age_ms must be >= effective claim lease',
                    code=HorsiesErrorCode.CONFIG_INVALID_PREFETCH,
                    notes=[
                        f'max_claim_renew_age_ms={self.max_claim_renew_age_ms}ms',
                        f'effective lease={effective_lease_ms}ms',
                        'age guard would expire renewal before the first lease completes',
                    ],
                    help_text=f'set max_claim_renew_age_ms >= {effective_lease_ms}',
                )
            )

        # A claim value above the bound that a worker takes is refused here,
        # where it enters, not at the start of a worker.
        for bound_error in worker_bound_errors(
            prefetch_buffer=self.prefetch_buffer,
            claim_lease_ms=self.claim_lease_ms,
            max_claim_renew_age_ms=self.max_claim_renew_age_ms,
            cluster_wide_cap=cluster_cap_tasks(self.cluster_wide_cap),
            custom_queues=self.custom_queues or [],
        ):
            report.add(bound_error)

        # Validate prefetch_buffer vs cluster_wide_cap conflict
        match self.cluster_wide_cap:
            case ClusterCap(tasks=tasks) if self.prefetch_buffer > 0:
                report.add(
                    ConfigurationError(
                        message='cluster_wide_cap incompatible with prefetch mode',
                        code=HorsiesErrorCode.CONFIG_INVALID_CLUSTER_CAP,
                        notes=[
                            f'cluster_wide_cap=ClusterCap(tasks={tasks})',
                            f'prefetch_buffer={self.prefetch_buffer}',
                            'cluster_wide_cap requires hard cap mode (prefetch_buffer=0)',
                        ],
                        help_text='set prefetch_buffer=0 when using ClusterCap',
                    )
                )
            case ClusterCap() | NoClusterCap():
                pass

        # Validate exception_mapper entries
        mapper_errors = validate_exception_mapper(
            self.exception_mapper,
        )
        for msg in mapper_errors:
            report.add(
                ConfigurationError(
                    message=msg,
                    code=HorsiesErrorCode.CONFIG_INVALID_EXCEPTION_MAPPER,
                    notes=['check exception_mapper keys and values'],
                    help_text='keys must be BaseException subclasses, values must be UPPER_SNAKE_CASE error codes',
                )
            )

        default_code_error = validate_error_code_string(
            self.default_unhandled_error_code,
            field_name='default_unhandled_error_code',
        )
        if default_code_error is not None:
            report.add(
                ConfigurationError(
                    message=default_code_error,
                    code=HorsiesErrorCode.CONFIG_INVALID_EXCEPTION_MAPPER,
                    notes=['invalid default_unhandled_error_code in AppConfig'],
                    help_text='use UPPER_SNAKE_CASE error codes',
                )
            )

        # OtelTracing needs the OpenTelemetry API; NoTracing does not look
        # for it.
        for tracing_error in tracing_errors(self.tracing):
            report.add(tracing_error)

        # A queue mapped for retention must be a queue this deployment
        # has. RetentionConfig is a standalone model and cannot know the
        # queue set; AppConfig owns both, so the cross-check belongs
        # here. Fails closed because the open failure is silent: a
        # misspelled queue mints a class that is registered, grown with
        # leaves and indexes on every maintenance pass forever, and
        # never routed into — while the queue the adopter meant keeps
        # the 30-day default. Neither the policy nor an error.
        # 'default' is the only queue a DEFAULT-mode app has; it is what
        # Horsies.validate_queue returns for that mode.
        configured_queues = (
            {queue.name for queue in self.custom_queues}
            if self.queue_mode == QueueMode.CUSTOM and self.custom_queues
            else {DEFAULT_QUEUE_NAME}
        )
        for mapped_queue in sorted(self.retention.queue_retention):
            if mapped_queue in configured_queues:
                continue
            report.add(
                ConfigurationError(
                    message=(
                        f'queue_retention maps {mapped_queue!r}, which is '
                        'not a queue this deployment has'
                    ),
                    code=HorsiesErrorCode.CONFIG_INVALID_RETENTION,
                    notes=[
                        f'configured queues: {sorted(configured_queues)}',
                        'an unmatched mapping registers a retention class '
                        'that no queue routes into',
                    ],
                    help_text=(
                        'correct the queue name, or remove the mapping'
                    ),
                )
            )

        # Every worker profile is validated here, not only the one a worker
        # starts with: `horsies check` reports them all, and a worker with a
        # valid profile does not start from a config with an invalid one.
        # The claim limits are compared with capacity only when
        # prefetch_buffer is valid; its own error is reported above.
        for profile_error in worker_profiles_shape_errors(self.worker_profiles):
            report.add(profile_error)
        for budget_error in held_results_budget_errors(
            self.database_outage_tolerance,
            self.worker_profiles,
        ):
            report.add(budget_error)
        if self.prefetch_buffer >= 0:
            for profile_error in worker_profiles_claim_errors(
                self.worker_profiles,
                self.prefetch_buffer,
            ):
                report.add(profile_error)

        raise_collected(report)
        return self

    def log_config(self, logger: Optional[logging.Logger] = None) -> None:
        """
        Log the AppConfig in a human-readable format.
        Masks sensitive data like database passwords.

        Args:
            logger: Logger instance to use. If None, uses the library logger.
        """
        if os.getenv('HORSIES_CHILD_PROCESS') == '1':
            return
        if logger is None:
            logger = logging.getLogger('horsies')

        formatted = self._format_for_logging()
        logger.info('AppConfig:\n%s', formatted)

    def _format_for_logging(self) -> str:
        """Internal helper to format the AppConfig for human-readable logging."""
        lines: list[str] = []

        # Queue mode and queues
        lines.append(f'  queue_mode: {self.queue_mode.value.upper()}')
        if self.queue_mode == QueueMode.CUSTOM and self.custom_queues:
            lines.append('  custom_queues:')
            for queue in self.custom_queues:
                concurrency_label = (
                    'uncapped'
                    if queue.max_concurrency is None
                    else queue.max_concurrency
                )
                lines.append(
                    f'    - {queue.name} (priority={queue.priority}, max_concurrency={concurrency_label})'
                )

        # Cluster-wide cap and prefetch settings
        match self.cluster_wide_cap:
            case ClusterCap(tasks=tasks):
                lines.append(f'  cluster_wide_cap: {tasks}')
            case NoClusterCap():
                pass
        lines.append(f'  prefetch_buffer: {self.prefetch_buffer}')
        lines.append(f'  idempotency_key_horizon: {self.idempotency_key_horizon}')
        if self.app_databases:
            lines.append(f'  app_databases: {", ".join(sorted(self.app_databases))}')
        if self.claim_lease_ms is not None:
            lines.append(f'  claim_lease_ms: {self.claim_lease_ms}ms')

        # Database config with masked password
        masked_url = mask_database_url(self.database.database_url.get_secret_value())
        lines.append('  database:')
        lines.append(f'    database_url: {masked_url}')
        if self.database.session_url_differs() or self.database.pgbouncer_transaction_mode:
            lines.append(
                f'    session_database: {mask_database_url(self.database.effective_session_database_url)}'
            )
        lines.append(
            f'    pgbouncer_transaction_mode: {self.database.pgbouncer_transaction_mode}'
        )
        lines.append(f'    pool_size: {self.database.pool_size}')
        lines.append(f'    max_overflow: {self.database.max_overflow}')

        # Recovery config
        lines.append('  recovery:')
        lines.append(
            f'    requeue_stale_claimed: {self.recovery.requeue_stale_claimed}'
        )
        lines.append(
            f'    claimed_stale_threshold: {self.recovery.claimed_stale_threshold_ms}ms'
        )
        lines.append(
            f'    fail_stale_running: {self.recovery.fail_stale_running}'
        )
        lines.append(
            f'    running_stale_threshold: {self.recovery.running_stale_threshold_ms}ms'
        )
        lines.append(f'    check_interval: {self.recovery.check_interval_ms}ms')
        lines.append(
            '    orphan_task_audit_interval: '
            f'{self.recovery.orphan_task_audit_interval_ms}ms'
        )
        lines.append(
            f'    heartbeat_intervals: runner={self.recovery.runner_heartbeat_interval_ms}ms, claimer={self.recovery.claimer_heartbeat_interval_ms}ms'
        )

        # Retention config — its own section, because it answers a
        # different question than recovery does.
        lines.append('  retention:')
        lines.append(
            f'    retention_hours: '
            f'worker_states={self.retention.worker_state_retention_hours}, '
            f'terminal_workflows='
            f'{self.retention.terminal_record_retention_hours}'
        )
        lines.append(
            f'    period_classes: '
            f'{[key for key, _ in self.retention.registrable_periods()]}'
        )

        # Resilience config
        lines.append('  resilience:')
        lines.append(
            f'    database_retry_initial_ms: {self.resilience.database_retry_initial_ms}ms'
        )
        lines.append(f'    database_retry_max_ms: {self.resilience.database_retry_max_ms}ms')
        lines.append(
            f'    database_retry_max_attempts: {self.resilience.database_retry_max_attempts}'
        )
        lines.append(
            f'    notify_poll_interval_ms: {self.resilience.notify_poll_interval_ms}ms'
        )

        # Worker profiles
        if self.worker_profiles:
            lines.append('  worker_profiles:')
            for name in sorted(self.worker_profiles):
                description = describe_worker_profile(self.worker_profiles[name])
                lines.append(f'    {name}: {description}')

        # Send retry
        lines.append(f'  resend_on_transient_error: {self.resend_on_transient_error}')

        # Tracing
        lines.append(f'  tracing: {tracing_label(self.tracing)}')

        # Exception mapper
        if self.exception_mapper:
            lines.append(f'  exception_mapper: {len(self.exception_mapper)} mapping(s)')
        if self.default_unhandled_error_code != 'UNHANDLED_EXCEPTION':
            lines.append(
                f'  default_unhandled_error_code: {self.default_unhandled_error_code}'
            )

        # Schedule config
        if self.schedule is not None:
            lines.append('  schedule:')
            lines.append(f'    enabled: {self.schedule.enabled}')
            lines.append(f'    schedules: {len(self.schedule.schedules)} schedule(s)')
            if self.schedule.schedules:
                for sched in self.schedule.schedules:
                    pattern_desc = self._format_schedule_pattern(sched.pattern)
                    lines.append(
                        f'      - {sched.name}: {sched.task_name} {pattern_desc}'
                    )
            lines.append(f'    check_interval: {self.schedule.check_interval_seconds}s')

        return '\n'.join(lines)

    @staticmethod
    def _format_schedule_pattern(pattern: SchedulePattern) -> str:
        """Format schedule pattern for concise logging."""
        match pattern.kind:
            case 'interval':
                return f'every {interval_summary(pattern.every)}'
            case 'hourly':
                return f'hourly at :{pattern.minute:02d}:{pattern.second:02d}'
            case 'daily':
                return f"daily at {pattern.time.strftime('%H:%M:%S')}"
            case 'weekly':
                weekdays = ', '.join(d.value for d in pattern.weekdays)
                return f"weekly on {weekdays} at {pattern.time.strftime('%H:%M:%S')}"
            case 'monthly':
                return f"monthly on day {pattern.day_of_month} at {pattern.time.strftime('%H:%M:%S')}"
            case 'cron':
                return pattern.summary()
