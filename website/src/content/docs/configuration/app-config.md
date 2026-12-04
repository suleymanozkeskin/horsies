---
title: AppConfig
section: python
summary: Root configuration for a horsies application.
related: [broker-config, recovery-config, ../../concepts/queue-modes]
tags: [configuration, AppConfig]
---

## Basic Usage

```python
from datetime import timedelta
from pydantic import SecretStr
from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, QueueMode

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
)
app = Horsies(config)
```

## Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `queue_mode` | `QueueMode` | `DEFAULT` | Queue operating mode |
| `custom_queues` | `list[CustomQueueConfig]` | `None` | Queue definitions (CUSTOM mode only) |
| `database` | `PostgresConfig` | required | Database connection settings |
| `database_outage_tolerance` | `NoOutageTolerance \| ToleratedOutage` | required | What the workers do while the database is away: `OutageTolerance.none()` or `OutageTolerance.tolerate(duration=..., held_results_budget=...)`; see [Database Outage Tolerance](#database-outage-tolerance) |
| `idempotency_key_horizon` | `timedelta` | required | How long an idempotency key holds its task after the task ends, for every keyed send of the app: 1 microsecond to 1825 days. A task or a key can replace it; see [The Key Horizon](/horsies/tasks/sending-tasks/#the-key-horizon) |
| `app_databases` | `dict[str, SameAsHorsiesDatabase]` | `{}` | The databases whose transactions a send joins (`send_in`), by the name that `AppTransaction(connection, database=...)` gives: 1 to 63 bytes of `[a-z][a-z0-9_]*`, at most 64 entries (`HRS-235`). See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/) |
| `cluster_wide_cap` | `ClusterCap \| NoClusterCap` | `NoClusterCap()` | Max in-flight tasks cluster-wide: `ClusterCap(tasks=N)`, or no cap |
| `prefetch_buffer` | `int` | `0` | 0 = hard cap mode, >0 = soft cap with prefetch |
| `claim_lease_ms` | `int` | `None` | Claim lease duration (required if prefetch_buffer > 0; optional override in hard cap mode) |
| `max_claim_renew_age_ms` | `int` | `180000` | Max age (ms) of a CLAIMED task that heartbeat will renew. Older claims are left to expire, preventing indefinite renewal of orphaned tasks. Must be >= effective claim lease |
| `payload` | `PayloadPolicy` | defaults | Payload-size guardrail (warn/reject thresholds) |
| `recovery` | `RecoveryConfig` | defaults | Crash recovery settings |
| `resilience` | `WorkerResilienceConfig` | defaults | Worker retry/backoff and notify polling |
| `retention` | `RetentionConfig` | defaults | Record lifetime and partition coverage; see [Retention Config](/horsies/configuration/retention-config/) |
| `schedule` | `ScheduleConfig` | `None` | Scheduled task configuration |
| `exception_mapper` | `ExceptionMapper` | `ExceptionMapper()` | Maps exceptions to `TaskError` codes |
| `default_unhandled_error_code` | `str` | `"UNHANDLED_EXCEPTION"` | Error code for uncaught exceptions |
| `resend_on_transient_error` | `bool` | `False` | Auto-retry transient enqueue failures in workflow start |
| `tracing` | `OtelTracing \| NoTracing` | `NoTracing()` | `OtelTracing()` traces the sends and each attempt that a worker runs with the OpenTelemetry API, and records the producer metrics with its meter. `OtelTracing(parentage=...)` places the span of an attempt: `ChildOfSend()` (the default) or `LinkedToSend()`. `OtelTracing(worker_ended_spans=...)` makes the span of each attempt that the worker ended (a timeout kill, a blocked-loop kill, a lost child) in the handler child: `WorkerEndedSpans.MAKE_SPANS` (the default) or `WorkerEndedSpans.NO_SPANS` ([Event Handlers](/horsies/workers/event-handlers/#spans-of-the-attempts-that-the-worker-ended)). It needs the extra `horsies[otel]` (`pip install 'horsies[otel]'`); without it the config is refused with `HRS-220`. With `NoTracing()` horsies does not import `opentelemetry`. See [Tracing Setup](/horsies/observability/tracing-setup/) |
| `log_format` | `LogFormat` (`TextLogs \| JsonLogs`) | `TextLogs()` | The format of the horsies log records in `horsies worker`, `scheduler`, `check` and each worker child. `JsonLogs()`: one JSON object per line with the keys `ts`, `level`, `logger`, `message`, `process`, `task_id`, `task_name`, `attempt`, `trace_id`, `span_id`, `exc`. See [Log Setup](/horsies/observability/log-setup/) |
| `worker_profiles` | `dict[str, WorkerProfile]` | `{}` | Named worker settings. `horsies worker <app> --profile <name>` runs the profile of that name; see [Worker Profiles](../../workers/worker-profiles) |

Every config model refuses unknown keys. This includes the nested models (`PostgresConfig`, `RecoveryConfig`, `PayloadPolicy`, `CustomQueueConfig`, `RetentionConfig`, `WorkerResilienceConfig`, `ScheduleConfig`) and the schedule patterns. A misspelled field raises `ValidationError` with the type `extra_forbidden`.

## Database Outage Tolerance

`database_outage_tolerance` is required and has no default. The right value is a choice of the workload.

```python
from datetime import timedelta
from pydantic import SecretStr
from horsies import AppConfig, ByteSize, OutageTolerance, PostgresConfig

# The worker rides through an outage of up to 60 s and holds up to 256 MiB of finished results.
tolerant = AppConfig(
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
    database_outage_tolerance=OutageTolerance.tolerate(
        duration=timedelta(seconds=60),
        held_results_budget=ByteSize.mebibytes(256),
    ),
    idempotency_key_horizon=timedelta(days=1),
)

# The worker holds no result through an outage.
strict = AppConfig(
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
)
```

| Value | Meaning |
|-------|---------|
| `OutageTolerance.none()` | The worker holds no result through an outage. No budget exists. `T` = 0 in every derivation below. |
| `OutageTolerance.tolerate(duration=..., held_results_budget=...)` | The worker rides through an outage of `duration` and holds finished results up to `held_results_budget`. Both values are required. |

- `duration`: whole milliseconds, from 1 ms to 3,600,000 ms. Use `none()` for no tolerance.
- `held_results_budget`: `ByteSize.bytes(n)`, `ByteSize.kibibytes(n)`, `ByteSize.mebibytes(n)` or `ByteSize.gibibytes(n)`, from 1 byte to 16 GiB. The bound refuses a value in the wrong unit.
- A value outside its bound raises `ConfigurationError` with the code `OUTAGE_TOLERANCE_INVALID` (`HRS-230`).
- `WorkerProfile(held_results_budget=...)` replaces the budget for the workers of one profile. With `OutageTolerance.none()` the override is refused with `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` (`HRS-231`).

### Regain bound

Each worker holds a liveness lock on its session connection. The longest it runs a task without a confirmed hold of that lock is its regain bound `RB`.

| Term | Meaning |
|------|---------|
| `T` | The declared `duration`; 0 for `none()`. |
| `I` | `recovery.runner_heartbeat_interval_ms`. |
| `W` | The fail-closed window: half of `recovery.running_stale_threshold_ms`. |
| `E` | The worst end of a statement after its deadline: 10 s. |
| `R` | The heartbeat retry wait: the smaller of 5 s and `I`. |
| `O` | The regain overhead: 5 s probe interval + 2 x the connect bound of the session URL + 5 s reconnect wait + 5 s lock statement. The connect bound is `connect_timeout` (10 s by default) times the number of hosts. |
| `RB` | `T + O`. |

With `recovery.fail_stale_running` on, `RB` never exceeds `W`:

- `W < O`: no duration is valid, `none()` included. The worker refuses to start with `WINDOW_BELOW_REGAIN_FLOOR` (`HRS-229`). The message gives the smallest `running_stale_threshold_ms`, which is `2 x O`.
- `T` above `min(max(0, W - I - E - R), W - O)`: the worker refuses to start with `OUTAGE_TOLERANCE_ABOVE_MAXIMUM` (`HRS-228`). The message gives the maximum.
- With `fail_stale_running` off, no reaper acts on `RB`: the duration is not capped. The budget still applies.

A peer judges a worker gone only after `RB` + 15 s. These values are for the defaults (`I` = 30 s, `W` = 150 s):

| Hosts in the session URL | `O` | Largest `T` | `T` = 60 s gives `RB` |
|--------------------------|-----|-------------|-----------------------|
| 1 | 35 s | 105 s | 95 s |
| 2 | 55 s | 95 s | 115 s |

`T` = 25 s with one host gives `RB` = 60 s, the value that earlier releases used for every worker. The smallest `running_stale_threshold_ms` with `fail_stale_running` on is the larger of `2 x (I + 2 s)` and `2 x O`: 70 s with one host and the defaults.

## Queue Mode Configuration

The rules of each mode are on [Queue Modes](/horsies/concepts/queue-modes/).

### DEFAULT Mode

`custom_queues` must be `None` or omitted. A task names no queue: it goes to the `default` queue.

```python
from datetime import timedelta
from pydantic import SecretStr
from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, Ok, Result, TaskError
from horsies import QueueMode

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
)
app = Horsies(config)

@app.task("cleanup_sessions")  # Goes to "default" queue
def cleanup_sessions() -> Result[str, TaskError]:
    return Ok("done")
```

### CUSTOM Mode

Each task names its queue with `queue`.

```python
from datetime import timedelta
from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, Ok, Result, TaskError, QueueMode, CustomQueueConfig

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name="critical", priority=1, max_concurrency=10),
        CustomQueueConfig(name="normal", priority=50, max_concurrency=5),
        CustomQueueConfig(name="low", priority=100, max_concurrency=2),
    ],
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
)
app = Horsies(config)

@app.task("urgent_alert", queue="critical")
def urgent_alert() -> Result[str, TaskError]:
    return Ok("alerted")

@app.task("process_order", queue="normal")
def process_order() -> Result[str, TaskError]:
    return Ok("processed")

@app.task("ship_item", queue="low")
def ship_to_address() -> Result[str, TaskError]:
    return Ok("shipped")
```

### Unknown Queue Names

A `queue` that the config does not list raises `ConfigurationError` with code `HRS-103` when the decorator runs:

```python
# This raises ConfigurationError (HRS-103) at definition time:
@app.task("bad_task", queue="nonexistent")
def bad_task() -> Result[str, TaskError]:
    ...
```

```text
error[HRS-103]: invalid queue_name 'nonexistent'
  --> /app/tasks.py:12
   |
12 | @app.task("bad_task", queue="nonexistent")
   | ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
   = note: valid queues: ['critical', 'normal', 'low']

   = help:
        use one of the configured queue names
```

## Cluster-Wide Concurrency

Limit total in-flight tasks across all workers:

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from datetime import timedelta
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(...),
    cluster_wide_cap=ClusterCap(tasks=100),  # Max 100 in-flight tasks (RUNNING + CLAIMED)
)
```

`NoClusterCap()` (the default) sets no cluster-wide cap.

**Note:** With `ClusterCap`, the system operates in hard cap mode (counts RUNNING + CLAIMED tasks). This ensures strict enforcement and fair distribution across workers.

## Prefetch Configuration

Control whether workers can prefetch tasks beyond their running capacity:

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from datetime import timedelta
# Hard cap mode (default) - strict enforcement, fair distribution
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(...),
    prefetch_buffer=0,  # No prefetch, workers only claim what they can run
)

# Soft cap mode - allows prefetch with lease expiry
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(...),
    prefetch_buffer=4,      # Prefetch up to 4 extra tasks per worker
    claim_lease_ms=5000,    # Prefetched claims expire after 5 seconds
)
```

**Important:** `ClusterCap` cannot be used with `prefetch_buffer > 0`. If you need a global cap, hard cap mode is required.

See [Concurrency](../../workers/concurrency) for detailed explanation of hard vs soft cap modes.

## Payload Size Guardrail

Serialized payload sizes are checked at the encode boundary — one integer
comparison against the string that is being written anyway, no extra
serialization pass.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `payload.warn_bytes` | `int \| None` | 1 MiB | Warn when a serialized payload exceeds this size in bytes of its UTF-8 text (a non-ASCII character counts 2 to 4 bytes); rate-limited to once per task name and payload kind per process. `None` disables |
| `payload.reject_bytes` | `int \| None` | `None` | Reject an enqueue whose serialized kwargs exceed this size in bytes of their UTF-8 text before anything is written. A schedule over this size fails scheduler start and `horsies check`. Results are never rejected — completed work is never destroyed over size. `None` (default) disables |

Coverage by boundary:

| Boundary | Warn | Reject |
|----------|------|--------|
| `.send()` / `.send_async()` kwargs | yes | yes — `Err(PAYLOAD_TOO_LARGE)` |
| Scheduled fires (TaskSchedule kwargs) | yes | yes — the slot fails, logged via the schedule's enqueue-failure path |
| Workflow-node enqueues on a running flow (including `args_from` result injection) | yes | no — rejecting a mid-workflow node needs a defined node-failure path; deferred |
| Subworkflow child-start kwargs and stored workflow definitions | not yet checked | not yet checked |
| Task results at completion | yes | never — by design |

```python
from datetime import timedelta
from horsies import PayloadPolicy, OutageTolerance

AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=database,
    payload=PayloadPolicy(
        warn_bytes=1_048_576,      # warn above 1 MiB (default)
        reject_bytes=33_554_432,   # hard ceiling: reject above 32 MiB
    ),
)
```

Every claim ships the task's kwargs to a worker and the row's weight stays
in the table until retention removes it, so persistent oversized payloads
are usually better passed as references to external storage. Workloads
that intend large payloads raise or disable the thresholds and lose
nothing.

## Recovery Configuration

Override crash recovery defaults. The fields, their defaults and their ranges are on [Recovery Config](/horsies/configuration/recovery-config/#fields). The heartbeat timing rules are on [Timing Guidelines](/horsies/workers/heartbeats-recovery/#timing-guidelines).

```python
from datetime import timedelta
from horsies import RecoveryConfig, OutageTolerance

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=database,
    recovery=RecoveryConfig(
        # Claimer detection
        requeue_stale_claimed=True,
        claimed_stale_threshold_ms=120_000,     # 2 minutes
        claimer_heartbeat_interval_ms=30_000,   # 30 seconds

        # Runner detection
        fail_stale_running=True,
        running_stale_threshold_ms=300_000,     # 5 minutes
        finalizing_stale_threshold_ms=300_000,  # 5 minutes
        runner_heartbeat_interval_ms=30_000,    # 30 seconds

        # Check frequency
        check_interval_ms=30_000,               # 30 seconds
    ),
)
```

### Threshold Rules

`RecoveryConfig` raises `ConfigurationError` with code `HRS-204` when a threshold breaks a [timing rule](/horsies/workers/heartbeats-recovery/#rule-thresholds-hold-the-heartbeats). The error names the fields and the smallest valid value.

<!-- check: skip elided -- shows a wrong form next to the right one -->
```python
# Valid
RecoveryConfig(
    runner_heartbeat_interval_ms=30_000,  # 30s
    running_stale_threshold_ms=64_000,    # 64s = 2 x (30s + 2s)
    finalizing_stale_threshold_ms=60_000, # 60s (2x)
)

# Invalid - raises ConfigurationError (HRS-204)
RecoveryConfig(
    runner_heartbeat_interval_ms=30_000,  # 30s
    running_stale_threshold_ms=60_000,    # half is 30s: no time for a heartbeat to land
)
```

### Quick Tasks

```python
quick_recovery = RecoveryConfig(
    runner_heartbeat_interval_ms=10_000,   # 10 seconds
    running_stale_threshold_ms=40_000,     # 40 seconds
)
```

### Disable Recovery

```python
no_recovery = RecoveryConfig(
    requeue_stale_claimed=False,
    fail_stale_running=False,
)
```

Stale tasks then stay stuck until they are resolved by hand. See [Manual Recovery](/horsies/workers/heartbeats-recovery/#manual-recovery).

## Retention Configuration

How long records live, the retention classes and the partition settings are on [Retention Config](/horsies/configuration/retention-config/).

```python
from datetime import timedelta
from horsies import AppConfig, OutageTolerance, RetentionConfig

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=database,
    retention=RetentionConfig(
        queue_retention={
            'emails': timedelta(days=7),
            'audit': None,
        },
        terminal_record_retention_hours=24 * 90,
        retention_periods=(timedelta(days=365),),
    ),
)
```

### Retention per Queue

`queue_retention` maps a queue name to a `timedelta` of whole days, or to `None` to keep the records of the queue forever.

```python
retention = RetentionConfig(
    queue_retention={
        'emails': timedelta(days=7),     # noisy, short-lived
        'reports': timedelta(days=90),
        'audit': None,                   # keep forever
    },
)
```

### Periods a Send Chooses

List each finite period that a send asks for and no queue maps. The send is in [Send With a Listed Retention Period](/horsies/tasks/sending-tasks/#send-with-a-listed-retention-period).

```python
RetentionConfig(
    retention_periods=(timedelta(days=365), timedelta(days=2)),
)
```

## Resilience Configuration

Configure the retry and backoff of the worker and of the scheduler start, and NOTIFY fallback polling. The fields and their ranges are on [Resilience](/horsies/workers/worker-architecture/#resilience). The scheduler start uses the same rule: see [Scheduler Overview](/horsies/scheduling/scheduler-overview/#start).

```python
from datetime import timedelta
from horsies import WorkerResilienceConfig, OutageTolerance

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=database,
    resilience=WorkerResilienceConfig(
        database_retry_initial_ms=500,      # initial backoff on DB errors
        database_retry_max_ms=30_000,       # backoff cap
        database_retry_max_attempts=0,      # 0 = retry forever
        notify_poll_interval_ms=5_000, # poll fallback when NOTIFY is silent
    ),
)
```

## Schedule Configuration

Enable scheduled tasks:

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from horsies import ScheduleConfig, TaskSchedule, DailySchedule, OutageTolerance
from datetime import time, timedelta

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(...),
    schedule=ScheduleConfig(
        enabled=True,
        check_interval_seconds=1,
        schedules=[
            TaskSchedule(
                name="daily-cleanup",
                task_name="cleanup_old_data",
                pattern=DailySchedule(time=time(3, 0, 0)),
            ),
        ],
    ),
)
```

See [Scheduler Overview](../../scheduling/scheduler-overview) for details.

## Validation

`AppConfig` validates consistency at creation:

- CUSTOM mode requires non-empty `custom_queues`
- DEFAULT mode must not have `custom_queues`
- Queue names must be unique
- Each queue name must be non-empty, must have no leading or trailing whitespace, and must be at most 52 bytes of UTF-8 text (`ConfigurationError` `HRS-200`). A queue's NOTIFY channel is `task_queue_<name>`, and PostgreSQL refuses a channel name over 63 bytes
- The `tasks` of a `ClusterCap` must be positive
- `prefetch_buffer` must be non-negative
- `claim_lease_ms` is required when `prefetch_buffer > 0`
- `claim_lease_ms` is optional when `prefetch_buffer = 0` (overrides the default 60s lease)
- A `ClusterCap` cannot be combined with `prefetch_buffer > 0`
- Each claim value is within the bound of the worker: `prefetch_buffer`, the `tasks` of a `ClusterCap` and each queue's `max_concurrency` are at most 2,147,483,647, and `claim_lease_ms` and `max_claim_renew_age_ms` are at most 4,294,967,295. A larger value is refused with the code of its field: `HRS-202` for `prefetch_buffer`, `claim_lease_ms` and `max_claim_renew_age_ms`, `HRS-201` for `cluster_wide_cap.tasks`, `HRS-200` for `custom_queues[i].max_concurrency`
- `payload.warn_bytes` and `payload.reject_bytes` are at most 18,446,744,073,709,551,615 (`ValidationError`)
- Each worker profile has a valid name, at least one child, claim limits at or below its capacity (seats + `prefetch_buffer`; one seat per isolated child), and, when it sets `ParentPool(max_size=PoolSize(connections=N))`, an N of at least 3 (`PARENT_POOL_MIN_CONNECTIONS`). Each error names the profile and the field path (`ConfigurationError` `HRS-218`). Every profile is validated, not only the one a worker starts with

Multiple validation errors within the same phase are collected and reported together (compiler-style), rather than stopping at the first error.

## Startup Validation (`app.check()`)

Use `app.check()` to run phased validation before starting a worker or scheduler. This is the programmatic equivalent of the [`horsies check`](/horsies/cli/#horsies-check) CLI command.

```python
report = app.check(live=True)
if report.has_errors():
    for refusal in report.refusals:
        print(refusal)
else:
    print("All validations passed")
```

**Signature:**

<!-- check: skip elided -- pseudo-code or a signature, not valid Python -->
```python
def check(self, *, live: bool = False) -> ValidationReport
```

**Phases:**

| Phase | What it validates | Gating |
|-------|-------------------|--------|
| 1. Config | `AppConfig`, `RecoveryConfig`, `ScheduleConfig` and worker profile consistency | Validated at construction (implicit pass) |
| 2. Task imports | Imports all discovered task modules, collects import/registration errors | Errors stop progression to Phases 4-6 |
| 3. Workflows | `GraphWorkflowSpec` DAG validation (triggered during module imports) | Collected alongside Phase 2 |
| 3.1 Workflow definitions | Imported `WorkflowDefinition` subclasses declare a valid `definition_key` | Errors stop progression to Phases 3.2-6 |
| 3.2 Workflow builders | Executes `@app.check_workflow_builder` functions, validates returned specs | Errors stop progression to Phases 3.3-6 |
| 3.3 Undecorated builders | Detects top-level functions returning `GraphWorkflowSpec` without `@app.check_workflow_builder` | Errors stop progression to Phases 5-6 |
| 5. Runtime policy safety | Validates retry/exception-mapper policy metadata after imports | Errors stop progression to Phase 6 |
| 6. Broker (if `live=True`) | Connects to PostgreSQL and runs `SELECT 1` | Only runs if Phases 2-5 pass |
| 6.1 Worker connections (if `live=True`) | Compares each worker profile with the server connection limit (`HRS-219`). Skipped with no profiles or with `pgbouncer_transaction_mode=True`. See [Worker Profiles](../../workers/worker-profiles#connections) | Only runs if Phase 6 passes |

**Returns** an empty list when all validations pass, or a list of `HorsiesError` instances with Rust-style formatting.

**CLI equivalent:**

```bash
horsies check myapp.instance:app        # Phases 1-5
horsies check myapp.instance:app --live  # Phases 1-6.1
```

### `@app.check_workflow_builder`

Register workflow builder functions for check-phase validation. For full API reference and examples, see [Workflow API — @app.check_workflow_builder](/horsies/concepts/workflows/workflow-api/#appcheck_workflow_builder).

### Guarantee Model

`horsies check` has two validation paths with different guarantee levels:

**Strong guarantee (decorated builders):** Functions registered with `@app.check_workflow_builder` are executed during check. Every `GraphWorkflowSpec` they produce is fully validated — DAG structure, kwargs against function signatures, `args_from` type compatibility, missing required params, `definition_key`, and more. For the exercised builder cases, this catches structural workflow validity errors before runtime.

**Best-effort (undecorated builder detection):** Check also scans discovered task modules for top-level functions whose return type annotation is `GraphWorkflowSpec` but lack the `@app.check_workflow_builder` decorator. These produce HRS-030 check errors. This detection is heuristic:

- It only scans modules directly listed in `discover_tasks()`, not sub-modules of discovered packages.
- Functions re-exported in `__init__.py` from sub-modules may not be detected.

HRS-030 is a safety net, not an absolute proof that no undecorated builders exist.

### CI Playbook

For deterministic, high-confidence workflow validity in CI:

1. Decorate every workflow entrypoint with `@app.check_workflow_builder(...)`.
2. For parameterized builders, provide `cases=` that cover all meaningful branches and shapes.
3. Ensure all builder modules are imported by the app used in `horsies check` (no hidden or dynamic registration paths).
4. Run `horsies check` in CI and fail the pipeline on any errors.
5. Treat HRS-030 as additional lint signal, not the primary guarantee mechanism.

## Example Configurations

The limits that these configs set are on [Concurrency](/horsies/workers/concurrency/).

### Single Worker, Simple

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from datetime import timedelta
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(...),
)
```

```bash
horsies worker myapp.instance:app --profile default
```

The `default` profile holds `isolated=IsolatedChildren(count=8)`.

### Multi-Worker with Global Cap

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from datetime import timedelta
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    cluster_wide_cap=ClusterCap(tasks=20),
    database=PostgresConfig(...),
)
```

```bash
# Machine 1
horsies worker myapp.instance:app --profile default

# Machine 2
horsies worker myapp.instance:app --profile default

# Total: 16 children (8 each), but max 20 RUNNING tasks cluster-wide
```

### Priority Queues with Rate Limiting

<!-- check: skip elided -- ... stands for a config shown on other pages -->
```python
from datetime import timedelta
config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name="stripe", priority=1, max_concurrency=3),
        CustomQueueConfig(name="email", priority=50, max_concurrency=10),
        CustomQueueConfig(name="reports", priority=100, max_concurrency=2),
    ],
    cluster_wide_cap=ClusterCap(tasks=15),
    database=PostgresConfig(...),
)
```

## Logging Configuration

Log the configuration (with masked password):

```python
import logging
logger = logging.getLogger("myapp")

config.log_config(logger)
```

Output:

```
AppConfig:
  queue_mode: DEFAULT
  database:
    database_url: postgresql://user:***@localhost/db
    pool_size: 5
    max_overflow: 10
  recovery:
    requeue_stale_claimed: True
    ...
```
