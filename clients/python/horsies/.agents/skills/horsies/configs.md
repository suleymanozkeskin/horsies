# horsies — Configuration

Detailed reference for all configuration types, validation rules, CLI commands,
and environment variables.

## AppConfig

Root configuration passed to `Horsies(config=AppConfig(...))`.
Pydantic `BaseModel`, frozen after construction.
Every config model (`AppConfig`, `PostgresConfig`, `RecoveryConfig`, `PayloadPolicy`, `CustomQueueConfig`, `RetentionConfig`, `WorkerResilienceConfig`, `ScheduleConfig`, `TaskSchedule`, the schedule patterns, and the worker profile types) refuses unknown keys: a misspelled field raises `ValidationError` with the type `extra_forbidden`.

```python
from datetime import timedelta
from pydantic import SecretStr

from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig

app = Horsies(config=AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr("postgresql://user:pass@host/db")),
))
```

`database_url` and the `url` of `SessionDatabaseSeparate` are `SecretStr` fields: a plain
string validates at runtime, but strict type checkers reject it — wrap with
`pydantic.SecretStr` explicitly.

### Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `queue_mode` | `QueueMode` | `DEFAULT` | `DEFAULT` or `CUSTOM` |
| `custom_queues` | `list[CustomQueueConfig] \| None` | `None` | Required if `CUSTOM` mode |
| `database` | `PostgresConfig` | required | Database connection config |
| `database_outage_tolerance` | `NoOutageTolerance \| ToleratedOutage` | required | `OutageTolerance.none()` (no result is held through an outage) or `OutageTolerance.tolerate(duration=timedelta(...), held_results_budget=ByteSize.mebibytes(n))`. See [Outage tolerance](#outage-tolerance) |
| `idempotency_key_horizon` | `timedelta` | required | How long an idempotency key holds its task after the task ends: 1 microsecond to 1825 days, at most the retention period of each task's history record. `@app.task(..., idempotency_key_horizon=...)` and `IdempotencyKey(key, horizon=...)` replace it |
| `cluster_wide_cap` | `ClusterCap \| NoClusterCap` | `NoClusterCap()` | Max RUNNING tasks across the cluster: `ClusterCap(tasks=N)`, N >= 1, or `NoClusterCap()` |
| `prefetch_buffer` | `int` | `0` | 0 = hard cap; >0 = soft cap with lease |
| `claim_lease_ms` | `int \| None` | `None` | Claim lease duration; None uses default 60s |
| `max_claim_renew_age_ms` | `int` | `180_000` (3 min) | Max age of CLAIMED task that heartbeat will renew |
| `payload` | `PayloadPolicy` | `PayloadPolicy()` | Payload-size guardrail (warn/reject thresholds) |
| `recovery` | `RecoveryConfig` | `RecoveryConfig()` | Stale task detection and automatic recovery |
| `retention` | `RetentionConfig` | `RetentionConfig()` | How long records live; partition coverage and pruning |
| `resilience` | `WorkerResilienceConfig` | `WorkerResilienceConfig()` | Worker retry behavior |
| `schedule` | `ScheduleConfig \| None` | `None` | Recurring task schedules |
| `exception_mapper` | `ExceptionMapper` | `{}` | Global exception-to-error-code mapping |
| `default_unhandled_error_code` | `str` | `"UNHANDLED_EXCEPTION"` | Must be `UPPER_SNAKE_CASE` |
| `resend_on_transient_error` | `bool` | `False` | Auto-resend transient ENQUEUE_FAILED |
| `tracing` | `OtelTracing \| NoTracing` | `NoTracing()` | `OtelTracing()`: spans of the sends and of each attempt, and producer metrics, through the OpenTelemetry API; `parentage=ChildOfSend()` (default) or `LinkedToSend()`; `worker_ended_spans=WorkerEndedSpans.MAKE_SPANS` (default: the handler child makes the span of each attempt that the worker ended) or `NO_SPANS`; needs `horsies[otel]`, else HRS-220. `NoTracing()` imports no `opentelemetry` |
| `log_format` | `LogFormat` (`TextLogs \| JsonLogs`) | `TextLogs()` | Format of the horsies log records; `JsonLogs()`: one JSON object per line |
| `worker_profiles` | `dict[str, WorkerProfile]` | `{}` | Named worker settings; `horsies worker <app> --profile <name>` runs one. See [Worker profiles](#worker-profiles) |

### Outage tolerance

`database_outage_tolerance` is required; it has no default.
- `OutageTolerance.none()`: the worker holds no result through an outage.
- `OutageTolerance.tolerate(duration=..., held_results_budget=...)`: the worker rides through an outage of `duration` (whole milliseconds, 1 ms to 3,600,000 ms) and holds finished results up to `held_results_budget` (`ByteSize.bytes`, `.kibibytes`, `.mebibytes` or `.gibibytes`; 1 byte to 16 GiB). A value outside its bound raises `OUTAGE_TOLERANCE_INVALID` (HRS-230).
- `WorkerProfile(held_results_budget=ByteSize...)` replaces the budget for one profile. With `none()` it raises `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` (HRS-231).
- Regain bound `RB = T + O`: `T` is the duration (0 for `none()`), `O` = 5 s + 2 x (connect timeout x hosts of the session URL) + 5 s + 5 s. A peer judges a worker gone after `RB` + 15 s.
- With `recovery.fail_stale_running` on, the worker refuses to start when half of `running_stale_threshold_ms` is below `O` (`WINDOW_BELOW_REGAIN_FLOOR`, HRS-229; the message gives the minimum) or when `T` is above `min(max(0, W - I - E - R), W - O)` (`OUTAGE_TOLERANCE_ABOVE_MAXIMUM`, HRS-228; the message gives the maximum). `W` is half of `running_stale_threshold_ms`, `I` the runner heartbeat interval, `E` = 10 s, `R` = min(5 s, `I`). Defaults, one host: `O` = 35 s, largest `T` = 105 s.

### Validation Rules

**Queue mode (HRS-200):**
<!-- members: QueueMode -->
- `DEFAULT`: `custom_queues` must be `None`.
- `CUSTOM`: `custom_queues` must be non-None, non-empty, with unique names.

**Cluster cap (HRS-201):**
- Must be > 0 when set.
- Mutually exclusive with `prefetch_buffer > 0` (cluster cap requires hard cap mode).

**Prefetch (HRS-202):**
- Must be >= 0.
- When > 0, `claim_lease_ms` must be explicitly set (not None) and > 0.
- Effective lease must be >= 2x `recovery.claimer_heartbeat_interval_ms`.
- `max_claim_renew_age_ms` must be > 0 and >= effective lease.

**Exception mapper (HRS-209):**
- Keys must be `BaseException` subclasses.
- Values must match `^[A-Z][A-Z0-9_]*$`.
- Values that look like exception class names (e.g., `"TimeoutError"`) are rejected.

**Worker profiles (HRS-218):** every profile is checked, and each error names
the profile and the field path, e.g. `worker_profiles['batch'].claim.claimed_per_worker`.
- Name: 1-64 characters of letters, digits, `_`, `.`, `-`; not starting with `.` or `-`.
- At least one child.
- Each `ClaimLimits` `TaskLimit` at or below the capacity: the sum of the claim budgets (the children, with isolated children only) + `prefetch_buffer`.
- `pool=ParentPool(max_size=PoolSize(connections=N))` has N at least 3.

## Worker profiles

A worker starts with `horsies worker <app> --profile <name>`. `--profile` is
required; there is no default profile. A missing or unknown name exits 1 before
the app check and before any child starts, and lists the defined names.

```python
from datetime import timedelta

from horsies import (
    ChildPreload, ClaimLimits, IsolatedChildren, IsolatedRecycle,
    MemoryLimit, NoTaskLimit, SharedAsyncChildren, SharedRecycle, TaskLimit,
    WorkerProfile,
)

worker_profiles = {
    'default': WorkerProfile(isolated=IsolatedChildren(count=4)),
    'batch': WorkerProfile(
        isolated=IsolatedChildren(
            count=8,
            recycle=IsolatedRecycle(after=TaskLimit(tasks=500), above=MemoryLimit(mb=1024)),
        ),
        claim=ClaimLimits(per_queue_per_pass=TaskLimit(tasks=4), claimed_per_worker=NoTaskLimit()),
        drain_timeout=timedelta(seconds=120),
        preload=ChildPreload.APP,
    ),
    'io': WorkerProfile(
        isolated=IsolatedChildren(count=2),
        shared_async=SharedAsyncChildren(
            count=4,
            seats=25,
            recycle=SharedRecycle(after_per_seat=TaskLimit(tasks=200)),
        ),
    ),
}
```

| Type | Field | Default | Bounds / meaning |
|---|---|---|---|
| `WorkerProfile` | `isolated` | `NoIsolatedChildren()` | `IsolatedChildren` or `NoIsolatedChildren` |
| `WorkerProfile` | `shared_async` | `NoSharedAsyncChildren()` | `SharedAsyncChildren` or `NoSharedAsyncChildren` |
| `WorkerProfile` | `shared_thread` | `NoSharedThreadChildren()` | `SharedThreadChildren` or `NoSharedThreadChildren`; at least one child of any mode is required |
| `WorkerProfile` | `pool` | `ParentPool()` | The pool of the worker process, which writes the outcome of each task; no overflow |
| `WorkerProfile` | `claim` | `ClaimLimits()` | Claim limits |
| `WorkerProfile` | `drain_timeout` | `timedelta(seconds=300)` | Above 0, at most 24 h; then running children are killed |
| `WorkerProfile` | `preload` | `ChildPreload.LIBRARY` | `LIBRARY`, `APP` or `NONE`; see [Child process model](#child-process-model) |
| `IsolatedChildren` | `count` | required | 1-1024 children, one task at a time each |
| `IsolatedChildren` | `recycle` | `IsolatedRecycle()` | See [Child process recycling](#child-process-recycling) |
| `IsolatedChildren` | `pool` | `IsolatedPool()` | The sync connection pool of each child |
| `IsolatedChildren` | `task_send_pool` | `PoolSize(connections=2)` | Pool of the app broker that task code opens in each child when it sends, per event loop; no overflow |
| `IsolatedRecycle` | `after` | `TaskLimit(tasks=100)` | `TaskLimit` or `NoTaskLimit` |
| `IsolatedRecycle` | `above` | `NoMemoryLimit()` | `MemoryLimit(mb=N)` or `NoMemoryLimit` |
| `SharedAsyncChildren` | `count` | required | 1-1024 children |
| `SharedAsyncChildren` | `seats` | required | 1-1000 `SHARED_ASYNC` tasks at once per child |
| `SharedAsyncChildren` | `recycle` | `SharedRecycle()` | When a shared child is replaced |
| `SharedAsyncChildren` | `pool` | `SharedPool()` | The async connection pool of each child, shared by its seats |
| `SharedAsyncChildren` | `executor` | `ExecutorThreadsFromSeats()` | Threads of the default executor of the loop: `ExecutorThreads(threads=N)` (1-256) or derived from the seats; a start hook that sets its own default executor wins |
| `SharedAsyncChildren` | `task_send_pool` | `PoolSize(connections=2)` | As for `IsolatedChildren`; the seats share it |
| `SharedThreadChildren` | `count` | required | 1-1024 children |
| `SharedThreadChildren` | `seats` | required | 1-256 `SHARED_THREAD` tasks at once per child, one OS thread each |
| `SharedThreadChildren` | `recycle` | `SharedRecycle()` | When a shared child is replaced |
| `SharedThreadChildren` | `pool` | `SharedPool()` | The sync connection pool of each child, shared by its seat threads |
| `SharedThreadChildren` | `task_send_pool` | `PoolSize(connections=2)` | As for `IsolatedChildren`; the seat threads share it |
| `IsolatedPool` | `min_size` | `0` | 0-1000 connections kept open; 0 opens on first use |
| `IsolatedPool` | `max_size` | `PoolSize(connections=1)` | `PoolSize(connections=N)`, 1-1000; an isolated child writes one statement at a time, so 1 is enough |
| `IsolatedPool` | `pre_ping` | `False` | Check each connection on checkout: one round trip each. Each child write is one statement in autocommit; with the check off a dead connection fails that write (RUNNING update: `OWNERSHIP_UNCONFIRMED`, the worker returns the task to the queue with no attempt charged) |
| `SharedPool` | `min_size` | `0` | 0-1000 connections kept open |
| `SharedPool` | `max_size` | `PoolSizeFromSeats()` | `PoolSize(connections=N)` or derived from the seats |
| `SharedPool` | `pre_ping` | `False` | As for `IsolatedPool` |
| `ParentPool` | `max_size` | `PoolSizeFromSeats()` | `PoolSize(connections=N)`, N at least 3 (below fails with HRS-218), or derived from the seats of the whole profile |
| `SharedRecycle` | `after_per_seat` | `TaskLimit(tasks=100)` | Replace after `tasks × seats` tasks; `NoTaskLimit` |
| `SharedRecycle` | `above` | `NoMemoryLimit()` | RSS limit of the child, read after each task |
| `ClaimLimits` | `per_queue_per_pass` | `NoTaskLimit()` | Most tasks one claim pass takes from one queue |
| `ClaimLimits` | `claimed_per_worker` | `NoTaskLimit()` | Most CLAIMED tasks the worker holds; no limit = capacity |
| `TaskLimit` | `tasks` | required | 1-2,147,483,647 |
| `MemoryLimit` | `mb` | required | 1-16,777,216 |

The number of children is `WorkerProfile.child_count()`, the sum over modes;
`WorkerProfile.seat_count()` is one per isolated child plus `seats` per shared
child, and the claim limits are checked against it plus `prefetch_buffer`
(HRS-218). Three modes: isolated (one task per child), shared async (up to
`seats` `SHARED_ASYNC` tasks as coroutines per child) and shared thread (up to
`seats` `SHARED_THREAD` tasks per child, one seat thread each); see the tasks
skill. A worker with no shared children of a class runs the tasks of that
class in isolated children. A shared async child opens one async pool, and a
shared thread child one sync pool that its seat threads share; each child
counts the resolved `pool.max_size` of its mode in HRS-219. A derived size is
`min(cap, max(floor, ceil(seats / seats_per_unit)))` with per-kind constants in
`horsies.core.models.child_sizing` (shared async pool: 10 seats per
connection, cap 40; shared thread pool: 10 seats per connection, cap 26;
floor 2; shared async executor: 1 seat per thread, floor 2, cap 32). A child
pool keeps about `2 x tasks per second x (RTT + server time)` connections busy
(2 writes per task); the defaults are the measured knees at 3.5 ms RTT and
leave more than a local database needs. The pool of the worker process
(`WorkerProfile.pool`) derives from `seat_count()`: 10 seats per connection,
floor 5, cap 20; it has no overflow and counts in HRS-219 as
`parent pool max_size N`. A `PoolSize` below 3 fails with HRS-218: under load
the claim loop holds 1 connection, and 2 stay free for the reaper (gate
session and pass body) and the other users. The batched success write and the
writes of failures and retries run in the core of the worker process, on a
pool of the same `max_size`: the batched success write runs at most
`max_size - 2` flushers, so 2 stay free there. Plain successes are written
in batches and use few connections; failures, retries and workflow nodes are
written per task.
Set `pool=ParentPool(max_size=PoolSize(connections=N))` for a high RTT or many
failures, retries or workflow nodes. Task code that sends opens the
`task_send_pool` of its child kind (default 2) per event loop; HRS-219 states
it but does not compare it. A `min_size`
above the resolved `max_size` fails with HRS-218. The worker start log line
states the resolved pool and task_send_pool of each kind, the executor
threads, and the resolved pool of the worker process. Boot also
warns (never refuses) when the sum over modes of `count × mb` is above the
usable memory (container limit or host RAM), and when one worker opens more
Postgres connections itself than the server has usable slots.

Claim budgets per execution class. A worker has one budget for each class it
runs children for; its capacity is the children (or shared seats) in service.
Routing: a class with its own children → its own budget; a shared class with no
children of its own → the `ISOLATED` budget, when the worker has isolated
children (more isolation than the row asks, never less); otherwise not claimed
(one log line at start names those classes; the worker still starts). Isolated
children never take a class that has children of its own. Priority holds within
one class: each (queue, class) is its own stream; a budget of several classes
reads their merge in `(priority, enqueued_at, id)` order. The taken count of a
budget is the greater of this worker's RUNNING + live CLAIMED rows of its
classes and the children or seats of the budget that are taken on the worker
(a run whose row recovery moved keeps its child or seat until its child can no
longer run it). A pass takes no row of a task that a child of the worker runs
or may still run, until the child's exit is seen.
Worker capacity (for HRS-218 and `claimed_per_worker`) = sum over budgets +
`prefetch_buffer`; with isolated children only, the sum is `count`, and every
class goes to the `ISOLATED` budget. `ClaimLimits` apply to the worker as a
whole; soft cap mode lets each budget prefetch up to `prefetch_buffer`, within
the worker total.
In soft cap mode a claimed row of a capped queue starts only while the queue's
RUNNING rows plus the rows that the worker started and that are not RUNNING yet
are under `max_concurrency`, and a child that runs rows of its class has a free
slot or seat at that moment (checked once per claim pass); the other rows wait,
CLAIMED, and return to the queue when the worker stops.
A claimed row of a shared class whose registered task here has another class
(e.g. `SHARED_ASYNC` row, function now `def`) is written `ISOLATED`, returned to
`PENDING` with the claim fence, and logged. `horsies_worker_states.class_capacity`
(v55) holds `{budget: {"capacity": N, "serves": [classes]}}`.

Removed flags and their fields: `--processes` → `IsolatedChildren.count`;
`--max-tasks-per-child` → `IsolatedRecycle.after`; `--max-memory-per-child-mb`
→ `IsolatedRecycle.above`; `--max-claim-batch` → `ClaimLimits.per_queue_per_pass`;
`--max-claim-per-worker` → `ClaimLimits.claimed_per_worker`; `--drain-timeout`
→ `WorkerProfile.drain_timeout`; `--child-preload` → `WorkerProfile.preload`.
Old `0` (no limit / auto) is `NoTaskLimit()`; old memory-off is `NoMemoryLimit()`.

## Horsies App Methods

Methods on the `Horsies` instance beyond `@app.task(...)` and `app.workflow(...)`:

```python
# Register task modules for worker discovery (records paths, no I/O)
app.discover_tasks(["myapp.tasks", "myapp.jobs.tasks"])

# Glob patterns — expand first, then discover
paths = app.expand_module_globs(["src/**/*_tasks.py"])
app.discover_tasks(paths)

# Get the configured PostgresBroker (for monitoring/introspection)
broker = app.get_broker()

# List registered task names
names = app.registered_task_names()  # list[str]

# Per-child-process hook: sync zero-arg fn, runs once in every worker child
# (after task imports, before horsies' own child pool). Use for rebinding
# app-owned engines to a worker-specific pool policy.
@app.on_child_start
def reset_db_for_child() -> None: ...

hooks = app.get_child_start_hooks()  # list[ChildStartHook]

# Per-shared-async-child hook: async zero-arg fn, runs on the event loop of
# each shared async child, before its first task. Build long-lived async
# clients here; isolated children do not run it.
@app.on_shared_async_child_start
async def open_clients() -> None: ...

async_hooks = app.get_shared_async_child_start_hooks()  # list[SharedAsyncChildStartHook]

# Event handler: a def or an async def function that takes one event type of
# horsies.telemetry. The worker runs it in its handler child, never with tasks.
from horsies.telemetry import AttemptEnded

@app.on_event(AttemptEnded)
def log_attempt_end(event: AttemptEnded) -> None: ...

handlers = app.get_event_handlers()  # tuple[EventHandler, ...], registration order

# Handler child hook: sync zero-arg fn, runs once at the boot of the handler
# child, before its first event (set the OpenTelemetry SDK of the child here).
@app.on_handler_child_start
def configure_event_log() -> None: ...

handler_hooks = app.get_handler_child_start_hooks()  # list[HandlerChildStartHook]
```

`on_event` rules: one event type per handler; the union `AnyEvent`, a name or
any other value is `HRS-222`. The handler is a function or a bound method that
takes a call with one event, not a generator, and its event parameter names no
other event type (`HRS-223`). Its name is `module.qualname`: once per app
(`HRS-224`), at most 255 characters (`HRS-225`); at most 32 handlers
(`HRS-226`). Delivery is best effort and never touches a task: one thread and
one queue of 10,000 events per handler (an `async def` handler on the event
loop of its thread); a full queue drops for that handler only; a handler that
raises is counted and logged with its name, and gets the next event. The
worker counts `horsies.telemetry.handler.errors{handler}` and
`horsies.telemetry.handler.dropped{handler}`. At the stop the handlers get 2 s
for the events left.

`on_handler_child_start` rules: sync (`HRS-214` for an async function or a
value that is not callable); deduped by identity; each hook at most 10 s. A
hook that raises or hangs ends the handler child, which stays down until the
worker restarts; the worker runs its tasks on. The `on_child_start`
hooks do not run in the handler child. See website docs `workers/event-handlers`.

Worker-ended spans: with `OtelTracing()` (`worker_ended_spans=MAKE_SPANS`, the
default) the handler child makes the span of each attempt that the worker
ended (a timeout kill `TASK_TIMEOUT`, a blocked-loop kill, a lost child
`WORKER_CRASHED`, a kill or a loss of the child after an operator cancel
`TASK_CANCELLED`), whose child span never ended: `run <task_name>`, CONSUMER,
parent from the stored carrier, start at the placement, status ERROR with
`error.type`, `horsies.span.source = "worker"`. A shared run that its child
ended at the deadline is `AttemptEndReportedByChild` with
`ChildResultTimedOut`: its child span has `TASK_TIMEOUT`, and the handler
child makes none (one attempt, one span). For a workflow task the
handler child reads the node by the task id (one bounded core read, only for
these attempts, on one reader thread with a queue of at most 1,000 spans:
never on the event path) and sets `horsies.workflow.*`. A failed read, a
full queue and a span still queued at the stop leave them out; the worker
metric `horsies.spans.worker_ended.read_failures{reason}` (`read_failed`,
`not_read`) counts them. The worker then starts the handler child also
with no handler;
set the tracer provider in `on_handler_child_start`. `NO_SPANS` turns it off.

`on_shared_async_child_start` rules: the call must return a coroutine, read
without a call: an `async def` function, an object with an `async def`
`__call__`, a function with an awaitable return annotation, or a lambda
(checked when the child awaits it); anything else is `HRS-214`; runs
after the `on_child_start` hooks and the child's async pool; same 10 s
bound and fail-closed stop as the sync hooks (a hook that blocks the loop is
also ended); work it leaves running belongs to no task.

`on_child_start` rules: deduped by function identity; async functions
rejected (`HRS-214`); hooks fire on every child start including replacement
children, so bodies must be idempotent. Fail-closed: a raising or hung hook
(10s budget) exits the child with a dedicated code and the worker STOPS with
the hook named — it does not restart-loop. Engine rebind requires indirection
(task code reads via a `get_engine()` accessor; `Engine.poolclass` is fixed at
construction). See website docs `workers/child-process-hooks`.

### Tracing and Logs

`AppConfig(tracing=OtelTracing())` needs `pip install 'horsies[otel]'`
(`opentelemetry-api` 1.30 or later). The client uses the global tracer,
meter and propagator of the OpenTelemetry API. Set your SDK in each process
that sends, and in each worker child with `@app.on_child_start`:

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter


def set_up_tracing() -> None:
    provider = TracerProvider()
    provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
    trace.set_tracer_provider(provider)


@app.on_child_start
def set_up_child_tracing() -> None:
    set_up_tracing()
```

- Spans: `send <task_name>` (PRODUCER) around every database call of a
  send; `start <workflow_name>` (PRODUCER) per workflow start;
  `run <task_name>` (CONSUMER) per attempt in the worker child, after the
  RUNNING update. `ChildOfSend()` (default): the attempt span is a child of
  the send span; `LinkedToSend()`: a new trace with a link.
- The core stores the carrier of the global propagator with the trace id
  on the task row: at most 8 keys, a key 1 to 128 bytes of HTTP token
  characters, a value at most 1,024 bytes of printable ASCII, the JSON text
  at most 2,048 bytes. Over a bound: no carrier, the send goes on, one
  WARNING per process. A schedule run stores no carrier: each
  attempt is a new trace.
- `app.rerun_task_in_async(AppTransaction(connection, database=...), command, policy)`
  (blocking: `app.rerun_task_in`) opens no span: the new task
  stores the carrier of the caller's current context, so its attempt spans
  are children of the caller's span. No valid span, or `NoTracing()`: no
  carrier, and no `opentelemetry` import.
- Attempt attributes: `horsies.task.id`, `horsies.task.name`,
  `horsies.task.attempt` (from 1), `horsies.task.execution`,
  `horsies.queue`, `horsies.worker.id`, `messaging.*`; for a workflow task
  `horsies.workflow.id`, `horsies.workflow.node`, `horsies.workflow.root_id`.
  Status: unset for a value; ERROR with `error.type` = the error code;
  ERROR with `TASK_TIMEOUT` when the deadline of a shared run fired in its
  child before the body ended (the end that the child reports); ERROR with
  `TASK_CANCELLED` when an operator cancelled the run before the body
  ended; ERROR with `CLAIM_LOST` when the claim of the run was lost before
  the body ended (the worker writes no outcome for that attempt).
- An isolated task that the worker kills at `timeout_ms`, a blocked-loop
  kill and a lost child have no attempt span. A child flushes the tracer
  provider for at most 1 s at its stop.
- Producer metrics (global meter): `horsies.task.sent` (task, queue,
  result `ok` or the `TaskSendErrorCode` value), `horsies.task.send.duration`
  (queue).
- `AppConfig(log_format=JsonLogs())`: one JSON line per record with `ts`,
  `level`, `logger`, `message`, `process`, `task_id`, `task_name`,
  `attempt`, `trace_id`, `span_id`, `exc`. `TaskContextFilter` puts
  `task_id`, `task_name`, `attempt`, `trace_id`, `span_id` of the running
  task on each record (`None` outside a body); add it, with
  `JsonLogsFormatter`, to a handler of your own. The core's records of an
  attempt carry `task_id`, `attempt` and `trace_id` themselves.

See website docs `observability/tracing`, `observability/tracing-setup`,
`observability/logs`, `observability/log-setup`.

### Direct Broker Methods

`app.get_broker()` returns a `PostgresBroker` with methods for result retrieval and monitoring. All methods have sync and async variants.

**Result retrieval** (use when you have a task ID but no `TaskHandle`):

<!-- check: skip elided -- shows a wrong form next to the right one -->
```python
broker = app.get_broker()

# Typed result by ID — app-level API (broker.get_result(_async) was removed in 0.1.2).
# Returns ReadResult[Any, TaskError]: Ok(Succeeded(value)), Ok(Failed(task_error)),
# or Err(read_error) for a read that gave no outcome (ReadDatabaseError,
# ReadResultDeserializationError, ReadNoTypeAvailable, ReadWaitTimeout, ...).
read = await app.get_result_async("task-uuid", wait_ms=5000)
read = app.get_result("task-uuid", wait_ms=5000)  # sync

# Raw stored envelope, no typed decode — returns DatabaseResult[StoredResult | None]
raw = await broker.get_raw_result_record_async("task-uuid", wait_ms=5000)

# Fetch task metadata by ID — returns DatabaseResult[TaskInfo[dict[str, Json]] | None];
# info.result is ResultSlotNotRequested | ResultSlotNotStored | ResultSlotStored(envelope)
info = await broker.get_task_info_async("task-uuid", include_result=True)
info = broker.get_task_info("task-uuid", include_result=True)  # sync
```

**Monitoring** (async only): `get_stale_tasks(threshold_minutes=2)`, `get_expired_tasks()` (each `BoundedTaskList[StaleTaskRow]` / `BoundedTaskList[ExpiredTaskRow]`; the app has them too, sync and async), `mark_stale_tasks_as_failed()`, `requeue_stale_claimed()`, `terminate_orphaned_workflow_tasks()`. See website docs `monitoring/broker-methods` for full signatures.

**Schema install** (app, async + sync): `await app.install_schema_async()` / `app.install_schema()` runs the schema step of the app's handle now, the step that the first send runs otherwise; call it once at process start, before the first send. `Ok(SchemaInstalled(version))` (`MIGRATE_AND_VALIDATE`) or `Ok(SchemaInstallNotRun())` (`OBSERVE_ONLY`, `ASSUME_INITIALIZED`: the release line read only). `Err` is a `DatabaseSchemaInstallError`: `DatabaseReleaseLineNotYetAdvanced` (retryable; run `horsies upgrade` with this build), `DatabaseReleaseLineNewer` and `DatabaseReleaseLineSuperseded` (`to_line`; not retryable; run a build of the database's line), `DatabaseReleaseLineMigrationFailed` (not retryable; fix the cause that `version`, `sqlstate` and `failure` name, then run `horsies upgrade` with a build of `to_line`), `DatabaseOperationFailed` with `SCHEMA_INIT_FAILED` (every other failure); the sync form adds `DatabaseAsyncContext`. It never advances the release line.

**Health/liveness** (app, async + sync): `ping_database_async()` (DatabasePing latency, no schema statement), `ping_workers_async(target=PingTargetEveryWorker(), wait_ms=2_000, min_responses=MinResponsesFullWindow())` (list[WorkerPong] — active ping-pong; `wait_ms` is at most 60,000 (`INVALID_INPUT` above); `target=PingTargetWorker(worker_id)` pings one worker; `min_responses=MinResponsesAtLeast(1)` = fast liveness gate, returns on first reply), `list_worker_states_async()` / `get_worker_state_async(worker_id)` / `get_worker_state_history_async(worker_id, limit=WorkerHistoryLimitAllRetained())` (WorkerStateSnapshot, includes idle workers; `WorkerHistoryLimitNewest(count)` bounds the history; a read returns at most 10,000 snapshots: a larger count is `INVALID_INPUT`, and `AllRetained` is `INVALID_INPUT` for a worker that holds more), `get_stale_tasks_async(threshold_minutes)` / `get_expired_tasks_async()` (`BoundedTaskList` of `StaleTaskRow` / `ExpiredTaskRow`, at most 10,000 rows: `BoundedTaskListComplete(rows)` or `BoundedTaskListTruncated(rows, bound)`). `get_execution_class_coverage_async()` (ExecutionClassCoverage — fleet check: each (queue, class) with PENDING rows is StreamCoverageStateServed / StreamCoverageStateNoCapacity / StreamCoverageStateUnserved by live workers; the reaper logs unserved at error), `get_execution_class_report_async()` (ExecutionClassReport — oldest wait per pending (queue, class), budget capacity/in_flight/free per live worker). Replaces the retired `get_worker_stats()`. `WorkerStateSnapshot.memory_usage_mb` is the parent process only; `children_memory_mb` is the summed RSS of executor children (the memory-quota driver — use it to size `IsolatedRecycle.after` / `IsolatedRecycle.above`, and `SharedRecycle` for shared children). See website docs `monitoring/health-reads` (the methods) and `monitoring/worker-health` (what each read means).

## PostgresConfig

```python
from pydantic import SecretStr

from horsies import PostgresConfig

config = PostgresConfig(
    database_url=SecretStr("postgresql://user:pass@localhost:5432/mydb"),
)
```

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `database_url` | `SecretStr` | required | – | Scheme `postgresql://` or `postgres://` (HRS-203 otherwise) |
| `session_database` | `SessionDatabaseSameAsDatabaseUrl \| SessionDatabaseSeparate` | `SessionDatabaseSameAsDatabaseUrl()` | – | Where LISTEN and schema setup connect: `database_url`, or `SessionDatabaseSeparate(url=SecretStr(...))`, a direct/session-capable URL; separate is required when `database_url` is transaction-pooled |
| `pgbouncer_transaction_mode` | `bool` | `False` | – | Disable prepared statements for transaction-pooled `database_url`; requires a separate `session_database` |
| `pool_size` | `int` | `5` | 1 to 10,000 | Connection pool size (raise for high-throughput producers) |
| `max_overflow` | `int` | `10` | 0 to 10,000 | Extra connections beyond pool_size |
| `retain_rerun_input_default` | `bool` | `False` | – | App-level default for enqueue-time rerun-input retention; a per-task value overrides it and the resolved value is snapshotted at enqueue. A task enqueued without a retained input cannot be rerun later |
| `pool_timeout_seconds` | `int` | `30` | 0 to 4,294,967,295; `0`: a checkout does not wait | Seconds to wait for a connection |
| `pool_recycle` | `PoolRecycleAfterSeconds \| PoolRecycleNever` | `PoolRecycleAfterSeconds(seconds=1800)` | `seconds` 0 to 4,294,967,295 | When a pooled connection is replaced by its age: after `seconds`, or never |
| `pool_pre_ping` | `bool` | `True` | – | Ping a pooled connection at checkout when it waited in the pool for more than 1 s, in every pool but the worker process's |
| `worker_pool_pre_ping` | `bool` | `False` | – | Ping a pooled connection of the worker process at checkout when it waited in the pool for more than 1 s. Off: a one-statement write is one round trip, and a dead connection fails its first statement as a retryable connection error |
| `tcp_keepalives` | `TcpKeepalivesOn \| TcpKeepalivesOff` | `TcpKeepalivesOn()` | – | TCP keepalives on every connection of the core: broker, child-process and listener connections |
| `TcpKeepalivesOn.idle_seconds` | `int` | `30` | 1 to 32,767 | Idle seconds before the first keepalive probe (as libpq `keepalives_idle`) |
| `TcpKeepalivesOn.interval_seconds` | `int` | `10` | 1 to 32,767 | Seconds between keepalive probes (as libpq `keepalives_interval`) |
| `TcpKeepalivesOn.probes` | `int` | `3` | 1 to 127 | Unacknowledged probes before the connection is dropped (as libpq `keepalives_count`) |
| `tcp_user_timeout` | `TcpUserTimeoutAfter \| TcpUserTimeoutSystemDefault` | `TcpUserTimeoutAfter(milliseconds=30000)` | `milliseconds` 1 to 2,147,483,647 | How long sent data may stay unacknowledged before the connection is closed (as libpq `tcp_user_timeout`), or the OS default |
| `echo` | `bool` | `False` | – | Echo SQL (debug only); bound values are not shown |

A pool value outside its range fails with HRS-213 (`CONFIG_INVALID_DATABASE_POOL`); `pool_size=0` and `max_overflow=-1` (no limit in SQLAlchemy) are refused, and the help says to give a number. A TCP value outside its range fails with HRS-215 (`CONFIG_INVALID_KEEPALIVE`), and the message names the field (`tcp_keepalives.probes`).

`database_url` and the `url` of `SessionDatabaseSeparate` take the scheme `postgresql://` or `postgres://` and name no driver; the core of horsies opens the database with its own driver, not libpq. A URL that names a driver (`postgresql+psycopg://`, `postgresql+psycopg2://`) is refused with HRS-203, and the error says to use `postgresql://`.

`worker_child_pool_min_size`, `worker_child_pool_max_size` and
`worker_child_pool_check` were removed in 0.7.0: each child kind has its own
`pool` in the worker profile (`IsolatedPool`, `SharedPool`). `worker_pool_size`
and `worker_max_overflow` were removed too: the worker process opens
`WorkerProfile.pool`, and task code in a child the `task_send_pool` of its
kind. A config that sets one fails at build with HRS-213, and the help names
the replacement.

horsies requires psycopg >= 3.3.7. psycopg >= 3.3.6 bounds the wait after an interrupted query (a cancelled asyncio
task, `KeyboardInterrupt`, `SystemExit`): a cancel request of at most 5 s, then
at most 5 s for the query, then it closes the connection. The 5 s limit on the
cancel request needs libpq 17+; with an older libpq the request has no limit (in
async code it runs in a default-executor thread, which a shared async attempt
waits for). `horsies[pg-binary]` bundles its own libpq; `psycopg.pq.version()`
reads the loaded version (`170000` = 17.0).

Every connection of a child pool is in autocommit. The RUNNING update of a
plain task and the finalizing marker are one statement each: one round trip
with `pre_ping` off. The RUNNING update of a workflow task and the
start of its node run in one transaction (BEGIN, update, node, COMMIT).

The seats of a shared child share the pool of the child (`SharedPool`, derived
from the seats by default) for the RUNNING update and the finalizing marker; a
seat waits up to
30 s for a connection, and a seat that gets none leaves its task claimed until
the claim lease returns it. Average connections in use = tasks per second of
the child x 2 writes x time of one write; keep the pool above it.

`tcp_keepalives` (default on) keeps idle pooled sockets warm so a server-side
or middlebox idle-reap is detected and recycled at the socket layer instead of
surfacing as a mid-query `OperationalError`. `pool_pre_ping`,
`worker_pool_pre_ping` and `pool_recycle` are checkout-time guards and cannot
catch a connection that dies in-flight. The pre-ping settings check only a
connection that waited in the pool for more than 1 s. The
keepalives apply to the broker pools, each child-process pool and the
LISTEN/NOTIFY listener. Without them, the
OS idle default (often 7200s) outlives a pooler's idle-reap window — e.g.
PlanetScale's PgBouncer reaps idle connections within ~1–2h. Disabling is rarely
needed; lower `TcpKeepalivesOn.idle_seconds` only for poolers that reap faster than 30s.

`tcp_user_timeout` (default 30000 ms) bounds a write to a dead connection.
Keepalives do not probe while sent data is unacknowledged, so without it a
pool health check on a connection that died without a reset blocks for the
kernel retransmission limit (about 15 minutes on Linux). It applies to the
broker pools, each child-process pool, and the LISTEN/NOTIFY listener. A
long query is not affected: the sent query is acknowledged while the client
waits for the result.

Workers do not use `pool_size` and `max_overflow`. The worker process opens
the resolved `WorkerProfile.pool` with no overflow; each child process creates
its own core pool bounded by the `pool` of its kind (`min_size..max_size`).
Direct Postgres budget for one worker is approximately:

```text
pool max_size (the pool of the worker process)
  + 2 listener/session connections
  + 1 runner heartbeat connection (the worker process writes the beats)
  + 1 liveness lock connection (on the session URL)
  + isolated children * isolated.pool max_size
  + shared async children * shared_async.pool max_size
  + shared thread children * shared_thread.pool max_size
  + task-code database connections
```

Task code that sends through the app opens the app's broker in its child: one
core pool of the `task_send_pool` of its child kind, for every thread and event
loop of the child. `horsies check --live` compares the number without task-code
connections for each worker profile with `max_connections` less the reserved
slots and reports `HRS-219`; the error states the task-send term with one
sending loop per child. A worker logs the same comparison at boot, as a
warning when it is above the usable slots.
Nothing is compared with `pgbouncer_transaction_mode=True`; then each worker
opens the sum above less the 2 listener connections and the liveness lock
connection as clients of the pooler,
and PgBouncer `max_client_conn` must hold the sum over workers.

Child DB connections are lazy by default (`min_size=0` in each pool). A child
inherits no database socket from the worker.

### Child process model

A worker owns one child process and one private socket per slot. On Linux a
preload parent imports code once and forks each child. Other platforms start
each child with `exec`. `WorkerProfile.preload` (`ChildPreload`) selects the mode:

| Mode | Imports before the fork | Effect |
|---|---|---|
| `library` (default) | Horsies and its dependencies | Each child still imports the app |
| `app` | Also the app | Module code runs once, hooks still run in every child, and the worker refuses to start if the import leaves a Python thread or a socket |
| `none` | No preload parent | Every child starts with `exec` |

8 children, real task work, Postgres in the loop. Memory is summed PSS:

| App | Mode | Next child, p50 | Memory |
|---|---|---:|---:|
| Small | `none` | 618 ms | 461 MiB |
| Small | `library` | 27 ms | 169 MiB |
| Small | `app` | 20 ms | 151 MiB |
| With pandas | `none` | 1,174 ms | 715 MiB |
| With pandas | `library` | 486 ms | 472 MiB |
| With pandas | `app` | 26 ms | 236 MiB |

With 4 children, the whole worker at start is 290 / 159 / 146 MiB on the small
app and 445 / 342 / 212 MiB with pandas (`none` / `library` / `app`).

Failures stay with one task:

- A timeout kills that child and the subprocesses in its session. A subprocess
  that calls `setsid` leaves the session and is not killed.
- A crash or an out-of-memory kill recovers that task only. Other tasks continue.
  On Linux each child sets its own `oom_score_adj` to 1000, so the kernel kills a
  child before the worker. The supervisor must keep the other processes alive
  after one kill: systemd `OOMPolicy=continue`; Kubernetes on cgroup v2 kubelet
  `singleProcessOOMKill: true`. Without it, one kill stops the whole unit or pod.
- The worker's death stops each child at once. A subprocess that a task started
  keeps running, because the child cannot act after a SIGKILL.
- SIGTERM to every process (Heroku, systemd `KillMode=control-group`) does not
  stop a running task. The worker drains it. Task subprocesses do get the signal.
- A dead preload parent stops no task. New children use `exec` until it is back.
- A child that cannot boot reports the cause. A cause that repeats (the app or
  a task module does not import, the child pool cannot be set up, an event
  loop that cannot be created for another cause than the errno values below, a
  spawn that the OS refuses with another errno such as ENOENT, a death with no
  report, not ready in 120 s) uses one of 3 attempts, then the worker exits
  non-zero. A failed `on_child_start` hook stops the worker at once.
- A child pool that cannot be set up and a child that is not ready in 120 s
  can clear after the first start, while another child of the same execution
  class serves: that child started the same code with the same settings.
  Then they take only that slot down, as the causes below do, and use no
  attempt. At the first start, or when only children of another class serve,
  they use an attempt.
- A cause that can clear (`OSError` EMFILE / ENFILE / ENOMEM / EAGAIN in any
  start step, the spawn and the event loop among them, or a refused thread)
  takes only that slot down: it takes no task, the claim budget leaves it out, and it
  boots again after 1, 2, 4 ... up to 60 s. It uses an attempt only when every
  other slot is down too; a failed boot while another slot is in service
  starts the count again, so only 3 attempts in a row stop the worker. The worker starts degraded when one child is ready
  and each other slot is down. `WorkerStateSnapshot.slot_health` names the
  slots that are down (`SlotHealthSlotsDown`).
- An outside SIGKILL of a booting replacement child uses no attempt while
  another child is serving. It does count at first start, and when no other
  child serves.

A child differs from a `multiprocessing` process: `parent_process()` returns
`None`, `current_process().name` is `horsies-child-<slot>`, and a `__main__:app`
locator is refused at start. In `ps`, a forked child shows the preload parent's
command line.

Choosing a mode: keep `library` unless memory is the limit. It shares Horsies and
its dependencies, so an app with heavy imports gains little: an app that imports
boto3, openai, google-genai, firebase-admin, and lxml, with 4 children, uses
651 MiB on 0.4.6, 575 MiB with `library`, and 298 MiB with `app`. Before `app`
goes to production, run it on staging with real calls to every client library
inside tasks. Passing the guard does not prove that a library works after a fork.

Traps with preload. Check each one before you change `WorkerProfile.preload`:

- **Import-time settings in `.env`:** `library` and `app` import psycopg,
  SQLAlchemy, and pydantic before the app runs, so `load_dotenv()` in the app is
  too late for `PSYCOPG_IMPL`. Put such a value in the process environment.
- **Monkeypatching:** a patch that must run before those imports, such as
  gevent, is too late. Use `preload=ChildPreload.NO_PRELOAD`.
- **Clients built at import (`app` only):** module code runs once, in the preload
  parent. Build a client in an `on_child_start` hook, which runs in every
  child after the fork.
- **Native threads (`app` only):** the guard sees Python threads and sockets. It
  does not see a BLAS pool or a gRPC client built at import, and those may hang
  or fail in a child.
- **Code reload (`app` only):** a recycled child is a new fork of the same preload
  parent, so it keeps the old code. New code needs a worker restart. With
  `library`, a recycled child still loads the app from disk, but it keeps the
  library code, so an in-place package upgrade needs a restart.
- **Counting children:** process-name greps such as `multiprocessing-fork` find
  nothing. A forked child shows `preload_main`, and there is one more process than
  the profile has children.
- **`children_memory_mb`:** it sums RSS, so with preload it counts each shared page
  once per child and reads above real use. Use it to see one child grow, and read
  the container or cgroup total for the footprint.
- **Stop window:** set `WorkerProfile.drain_timeout` below the supervisor's stop
  window. The default of 300 s is above Docker's 10 s, and above Kubernetes' 30 s.

### Child process recycling

Two limits in `IsolatedRecycle` recycle worker children to bound memory. Recycling is per-child and
staggered: each child has its own counter/threshold and is replaced
individually, never in lockstep. The worker decides, from the task count and
the RSS in each result. On Linux a recycle is cheap: with 10,000 no-op tasks and
8 children, `N=100` drains 803 tasks/s against 853 with recycling off, and with
`exec` it drains 437 against 819.

RSS counts pages shared with the preload parent. Set the memory limit against
RSS, and use the cgroup total or PSS for the real footprint.

**Count — `IsolatedRecycle.after`** (default `TaskLimit(tasks=100)`): recycle
each child after N tasks, returning retained memory (allocator high-water,
C-extension caches, leaks) to the OS.

- `TaskLimit(tasks=100)` (default): recycle every 100 tasks. No universal value —
  raise for high-throughput / connection-constrained apps (each recycle rebuilds
  the child DB pool), lower for memory-heavy tasks. Size against
  `children_memory_mb` (below).
- `NoTaskLimit()`: disabled — children live for the worker's lifetime.
- `TaskLimit(tasks=1)`: each task runs in a new child.

**Memory — `IsolatedRecycle.above`** (default `NoMemoryLimit()`): with
`MemoryLimit(mb=N)`, recycle a child once its own RSS is at or above N MB after
a real task finishes. The child reports its RSS
with each result; the worker stops only that child and starts a new one in its
slot.

- Retention guardrail, **not** a mid-task sandbox: the check is post-task, so a
  task can still exceed the threshold (or OOM) while running.
- Startup **baseline guard**: each child samples its settled baseline RSS (after
  `gc.collect()`); the worker hard-fails if the threshold is at or below the
  warmed baseline (the app does not fit the per-child budget) and warns within
  80% of it. A kind whose slots were all down at the start is checked when its
  first child becomes ready; a breach then stops the worker (drain, exit
  non-zero).
- `mb` from 1 to 16,777,216 — no fixed floor, the baseline guard is the real floor.
- At boot the worker warns (and still starts) when `count × mb` is above the
  usable memory: the cgroup limit when it is below the host RAM, else the
  host RAM. The cgroup is the one `/proc/self/cgroup` names (v1 memory group,
  else v2 group); its limit is the smallest `memory.limit_in_bytes` /
  `memory.max` of the group and its parents (`max` or no file = no limit),
  so a systemd `MemoryMax` or `--cgroupns=host` counts; without
  `/proc/self/cgroup`, the files at the mount point. The warning names the
  source: `container limit` or `host RAM`.

**Using both (OR semantics).** When both are set, a child exits when *either*
limit is reached. Recommended default for memory-quota deployments (containers,
PaaS dynos): memory as the primary guard, count as a high backstop for slow
leaks / connection churn that do not surface as RSS in time, tuned from
`children_memory_mb`:

```python
both_limits = WorkerProfile(
    isolated=IsolatedChildren(
        count=6,
        recycle=IsolatedRecycle(after=TaskLimit(tasks=500), above=MemoryLimit(mb=180)),
    ),
)
```

Memory-only — disable count explicitly:

```python
memory_only = WorkerProfile(
    isolated=IsolatedChildren(
        count=6,
        recycle=IsolatedRecycle(after=NoTaskLimit(), above=MemoryLimit(mb=180)),
    ),
)
```

Sizing: the per-child peak is `threshold + task_peak` (RSS is sampled after the
task that crosses the threshold, so the child holds the threshold plus that
task's working set), and children peak together. Budget `(threshold + task_peak)
× count + parent + headroom < quota`; tune from `children_memory_mb`.
Example — 1024 MB quota, 4 procs, ~80 MB task: threshold=300 → ~1249 MB peak
(over quota); threshold=200 → ~719 MB peak (within quota).

## QueueMode

<!-- check: skip elided -- shows the library definition, not user code -->
```python
class QueueMode(Enum):
    DEFAULT = 'default'
    CUSTOM = 'custom'
```

### DEFAULT

- Single `"default"` queue.
- No `queue` on `@app.task(...)` — passing one raises HRS-200.

### CUSTOM

- Named queues via `custom_queues`.
- Every `@app.task(...)` must include `queue` matching a configured queue.

## CustomQueueConfig

```python
from datetime import timedelta
from pydantic import SecretStr

from horsies import AppConfig, OutageTolerance, CustomQueueConfig, PostgresConfig, QueueMode

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name="critical", priority=1, max_concurrency=10),
        CustomQueueConfig(name="background", priority=50, max_concurrency=3),
    ],
    database=PostgresConfig(
        database_url=SecretStr("postgresql://user:pass@localhost:5432/mydb"),
    ),
)
```

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `name` | `str` | required | — | Unique queue name; non-empty, no leading or trailing whitespace, at most 52 bytes of UTF-8 text (HRS-200) |
| `priority` | `int` | `1` | 1–100 | 1 = highest, 100 = lowest |
| `max_concurrency` | `int \| None` | `5` | `>= 0` | Max simultaneous RUNNING tasks for this queue. `None` = uncapped (omitted from the worker's per-queue counting entirely); `0` = pause claiming; negative rejected |

Lower priority number = claimed first. `cluster_wide_cap` still applies as an upper bound.

## PayloadPolicy

Size guardrail for serialized payloads, checked as one integer comparison
against the already-serialized JSON string (no extra serialization pass).

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `warn_bytes` | `int \| None` | `1_048_576` (1 MiB) | >=1; None disables | Warn when a serialized payload exceeds this size in bytes of its UTF-8 text; rate-limited to once per (task_name, kind) per process |
| `reject_bytes` | `int \| None` | `None` (off) | >=1; None disables | Reject an enqueue whose serialized kwargs exceed this size in bytes of their UTF-8 text before anything is written. A schedule over this size fails scheduler start and `horsies check` |

Coverage: `.send()`/`.send_async()` kwargs warn and reject
(`Err(PAYLOAD_TOO_LARGE)`); scheduled fires warn and reject (slot fails
via the schedule's enqueue-failure logging); running-flow workflow-node
enqueues (including `args_from` injection) warn only; task results warn
only — results are never rejected. Subworkflow child-start kwargs are not
yet checked.

```python
from datetime import timedelta
from pydantic import SecretStr

from horsies import AppConfig, OutageTolerance, PayloadPolicy, PostgresConfig

AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr("postgresql://user:pass@host/db")),
    payload=PayloadPolicy(warn_bytes=1_048_576, reject_bytes=33_554_432),
)
```

## RecoveryConfig

Controls stale task detection and automatic recovery. Retention moved
to `AppConfig.retention` — see RetentionConfig below.

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `requeue_stale_claimed` | `bool` | `True` | — | Requeue tasks stuck in CLAIMED |
| `claimed_stale_threshold_ms` | `int` | `120_000` | 1s–1hr | Ms before CLAIMED task is stale |
| `terminate_orphaned_workflow_tasks` | `bool` | `True` | — | Cancel CLAIMED workflow tasks with no live workflow_task linkage (orphans) instead of requeuing forever |
| `fail_stale_running` | `bool` | `True` | — | Fail tasks stuck in RUNNING |
| `running_stale_threshold_ms` | `int` | `300_000` | 1s–2hr | Ms before RUNNING task is stale |
| `finalizing_stale_threshold_ms` | `int` | `300_000` | 1s–2hr | Ms a completed child may remain finalizing before recovery |
| `crashed_worker_recovery_grace_ms` | `int` | `10_000` | 0–1hr | Grace before recovering a terminal workflow task whose progression was not applied; `0` disables; not heartbeat-coupled |
| `check_interval_ms` | `int` | `30_000` | 1s–10min | Reaper poll cadence |
| `orphan_task_audit_interval_ms` | `int` | `60_000` | 1s–24hr | Ms between bounded orphan workflow-task audit pages; the audit runs only when `terminate_orphaned_workflow_tasks` is `True` |
| `runner_heartbeat_interval_ms` | `int` | `30_000` | 1s–2min | How often the worker process writes the heartbeats of its RUNNING tasks, from one thread that does not run on its event loop |
| `claimer_heartbeat_interval_ms` | `int` | `30_000` | 1s–2min | Heartbeat for CLAIMED tasks |
| `worker_state_snapshot_interval_ms` | `int` | `30_000` | 1s–1min | How often each worker inserts a monitoring snapshot row into `horsies_worker_states`. The cap is half the 120 s live window (`WORKER_STATE_LIVE_WINDOW_SECONDS`), so a running worker stays live when a snapshot write is late by up to half the window; a larger value fails with `HRS-204` |
| `finalization_quarantine_after_attempts` | `int` | `25` | 3–1000 | Recovery passes an unresolvable workflow-progression row may retain before its evidence moves to the quarantine table and discovery stops retrying it. A persistent raise counts too, and at the bound the workflow fails closed |
| `workflow_recovery_failure_limit` | `int` | `25` | 3–1000 | Reaper passes in which the recovery of a workflow may raise a persistent error before the workflow fails with `RUN_RECOVERY_LIMIT_REACHED`. A connection, lock or timeout error does not count. The count is stored. A pass that recovers the workflow with no persistent raise resets it |
| `no_capable_worker_grace_ms` | `int` | `900_000` | 0–24hr | How long a claimed task that no live worker can run (registers the name, claims the queue, serves the class, not stopping) waits for one: the task goes back to its queue, with a wait that grows up to 30 s, counted from its first such return. After the grace it fails with `WORKER_RESOLUTION_ERROR`; `0` fails it at its first such claim. The start of the task ends the wait. The returning worker's setting applies, so in a deploy the old workers' setting decides it |

**Manual passes:** four recovery passes of the reaper also have a `PostgresBroker` method that runs the pass on demand, also when its setting is off: `requeue_stale_claimed()` (`requeue_stale_claimed`), `mark_stale_tasks_as_failed()` (`fail_stale_running`), `terminate_orphaned_workflow_tasks()` (`terminate_orphaned_workflow_tasks`; one page), and `expire_pending_tasks()` (no setting: the reaper runs it on every pass).

**Removed in 0.5.0 — setting either fails config construction naming the
successor:** `heartbeat_retention_hours` (heartbeats live in hourly partitions
that drop whole) and `queue_terminal_record_retention_hours` (terminal task
records age by the retention class assigned at enqueue).

**Terminal task records are not covered by any of these fields.** They move to
the `horsies_task_history` archive at terminalization and age by the retention
class assigned at enqueue — the default is the immutable 30-day class, and
only an explicit `None` keeps a record forever. Whole partitions are dropped;
rows are never deleted individually.

Task records and their workflow record age **independently**: each task record
ages by its own class from its own terminal instant, and the workflow row ages
by `terminal_record_retention_hours`. Deleting a workflow also removes any
unconsumed progression evidence still waiting in its outbox — retention is
never held up by a stalled consumer.

### Constraints (HRS-204)

- With `fail_stale_running=True` (default): `running_stale_threshold_ms >= 2 * (runner_heartbeat_interval_ms + 2_000)`. The worker stops when no runner heartbeat lands for half of the threshold; that half holds one interval plus 2 s for the next heartbeat to land.
- With `fail_stale_running=False`: `running_stale_threshold_ms >= runner_heartbeat_interval_ms * 2`
- `finalizing_stale_threshold_ms >= runner_heartbeat_interval_ms * 2`
- `claimed_stale_threshold_ms >= claimer_heartbeat_interval_ms * 2`

The 2x factor ensures a task can miss one full heartbeat cycle without being incorrectly marked stale.

`runner_heartbeat_interval_ms` is also the deadline of each send of a task end. Set it long enough for the database to write one task result at peak load. With a shorter interval, each send of a large result can be cancelled until the end-write span ends; the reaper then ends the attempt with `WORKER_CRASHED`. A statement of several plain successes that the worker cancels at this deadline is written result by result, at once and on each later send.

### What the reaper does

Runs on `check_interval_ms` cadence:
0. Workers whose liveness lock no session holds: when two passes of one reaper find the lock of a worker free at the same generation, the later pass at least the worker's recorded regain bound plus 15 s after the earlier one (75 s for a row of a 0.8.x worker, which records no bound) (no pass between them finds it held or at another generation, and a read after the second pass finds the same generation), its RUNNING tasks are recovered as in 2 (if enabled) and its CLAIMED tasks requeued as in 1 (if enabled), whatever their heartbeats.
1. CLAIMED tasks without heartbeat for `claimed_stale_threshold_ms` → requeued to PENDING (if enabled).
2. RUNNING tasks without heartbeat for `running_stale_threshold_ms` → retry on `WORKER_CRASHED` policy or mark FAILED (if enabled). Recent `finalizing_at` suppresses this recovery.
3. Retention pruning every `retention_sweep_interval_seconds` seconds (default 5 min): deletes old worker_state rows (`worker_state_retention_hours`) and terminal workflow rows with their workflow task rows (`terminal_record_retention_hours`). Heartbeat rows and terminal task records are not deleted here; partition maintenance drops their expired partitions every `partition_maintenance_interval_seconds` seconds (default 15 min). Deletes run in `retention_delete_batch_size`-row batches (default 500, one transaction each) under a 60s per-pass budget; a larger backlog drains across consecutive passes.

**Runner heartbeats:** the worker process writes them for each RUNNING task whose child process runs and holds it, fenced on the worker and the claim generation; the child writes none. Only the beats sent since the task's `started_at` count, so a beat of an earlier attempt never counts for a retried task; a task with no such beat counts from `started_at`. A task that holds the GIL does not delay them, and they are written from a thread that runs no other work of the worker, so CPU-bound tasks need no extra margin while the worker process gets the CPU it asks for. Under a CPU limit of the container that the tasks fill, a beat lands later: with a limit of `L` CPUs, `N` busy children, a quota period `p` (100 ms by default) and `c` seconds of CPU per beat pass, it takes about `c × (N + 1) / L + p`; keep `running_stale_threshold_ms` at least `2 × (runner_heartbeat_interval_ms + that time)`. Beats end at the kill of the child, its exit, its finalizing mark, or the read of its result. The stale threshold is based on missing runner heartbeats, not total task duration.

**Fail-closed exit:** with `fail_stale_running=True` (default), if the heartbeat thread dies, or no heartbeat lands for half of `running_stale_threshold_ms`, the worker kills every child that holds a task, stops, and exits with code 1 (code 77 if it has not stopped within 120 s). So the reaper does not fail a task that still runs. The half counts from when the last heartbeat landed. Under a slow database, raise `running_stale_threshold_ms`. With `fail_stale_running=False`, or no recovery config, no reaper fails a RUNNING row: the worker logs failed writes (at most once per 60 s) and keeps running.

**Liveness lock:** each worker process holds a session advisory lock on one connection to the session URL, from before its first claim to the end of its stop, and confirms it every 5 s. Each acquisition writes a new generation for the worker id, so two losses of the lock with a hold between them do not count as one loss. A process that ends releases it, so the reaper recovers the tasks of a killed worker after its regain bound plus 15 s (1 to 2.5 minutes with the default thresholds, see the table in the heartbeats-recovery page) instead of `running_stale_threshold_ms`. With `fail_stale_running=True`, a worker that holds a task and whose lock is not held for its regain bound (`T + O`, see Outage tolerance) kills every child that holds a task and exits with code 79 at once. A paused worker keeps its connection and its lock.


## RetentionConfig

Reached as `AppConfig.retention`. Controls how long records live and how
their storage is prepared and reclaimed — a different question from
recovery, which is about work that went wrong.

Setting any of these on `RecoveryConfig` fails at construction naming
`AppConfig.retention.<field>`; there is no alias.

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `paused_workflow_cancel_after` | `timedelta \| None` | `None` | positive duration, at most 365,000 days | Age past which a PAUSED workflow is expired by policy (`WorkflowStatus.EXPIRED`); `None` disables the sweep. A longer age is refused with `CONFIG_INVALID_RETENTION`: the expiry subtracts the age from `now()`, and the result must stay inside PostgreSQL's timestamp range |
| `worker_state_retention_hours` | `int \| None` | `168` (7d) | 1–8760; None disables | Prune old worker_state rows |
| `terminal_record_retention_hours` | `int \| None` | `720` (30d) | 1–43800; None disables | Prune terminal **workflow** rows (`horsies_runs`, `horsies_graph_nodes`) |
| `history_leaf_horizon_days` | `int` | `3` | 2–14 | Complete future daily history partitions kept ahead of writes; 2 is the coverage-health red line |
| `heartbeat_leaf_horizon_hours` | `int` | `6` | 2–48 | Complete future hourly heartbeat partitions kept ahead of writes |
| `partition_maintenance_interval_seconds` | `int` | `900` | 60–3600 | Seconds between partition-maintenance passes (coverage ensure + pruning of expired partitions; no separate pruning knob exists) |
| `retention_sweep_interval_seconds` | `int` | `300` (5 min) | 30s–24h | Seconds between retention sweep passes |
| `retention_delete_batch_size` | `int` | `500` | 50–10000 | Rows per workflow-retention DELETE batch; each batch commits independently |
| `retention_periods` | `tuple[timedelta, ...]` | `()` | whole days 1–1825; no repeats | Finite periods a send may choose with `with_options(retention=...)` besides the 30-day default and the mapped periods; the maintenance owner registers the class of each at startup and every pass. A period is a minimum — leaves span one day, so a row survives between the period and the period plus one day |
| `queue_retention` | `dict[str, timedelta \| None]` | `{}` | whole days 1–1825, or None; see [`queue_retention`](#queue_retention) | Per-queue retention period; see [`queue_retention`](#queue_retention) |

### `queue_retention`

Maps a queue name to how long a task sent on that queue keeps its
history record. `None` keeps the record forever. A queue with no entry
keeps the 30-day default class (`standard_30d`).

```python
from datetime import timedelta

from pydantic import SecretStr

from horsies import (
    AppConfig, OutageTolerance,
    CustomQueueConfig,
    PostgresConfig,
    QueueMode,
    RetentionConfig,
)

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name="emails"),
        CustomQueueConfig(name="audit"),
    ],
    database=PostgresConfig(
        database_url=SecretStr("postgresql://user:pass@localhost:5432/mydb"),
    ),
    retention=RetentionConfig(
        queue_retention={
            "emails": timedelta(days=7),  # class standard_7d
            "audit": None,  # keeps records forever
        },
    ),
)
```

Rules (HRS-216 when a rule fails):

- Each key must be a configured queue: a `custom_queues` name in `CUSTOM`
  mode, or `"default"` in `DEFAULT` mode. Any configured name works,
  whatever its length or its characters.
- A period is whole days from 1 to 1825, or `None`. A fractional day
  (`timedelta(hours=36)`), zero, or more than 1825 days is refused, never
  rounded.
- A retention class is its period. The key is `standard_<days>d`:
  `standard_7d`, `standard_30d` (the default), `standard_365d`. Queues
  with one period share one class.
- A changed period is another class. Records enqueued under the old
  mapping age out under the old class.
- The class is resolved at the send and snapshotted on the row. An
  explicit `retention` (including `timedelta(days=30)`) beats the
  mapping. A send without it takes the mapping.
- `retention_classes` was removed in 0.6.1 and is refused at load. Classes
  from earlier versions (`q_<queue>_<duration>`, names declared in
  `retention_classes`) stay registered and drain on their own durations.
- A broker refuses to start when the key of one of its periods is held by
  a class declared by name before 0.6.1 with another duration, and names
  the key and both durations.


## WorkerResilienceConfig

Controls worker retry behavior on transient DB failures.

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `database_retry_initial_ms` | `int` | `500` | 100ms–60s | Initial backoff |
| `database_retry_max_ms` | `int` | `30_000` | 500ms–5min | Max backoff cap |
| `database_retry_max_attempts` | `int` | `0` | 0–10000 | Max retries; 0 = infinite |
| `notify_poll_interval_ms` | `int` | `5_000` | 1s–5min | Fallback poll when NOTIFY is silent |

### Constraint (HRS-208)

`database_retry_max_ms >= database_retry_initial_ms`.

### Retry behavior

Exponential backoff with ±25% jitter:
```
delay = min(database_retry_max_ms, database_retry_initial_ms * 2^(attempt-1))
```

`notify_poll_interval_ms` is the safety-net polling interval. Primary dispatch uses PostgreSQL `LISTEN/NOTIFY`.

## Scheduling

### ScheduleConfig

| Field | Type | Default | Range | Description |
|---|---|---|---|---|
| `enabled` | `bool` | `True` | — | Master on/off |
| `schedules` | `list[TaskSchedule]` | `[]` | — | Scheduled task definitions |
| `check_interval_seconds` | `int` | `1` | 1–60 | How often scheduler checks for due runs |

All `TaskSchedule.name` values must be unique (HRS-205).

### TaskSchedule

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | `str` | required | Unique schedule identifier |
| `task_name` | `str` | required | Must match a registered task |
| `pattern` | `SchedulePattern` | required | When to run |
| `kwargs` | `dict` | `{}` | Keyword args to task — schedules are kwargs-only (`extra='forbid'`; `args`/unknown fields rejected at construction). Encoded once at scheduler start: a `default_factory` or a validator that reads the clock runs once per start, not once per fire |
| `queue` | `str \| None` | `None` | Queue of each run; `None` uses the task's queue |
| `enabled` | `bool` | `True` | Per-schedule on/off |
| `timezone` | `str` | `"UTC"` | IANA timezone (validated at scheduler startup; invalid names fail boot) |
| `catch_up_missed` | `bool` | `False` | `True`: replay missed runs on restart. `False`: drop missed runs, fire only the most recent due slot |
| `max_catch_up_runs` | `int` | `100` | 1–10000; max runs per tick during catch-up |

A scheduled run stores the task's options (`timeout_ms`, `retry_policy`, `execution`, `cancel_grace_ms`), as a plain `.send()` does; `TaskSchedule` has no options of its own. A slot whose task id already holds a different command (`PAYLOAD_MISMATCH`: another horsies version, or changed kwargs or options) counts as fired: one warning, the run is recorded, the existing task is kept.

### Schedule Patterns

Use the smallest pattern that describes the schedule. `HourlySchedule`,
`DailySchedule`, `WeeklySchedule`, and `MonthlySchedule` are simpler when they
fit. Use `CronSchedule` for wall-clock aligned field combinations such as
"every 4 hours at minute 15".

**IntervalSchedule** — run every `every`:

```python
from datetime import timedelta

IntervalSchedule(every=timedelta(seconds=30))
IntervalSchedule(every=timedelta(hours=1, minutes=30))  # every 90 minutes
```

Field: `every: timedelta`, in whole seconds, from 1 second to 365 days. A length with microseconds, a length of zero or less, and a length above 365 days are refused at construction (HRS-205).

**HourlySchedule** — every hour at fixed offset:

```python
HourlySchedule(minute=30, second=0)  # every hour at XX:30:00
```

**DailySchedule** — every day at fixed time:

```python
DailySchedule(time=time(3, 0, 0))  # daily at 03:00
```

**WeeklySchedule** — specific weekdays at fixed time:

```python
WeeklySchedule(weekdays=[Weekday.MONDAY, Weekday.FRIDAY], time=time(9, 0))
```

`weekdays` must have no duplicates (HRS-205).

**MonthlySchedule** — fixed day of month:

```python
MonthlySchedule(day_of_month=15, time=time(15, 0))  # 15th at 15:00
```

If `day_of_month` > days in month (e.g., `day_of_month=31` in Feb), that month is skipped.

The `time` of `DailySchedule`, `WeeklySchedule` and `MonthlySchedule` is in the schedule's `timezone`. A `time` with `tzinfo` or with microseconds is refused at construction (HRS-205): set the zone in `timezone`, and give whole seconds.

**CronSchedule** — typed cron-style schedule:

```python
from horsies import CronEvery, CronSchedule, CronStep, CronValues, EveryDay

# Equivalent shape to "15 */4 * * *": 00:15, 04:15, 08:15, ...
CronSchedule(
    minute=[CronValues(values=[15])],
    hour=[CronStep(step=4)],
    month=[CronEvery()],
    day=EveryDay(),
)
```

`CronSchedule` fires at second `:00` and models the five cron fields as
typed objects instead of accepting a cron expression string:

| Field | Type | Domain |
|---|---|---|
| `minute` | `list[CronNumericTerm]` | 0-59 |
| `hour` | `list[CronNumericTerm]` | 0-23 |
| `month` | `list[CronMonthTerm]` | `Month` enum |
| `day` | `DaySelector` | day-of-month / day-of-week choice |

Numeric terms (`minute`, `hour`, day-of-month):

| Term | Meaning |
|---|---|
| `CronEvery()` | every value in the field |
| `CronStep(step=n)` | every nth value, anchored at the domain start |
| `CronValues(values=[...])` | explicit integer values |
| `CronRange(start=a, end=b, step=1)` | inclusive integer range |

Enum terms (`month`, day-of-week):

| Term | Meaning |
|---|---|
| `CronEvery()` | every enum value |
| `CronEnumValues[Month \| Weekday](values=[...])` | explicit enum values |
| `CronEnumRange[Month \| Weekday](start=..., end=..., step=1)` | inclusive enum range by canonical order |
| `CronEnumStep[Month \| Weekday](step=n)` | every nth enum value, anchored at the domain start |

`CronStep`/`CronEnumStep` are anchored at the field's first value. For example,
`CronStep(step=4)` on `hour` means 0, 4, 8, 12, 16, 20. Steps larger than the
field span are rejected as likely mistakes: minute 59, hour 23, day-of-month
30, month 11, weekday 6. Use `CronValues`/`CronEnumValues` for a single value.

`CronRange` and `CronEnumRange` do not wrap. `FRIDAY -> MONDAY` and
`DECEMBER -> FEBRUARY` are invalid; split them into multiple terms.

`day` is explicit so cron's ambiguous "day-of-month OR day-of-week" behavior
cannot happen by accident:

| Selector | Meaning |
|---|---|
| `EveryDay()` | no day restriction |
| `ByMonthDay(day_of_month=[...])` | match day-of-month only |
| `ByWeekday(day_of_week=[...])` | match weekday only |
| `EitherDay(day_of_month=[...], day_of_week=[...])` | match either side (OR) |
| `BothDays(day_of_month=[...], day_of_week=[...])` | match both sides (AND) |

Example: the 13th or Friday vs Friday the 13th:

```python
from horsies import CronEnumValues, CronValues, EitherDay, BothDays, Weekday

EitherDay(
    day_of_month=[CronValues(values=[13])],
    day_of_week=[CronEnumValues[Weekday](values=[Weekday.FRIDAY])],
)

BothDays(
    day_of_month=[CronValues(values=[13])],
    day_of_week=[CronEnumValues[Weekday](values=[Weekday.FRIDAY])],
)
```

Construction-time validation rejects out-of-domain values, empty term lists,
wrap-around ranges, invalid step spans, and unsatisfiable month/day combinations
such as February 30. `EitherDay` can still contain an impossible
day-of-month because the weekday side can satisfy the schedule; `BothDays`
cannot.

### Weekday and Month

<!-- check: skip elided -- shows the library definition, not user code -->
```python
class Weekday(str, Enum):
    MONDAY = 'monday'
    TUESDAY = 'tuesday'
    WEDNESDAY = 'wednesday'
    THURSDAY = 'thursday'
    FRIDAY = 'friday'
    SATURDAY = 'saturday'
    SUNDAY = 'sunday'

class Month(str, Enum):
    JANUARY = 'january'
    FEBRUARY = 'february'
    MARCH = 'march'
    APRIL = 'april'
    MAY = 'may'
    JUNE = 'june'
    JULY = 'july'
    AUGUST = 'august'
    SEPTEMBER = 'september'
    OCTOBER = 'october'
    NOVEMBER = 'november'
    DECEMBER = 'december'
```

## `resend_on_transient_error`

When `True` on `AppConfig`, enables automatic resend of transient `ENQUEUE_FAILED` errors for both task sends and workflow starts.

**Resend parameters** (hardcoded, not user-configurable):
- 3 resends after the first call (4 total)
- Initial backoff: 200ms
- Max backoff: 2000ms
- Exponential backoff (no jitter)

Only resends `ENQUEUE_FAILED` errors with `retryable=True`. Permanent errors (validation, serialization) and an `IDEMPOTENCY_KEY_CONFLICT` return immediately.

`app.workflow()` copies this setting onto each `GraphWorkflowSpec` automatically.

## `horsies check` — Phased Validation

```bash
horsies check myapp.config:app [--live]
```

Phases are fail-fast: errors in phase N stop later phases.

| Phase | What | Errors |
|---|---|---|
| 1 — Config | `AppConfig` Pydantic validators, every worker profile (implicit — already validated at construction) | HRS-200–HRS-209, HRS-213, HRS-215, HRS-216, HRS-218 |
| 2 — Imports | Import each discovered module | ImportError, HRS-210 |
| 3 — Workflows | `GraphWorkflowSpec` DAG validation during imports | HRS-001–HRS-031, HRS-033–HRS-039 |
| 3.1 — Definitions | Validate imported `WorkflowDefinition` classes (each declares `definition_key`) | HRS-016 |
| 3.2 — Builders | Execute `@app.check_workflow_builder` functions | HRS-027–HRS-030 |
| 3.3 — Undecorated | Scan for functions returning GraphWorkflowSpec without decorator | HRS-030 |
| 3.5 — Policies | Re-validate exception_mapper after imports | HRS-209 |
| 3.6 — Schedules | Validate timezone, task registration, queue and kwargs wire contract of each enabled schedule (not run for workers) | — |
| 4 — Broker | `SELECT 1` against PostgreSQL (`--live` only) | HRS-211, Connection error |
| 4.1 — Worker connections | Each worker profile against `max_connections` less reserved slots (`--live` only; skipped with no profiles or with `pgbouncer_transaction_mode=True`) | HRS-219 |

**Guarantee model:**
- **Strong:** `@app.check_workflow_builder` functions are fully executed and validated.
- **Best-effort:** Undecorated builder detection (HRS-030) only scans directly discovered modules.

Worker and scheduler also run `app.check(live=False)` at startup.

## CLI Commands

### Module locator format

```
myapp.config:app      # dotted module + attribute (recommended)
myapp.config          # dotted module, auto-discover Horsies instance
app/config.py:app     # file path + attribute
app/config.py         # file path, auto-discover
```

Auto-discovery: exactly one `Horsies` instance → use it. Zero or multiple → HRS-206.

### `horsies worker`

```bash
horsies worker <module> --profile NAME [--log-level LEVEL]
```

| Flag | Default | Description |
|---|---|---|
| `--profile` | required | Name of a profile in `AppConfig.worker_profiles`. See [Worker profiles](#worker-profiles) |
| `--log-level` | `INFO` | Log level |
| `--metrics-listen` | none | `HOST:PORT` or `[IPV6]:PORT`: serve `GET /metrics`, `GET /livez`, `GET /readyz`. No default; a bad value exits 2; a bind failure does not stop the worker (the endpoint binds again, 1 s to 60 s backoff) |

Startup: logging → import app (builds `AppConfig`, validates every profile) → select `--profile` → `app.check()` → memory warning → schema init with retry → connection warning → start children.
SIGTERM/SIGINT: graceful shutdown: stops claims, returns tasks that wait for a child to PENDING, waits up to the profile's `drain_timeout` for running tasks, then kills their children. On systemd set `KillMode=mixed`; in Docker use the exec form of `CMD`.

### `horsies scheduler`

```bash
horsies scheduler <module> [--log-level LEVEL]
```

Requires `app.config.schedule` to be set and enabled. Same startup sequence as worker.

### `horsies check`

```bash
horsies check <module> [--live] [--log-level LEVEL]
```

`--live` adds Phase 4 (broker connectivity) and Phase 4.1 (worker connections). Default `--log-level` is `WARNING`.

### `horsies web`

```bash
horsies web <module> [--host 127.0.0.1] [--port 8600] [--authorization none|trusted-header] [--trusted-header X-Forwarded-User] [--enable-actions] [--trace-link TEMPLATE] [--log-level INFO]
horsies web --database-url "postgresql://..." [--session-database-url URL] [--pgbouncer-transaction-mode] [...]
```

Serves the monitoring dashboard (requires the `web` extra). Fail-closed:
non-loopback hosts require `--authorization trusted-header`; actions are off unless
`--enable-actions`. Never executes DDL. See `monitoring.md` for the full
reference including the registry-less capability boundary.

### `horsies metrics`

```bash
horsies metrics <module> --metrics-listen HOST:PORT [--log-level INFO]
```

Serves the fleet metrics of the app's database at `GET /metrics`.
`--metrics-listen` is required: `HOST:PORT` or `[IPV6]:PORT`, port 1 to 65535. See
`monitoring.md`, Fleet Metrics.

### `horsies get-docs`

```bash
horsies get-docs [--output DIR] [--ref main]
```

Downloads the docs of the release tag `v{installed version}` as local markdown to `DIR` (default `.horsies-docs/`). For AI agents to read without web requests. A development version has no tag: the command exits 1 unless `--ref main` is given, which downloads the `main` branch docs.

### `horsies skills install`

```bash
horsies skills install --target DIR [--force]
```

Copies the skill folder from the installed package to `DIR/horsies/`. `--target` is required: each agent tool reads a different skills directory (for example `.claude/skills`). The command refuses to replace a copy that differs from the packaged files unless `--force` is given. An identical copy is left as it is. Exit code 1 on any failure.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Error, including a missing or unknown `--profile` |
| `2` | Argparse error, including a removed worker flag |

## Environment Variables

| Variable | Effect |
|---|---|
| `HORSIES_FORCE_COLOR=1` | Force ANSI colors even when not a TTY |
| `NO_COLOR` | Disable ANSI colors (https://no-color.org/) |

Color priority: `HORSIES_FORCE_COLOR` → `NO_COLOR` → `isatty()` auto-detect.

## All Public Imports

```python
from horsies import (
    # App
    Horsies, AppConfig,
    # Database
    PostgresConfig,
    # Queue
    QueueMode, CustomQueueConfig,
    # Payload
    PayloadPolicy,
    # Recovery / Resilience
    RecoveryConfig, WorkerResilienceConfig,
    # Worker profiles
    WorkerProfile, IsolatedChildren, NoIsolatedChildren, IsolatedRecycle,
    TaskLimit, NoTaskLimit, MemoryLimit, NoMemoryLimit, ClaimLimits, ChildPreload,
    # Scheduling
    ScheduleConfig, TaskSchedule,
    SchedulePattern,
    Weekday, Month, IntervalSchedule, HourlySchedule,
    DailySchedule, WeeklySchedule, MonthlySchedule,
    CronSchedule, CronEvery, CronStep, CronValues, CronRange,
    CronEnumValues, CronEnumRange, CronEnumStep,
    DaySelector, EveryDay, ByMonthDay, ByWeekday, EitherDay, BothDays,
    # Exception mapper
    ExceptionMapper,
    # Retry
    RetryPolicy,
    # Tracing and logs
    OtelTracing, NoTracing, ChildOfSend, LinkedToSend,
    JsonLogs, TextLogs, TaskContextFilter, JsonLogsFormatter,
)
```
