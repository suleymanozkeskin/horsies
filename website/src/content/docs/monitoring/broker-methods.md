---
title: Broker Monitoring Methods
section: python
summary: Async methods on PostgresBroker for inspecting task and worker health.
related: [web-ui-overview, ../workers/heartbeats-recovery]
tags: [monitoring, broker, api]
---

`PostgresBroker` exposes async methods for querying task and worker health directly from the database. These are useful for building custom monitoring, alerting, or cleanup scripts.

All broker methods return `DatabaseResult[T]` — either `Ok(value)` on success or `Err(DatabaseOperationError)` on failure. `DatabaseOperationError` is a union of frozen variants; match on the variant ([Broker Errors](/horsies/tasks/error-types/#broker-errors-databaseresult)). Every variant carries a `retryable` flag: `True` when the core classifies the cause as transient (connection blip), `False` when it does not clear by itself (a refused argument, schema drift, code bug).

```python
from datetime import timedelta
from uuid import UUID

from pydantic import SecretStr
from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, is_ok, is_err

app = Horsies(AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(
        database_url=SecretStr("postgresql://user:pass@localhost:5432/mydb"),
    ),
))

broker = app.get_broker()

# A task id is a uuid.UUID, for example `handle.task_id` of a send.
task_id = UUID("0198c0de-7a3b-7c1d-8e2f-3a4b5c6d7e8f")
```

Every task id parameter and field of these methods is a `uuid.UUID`.

## Methods

### `get_raw_result_record_async(task_id: UUID, wait_ms: int | None = None) -> DatabaseResult[StoredResult | None]`

Fetch the raw stored result envelope for a task by ID, waiting if necessary. This is the broker's infrastructure-level result-fetch surface: it does no typed decoding and imports no user code. Callers that want a typed `ReadResult[T, TaskError]` should use [`app.get_result_async`](#app-level-typed-result-apis) instead — it composes a typed decode on top of this call.

Waits on PostgreSQL `LISTEN/NOTIFY`, and reads the row again at least every 5 seconds. With no listener, it reads the row every 0.2 seconds.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `task_id` | `UUID` | — | Task ID to retrieve result for |
| `wait_ms` | `int \| None` | `None` | Max wait time in milliseconds, from 0 to `MAX_TASK_TIMEOUT_MS` (4,294,967,295); `None` waits indefinitely. Any other value returns `Err(DatabaseInvalidInput)` (`INVALID_INPUT`) before any read |

In a worker child, where task bodies run, it returns `Err(DatabaseWaitInsideTask)` (`WAIT_INSIDE_TASK`) at once, as its first check, and waits for nothing. See [Waiting for a Result Inside a Task](/horsies/concepts/result-handling/#waiting-for-a-result-inside-a-task).

**Returns:** `DatabaseResult[StoredResult | None]` — `Ok(None)` if no task row exists for that ID; `Err(DatabaseOperationError)` on infrastructure failure. The `StoredResult` carries `task_id`, `task_name`, `status`, and `envelope` (the decoded JSON envelope, or `None` for cancelled tasks, non-terminal timeout snapshots, or terminal rows with no payload).

Sync variant: `get_raw_result_record(task_id, wait_ms)`. It runs on the calling thread, with the GIL released. On a thread that runs an event loop it returns `Err(DatabaseAsyncContext)` (`ASYNC_CONTEXT`) and does no I/O.

```python
# Async — broker-level raw fetch (no typed decode)
result = await broker.get_raw_result_record_async(task_id, wait_ms=5000)
if is_ok(result):
    record = result.ok_value
    if record is None:
        print("Task does not exist")
    elif record.envelope is None:
        print(f"status={record.status}, no result payload yet")
    else:
        print(f"status={record.status}, task_name={record.task_name}")
        print(f"raw envelope: {record.envelope}")
elif is_err(result):
    print(f"Broker error: {result.err_value.code} - {result.err_value.message}")
```

### App-level typed result APIs

For most callers, prefer `app.get_result_async(task_id, wait_ms)` over the raw record. It returns `ReadResult[Any, TaskError]`. The outcome is decoded with the `task_ok_type` of the local task catalog. A read failure is `Err(read_error)`: for example `ReadResultDeserializationError` for a stored value that does not decode, `ReadNoTypeAvailable` for a task that is not registered in this process, or `ReadDatabaseError` for a database failure. See [Read Errors](/horsies/tasks/error-types/#read-errors-readresult).

```python
from horsies import Err, Failed, Ok, Succeeded

# Async — typed decode at the app layer
match await app.get_result_async(task_id, wait_ms=5000):
    case Ok(Succeeded(value)):
        print(f"Result: {value}")
    case Ok(Failed(task_error)):
        print(f"Task error: {task_error.code}")
    case Err(read_error):
        print(f"Read error: {read_error.code} - {read_error.message}")

# Sync
read = app.get_result(task_id, wait_ms=5000)
```

### `get_stale_tasks(threshold_minutes: int = 2) -> DatabaseResult[BoundedTaskList[StaleTaskRow]]`

Find RUNNING tasks whose workers have not sent a heartbeat within the threshold. Indicates a crashed or unresponsive worker. The app has the same read: `app.get_stale_tasks(threshold_minutes)` and `app.get_stale_tasks_async(threshold_minutes)` ([Health Reads](/horsies/monitoring/health-reads/)).

**Returns:** `Ok(BoundedTaskListComplete(rows))`, or `Ok(BoundedTaskListTruncated(rows, bound))` when more than 10,000 rows (`TASK_LIST_ROW_BOUND`) match: the first 10,000 come back. Each row is a `StaleTaskRow` with `task_id` (a `uuid.UUID`), `task_name`, `worker_hostname`, `worker_pid`, `worker_process_name`, `started_at`, `last_heartbeat_at`. `last_heartbeat_at` is the latest runner heartbeat since `started_at`, and `None` when the task has none: the start writes no heartbeat, and a heartbeat of an earlier attempt of a retried task does not count. Rows are ordered by `last_heartbeat_at` (rows with no heartbeat first), then by `task_id`.

**Errors:** `INVALID_INPUT` when `threshold_minutes` is not an `int` from 0 to 525,600 (one year); nothing is read. `MONITORING_QUERY_FAILED` when the read fails.

```python
result = await broker.get_stale_tasks(threshold_minutes=5)
if is_ok(result):
    for task in result.ok_value.rows:
        print(f"Task {task.task_id} on {task.worker_hostname} — last heartbeat: {task.last_heartbeat_at}")
```

### Worker health and load

For per-worker load, configuration, and liveness, use the typed [Health Reads](/horsies/monitoring/health-reads/) (`app.list_worker_states_async`, `app.ping_workers_async`, `app.ping_database_async`). It reads the worker-state timeseries — so it includes idle workers — and returns typed `WorkerStateSnapshot` / `WorkerPong` models rather than raw dicts.

### `get_expired_tasks() -> DatabaseResult[BoundedTaskList[ExpiredTaskRow]]`

Find PENDING tasks that exceeded their `good_until` deadline before being picked up. The app has the same read: `app.get_expired_tasks()` and `app.get_expired_tasks_async()`.

**Returns:** `Ok(BoundedTaskListComplete(rows))`, or `Ok(BoundedTaskListTruncated(rows, bound))` when more than 10,000 rows (`TASK_LIST_ROW_BOUND`) match: the first 10,000 come back. Each row is an `ExpiredTaskRow` with `task_id` (a `uuid.UUID`), `task_name`, `queue`, `priority`, `sent_at`, `enqueued_at`, `good_until`, `expired_for` (a `timedelta`, on the database clock). Rows are ordered by `good_until`, oldest first, then by `task_id`.

```python
result = await broker.get_expired_tasks()
if is_ok(result):
    for task in result.ok_value.rows:
        print(f"Task {task.task_id} ({task.task_name}) expired {task.expired_for} ago")
```

### `get_task_info(task_id: UUID, include_result: bool = False, include_failed_reason: bool = False) -> DatabaseResult[TaskInfo[dict[str, Json]] | None]`

Fetch metadata for a single task by ID. Returns `Ok(None)` if the task does not exist, `Err(DatabaseOperationError)` on infrastructure failure.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `task_id` | `UUID` | — | Task ID to query |
| `include_result` | `bool` | `False` | Ask for the stored result envelope of a terminal task. Without it, `TaskInfo.result` is `ResultSlotNotRequested()` |
| `include_failed_reason` | `bool` | `False` | Include worker-level `failed_reason` |

**Returns:** `DatabaseResult[TaskInfo[dict[str, Json]] | None]`. `TaskInfo.result` is one of three states:

| `TaskInfo.result` | Meaning |
|---|---|
| `ResultSlotNotRequested()` | The read did not pass `include_result=True` |
| `ResultSlotNotStored()` | The read passed `include_result=True`, and the task stored no result. A live task has none |
| `ResultSlotStored(envelope)` | The read passed `include_result=True`, and the task stored a result. `envelope` is the stored envelope as a `dict` |

Use `app.get_task_info_async(...)` when you want the local app to decode the envelope: `ResultSlotStored(outcome)` then holds a `TaskOutcome`. An ok value of a task that is not registered in this process stays plain JSON.
Sync wrapper: `broker.get_task_info(...)`.

```python
result = await broker.get_task_info_async(
    task_id,
    include_result=True,
    include_failed_reason=True,
)
if is_err(result):
    print(f"Query failed: {result.err_value.message}")
elif result.ok_value is not None:
    info = result.ok_value
    print(f"{info.task_name} {info.retry_count}/{info.max_retries}")
    if info.next_retry_at:
        # A scheduled retry, or the wait after an unconfirmed start.
        print(f"Not claimed before: {info.next_retry_at}")
```

### `mark_stale_tasks_as_failed(stale_threshold_ms: int = 300_000, finalizing_stale_threshold_ms: int = 300_000) -> DatabaseResult[int]`

Run the stale RUNNING recovery pass once. The reaper of each worker runs the same pass every `check_interval_ms` when `RecoveryConfig.fail_stale_running` is on. Use this method to run the pass when that setting is off, or between two reaper passes.

The pass recovers each RUNNING task with no runner heartbeat within the threshold, as [Stale RUNNING Recovery](/horsies/workers/heartbeats-recovery/#stale-running-recovery) states. A task with a retry policy that lists `WORKER_CRASHED` in `retry_for`, and with retries left, is scheduled for retry. Each other task goes to FAILED with the `WORKER_CRASHED` error code.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `stale_threshold_ms` | `int` | `300_000` (5 min) | Milliseconds without a runner heartbeat to consider the task crashed. 0 to 2,147,483,647 |
| `finalizing_stale_threshold_ms` | `int` | `300_000` (5 min) | Milliseconds a completed child may remain finalizing before recovery. 0 to 2,147,483,647 |

**Returns:** `Ok(int)`: the number of tasks retried or failed. One call reads at most 1,000 stale tasks. When it reads 1,000, it logs a warning on `horsies.broker`, and the next pass recovers the rest: the next call, or the next reaper pass.

**Errors:** `CLEANUP_FAILED`, with nothing written, when the scan, the connection or the client family check fails, or when a threshold is outside 0 to 2,147,483,647 ms (not retryable). A task whose write fails is logged and skipped; the pass goes on with the next task.

```python
result = await broker.mark_stale_tasks_as_failed(stale_threshold_ms=300_000)
if is_ok(result):
    print(f"Retried or failed {result.ok_value} crashed tasks")
```

### `terminate_orphaned_workflow_tasks() -> DatabaseResult[int]`

Run one page of the orphan workflow-task pass. The reaper of each worker runs one page every `orphan_task_audit_interval_ms` when `RecoveryConfig.terminate_orphaned_workflow_tasks` is on. Use this method to run a page when that setting is off.

A page scans at most 500 PENDING and CLAIMED workflow tasks, from where the previous page stopped. Each scanned task that no runnable workflow node links moves to history as CANCELLED. The page is one transaction. `audit_orphaned_workflow_tasks()` runs the same page and returns its scan counts.

**Returns:** `Ok(int)`: the number of tasks cancelled.

**Errors:** `CLEANUP_FAILED` when the page fails. Nothing is committed; after a lost `COMMIT` reply, the outcome is unknown. When another sweep holds the scan cursor, the page is refused at once: the `cause` is `CoreServerError` with `sqlstate` `'55P03'`, and the error is retryable.

```python
result = await broker.terminate_orphaned_workflow_tasks()
if is_ok(result):
    print(f"Cancelled {result.ok_value} orphaned workflow tasks")
```

### `requeue_stale_claimed(stale_threshold_ms: int = 120_000) -> DatabaseResult[int]`

Requeue tasks stuck in CLAIMED status when the claiming worker has stopped sending heartbeats.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `stale_threshold_ms` | `int` | `120_000` (2 min) | Milliseconds without heartbeat to consider stale |

**Returns:** `Ok(int)` — number of tasks requeued.

```python
result = await broker.requeue_stale_claimed(stale_threshold_ms=120_000)
if is_ok(result):
    print(f"Requeued {result.ok_value} stale claimed tasks")
```
