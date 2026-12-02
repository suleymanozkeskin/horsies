---
title: Task Lifecycle
section: shared
summary: Task states and transitions from submission to completion.
related: [result-handling, fencing-token, ../../workers/heartbeats-recovery, ../../tasks/retry-policy]
tags: [concepts, tasks, states]
---

## Task States

<!-- members: TaskStatus -->
| State | Description |
|-------|-------------|
| `PENDING` | Task is queued, waiting to be claimed |
| `CLAIMED` | Worker has claimed the task, preparing to execute |
| `RUNNING` | Task is actively executing in a worker process |
| `COMPLETED` | Task finished successfully |
| `FAILED` | Task failed (error returned or exception) |
| `CANCELLED` | An operator cancelled the task: before it ran, or while it ran when the cancel asked for it |
| `EXPIRED` | Task's `good_until` deadline passed before execution started |

**Terminal states:** `COMPLETED`, `FAILED`, `CANCELLED`, `EXPIRED`.

## Status Enum

`TaskStatus` values:

<!-- members: TaskStatus -->
| Enum | Value | Terminal |
|------|-------|----------|
| `PENDING` | `"PENDING"` | No |
| `CLAIMED` | `"CLAIMED"` | No |
| `RUNNING` | `"RUNNING"` | No |
| `COMPLETED` | `"COMPLETED"` | Yes |
| `FAILED` | `"FAILED"` | Yes |
| `CANCELLED` | `"CANCELLED"` | Yes |
| `EXPIRED` | `"EXPIRED"` | Yes |

The Python client checks a status with `is_terminal` and holds the terminal statuses in `TASK_TERMINAL_STATES`: see [Terminal Statuses](/horsies/tasks/retrieving-results/#terminal-statuses) (Python).

## State Transitions

<!-- todo:diagram-needed - State machine diagram -->

```
                    ┌──────────────┐
              ┌─────│   PENDING    │─────┐
              │     └──────┬───────┘     │
              │            │ Worker      │ good_until
              │            │ claims      │ passed
              │            ▼             ▼
              │     ┌──────────────┐ ┌──────────┐
    timeout   │     │   CLAIMED    │►│ EXPIRED  │
   (requeue)◄─┼─────┤              │ └──────────┘
              │     └──────┬───────┘  good_until
              │            │ Execution  passed
              │            │ starts
              │            ▼
              │     ┌──────────────┐
              │     │   RUNNING    │
              │     └──────┬───────┘
              │            │
              │ ┌──────────┼────────────┐
              │ │          │            │
              │ ▼          ▼            ▼
              │ ┌──────────┐ ┌──────────┐  (retry)
              │ │COMPLETED │ │  FAILED  │────┐
              │ └──────────┘ └──────────┘    │
              │                              │
              └──────────────────────────────┘
```

Not drawn: an operator cancel moves a `PENDING` or `CLAIMED` task to
`CANCELLED`, and a `RUNNING` task when the cancel asks for it. A start
refused for good moves a `CLAIMED` task to `PENDING` (a charged retry) or to
`FAILED`, and a start that is not confirmed returns it to `PENDING` with no
attempt charged (see below).

## Transition Details

### PENDING → CLAIMED

- Worker executes claim query with `FOR UPDATE SKIP LOCKED`
- Sets `status=CLAIMED`, `claimed_at=NOW()`, `claimed_by_worker_id` and `claim_expires_at`
- Task is reserved for this worker

### CLAIMED → RUNNING

- Task dispatched to one of the worker's child processes
- Child process sets `status=RUNNING`, `started_at=NOW()`
- The start writes no runner heartbeat. The worker process writes them while
  the child holds the task; until the first one, the reaper counts from
  `started_at`
- Non-workflow tasks skip workflow-status preflight work; workflow tasks update
  the workflow task row in the same start transaction

### RUNNING → COMPLETED

- Task returns `Ok(value)`
- Child marks the row with `finalizing_at` as it exits user code
- One statement writes the `COMPLETED` attempt row and moves the task from `horsies_tasks` to `horsies_task_history`
- The history row holds the serialized result in `result_payload` and the end time in `terminal_at`

`COMPLETED` means the task succeeded (returned `Ok`). Execution that ends with `Err` or an exception is `FAILED`, not `COMPLETED`.

### RUNNING → FAILED

- Task returns `Err(TaskError(...))` **or**
- Task raises unhandled exception **or**
- A child process died (the worker sees it at once), or the worker died (detected via missing heartbeats)
- The task moves to `horsies_task_history` with `status=FAILED`, `terminal_at`, `error_code` and the error in `result_payload`
- Worker/process failures synthesize an error result (`TaskError`) where
  possible so downstream workflow completion and capacity notifications still run

### PENDING or CLAIMED → CANCELLED

- An operator cancel: `cancel_task`, or `POST /api/tasks/{id}/cancel`
- The task moves to history with the error code `TASK_CANCELLED`
- No attempt row is written: no task code ran. The child of a claimed task
  stops at its start write with `CLAIM_LOST`

### RUNNING → CANCELLED

- An operator cancel with the policy `INCLUDE_RUNNING`
- One statement writes the attempt row with outcome `CANCELLED` and moves the
  task to history
- The worker that holds the run gives the cancel to the task code. The code
  stops at its next check; what it returns after the cancel is dropped
- See [Action Semantics](/horsies/monitoring/action-semantics/#cancelling-a-running-task)

### RUNNING → PENDING (retry)

- Only if retry policy configured and retries remaining
- Sets `status=PENDING`, increments `retry_count`, and clears the claim and run columns
- Sets `next_retry_at` based on retry policy intervals, and sets `enqueued_at` to the same time
- A RUNNING row goes back to PENDING only with `retry_count + 1`, so the next attempt that runs has a greater [fencing token](/horsies/concepts/fencing-token/)

### CLAIMED → PENDING (unconfirmed start)

- The start of the child is not confirmed, and no server refused it for
  good: nothing reached the server (no connection, a refused login, a closed
  pool), its reply was lost, or its cause may clear: SQLSTATE classes 08,
  40, 53, 55, 57, and the answers of a server for its own state
  (`read_only_sql_transaction` 25006, `idle_in_transaction_session_timeout`
  25P03, `io_error` 58030)
- The worker returns the row to the queue in one statement
  (`horsies_release_unstarted_attempt`), from `CLAIMED`, or from `RUNNING`
  when the start committed and its reply was lost; no attempt row is written
- Sets `status=PENDING`, clears the claim and run columns, and sets
  `next_retry_at` to now + the reclaim wait: 1 s and a jitter of up to 25 %,
  so 1 s to 1.25 s. No claim takes the row before then
- `enqueued_at` is kept (the row keeps its place in the queue order), and
  `retry_count` is kept (no attempt is charged)
- The worker wakes the queue when the wait ends, at most once per queue per
  1.25 s

### CLAIMED → PENDING (retry) and CLAIMED → FAILED (start refused)

- The start of the child was refused for good: the server ran the start
  statement, or the stop of a workflow task whose start missed, and refused
  it with a permanent SQLSTATE, or its answer does not decode. No task code
  ran
- The worker charges the attempt with the error code `START_REFUSED`, as a
  failed `RUNNING` attempt is charged: one `FAILED` attempt row, with the
  worker process that holds the claim as its host and pid
- When `retry_for` names `START_REFUSED` and retries remain: `status=PENDING`,
  `retry_count + 1`, `next_retry_at` after the policy's backoff (at least
  1 s), and `enqueued_at` set to the same time
- Otherwise: the task moves to history with `status=FAILED`,
  `terminalization_kind` `FAIL_RUNNING` and the error code `START_REFUSED`
- A start that committed and whose answer does not decode leaves the row
  `RUNNING`; it is charged the same way from `RUNNING`

### PENDING → EXPIRED

- Task has `good_until` set and deadline has passed without being claimed
- Reaper transitions to EXPIRED with `TASK_EXPIRED` outcome code
- No attempt row is written (task never started)
- The claim SQL also filters out expired tasks, preventing new claims after the deadline

### CLAIMED → EXPIRED

- Task was claimed by a worker but `good_until` passed before execution started
- Detected at two points: the preflight check and the ownership confirmation (`CLAIMED → RUNNING` transition)
- Worker marks task EXPIRED with `TASK_EXPIRED` outcome code and a result payload containing `task_id` and `worker_id`
- Claim metadata is preserved for forensics in the history row (`claimed_at`, `last_claimed_worker_id`)
- No attempt row is written (user code never ran)
- Takes precedence over workflow PAUSED/CANCELLED handling — an expired task is not put back to PENDING

### CLAIMED → PENDING (stale recovery)

- Claimer heartbeat missing for `claimed_stale_threshold_ms`
- Reaper automatically requeues (safe - user code never ran)
- Sets `status=PENDING` and clears `claimed_at`, `claimed_by_worker_id` and `claim_expires_at`

## Timestamps

Each task records timing information:

| Field | Set When |
|-------|----------|
| `sent_at` | Immutable call-site timestamp -- when `.send()` was called. Captured inside the `TaskSendResult` flow before enqueue. |
| `enqueued_at` | When task becomes eligible for claiming (updated on retry) |
| `claimed_at` | Worker claims task |
| `started_at` | Execution begins in child process |
| `next_retry_at` | The time before which no claim takes the row: a scheduled retry (with `retry_count + 1`), or the reclaim wait after an unconfirmed start (with `retry_count` unchanged) |
| `terminal_at` | The task moved to history in a terminal status (`horsies_task_history`) |

## Heartbeats

Two types of heartbeats track task health:

1. **Claimer heartbeat**: Worker sends for CLAIMED tasks (task not yet running)
2. **Runner heartbeat**: Worker process writes for RUNNING tasks that its children hold

Missing heartbeats trigger automatic recovery. See [Heartbeats & Recovery](../../workers/heartbeats-recovery).

The runner stale threshold is heartbeat-based, not duration-based. A long task
can run past `running_stale_threshold_ms` as long as its child process holds it
and the worker writes its runner heartbeats.

## Task Expiry

Tasks can have a `good_until` deadline, set at send time. The caller passes `good_until` as an absolute time, usually built from the clock of the producer host. The database compares it with its own clock, so a skew between the two moves the expiry by the same amount.

- **PENDING expiry:** If the task isn't claimed before `good_until`, the claim SQL skips it. The reaper periodically transitions unclaimed expired tasks to `EXPIRED`.
- **CLAIMED expiry:** If the task was claimed but `good_until` passes before execution starts, the worker marks it `EXPIRED` directly instead of proceeding to `RUNNING`.
- Both paths produce a `TASK_EXPIRED` outcome code. No attempt row is written since user code never ran.
- `good_until` also caps retries — a retry scheduled at or past the deadline is rejected.

The API is on the client pages: [Set a Task Deadline](/horsies/tasks/sending-tasks/#set-a-task-deadline) (Python) and [Send Options](/horsies/rust/tasks/sending-tasks/#send-options) (Rust), and [Send Options](/horsies/typescript/tasks/sending-tasks/#send-options) (TypeScript).
