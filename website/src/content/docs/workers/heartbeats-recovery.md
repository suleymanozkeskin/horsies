---
title: Heartbeats & Recovery
section: shared
summary: Detecting and recovering from worker crashes via heartbeats and the worker liveness lock.
related: [../../configuration/recovery-config, worker-architecture, ../../concepts/fencing-token]
tags: [workers, heartbeats, recovery, crash-detection]
---

## Overview

When a worker dies mid-task, the task would be stuck forever without detection. Heartbeats solve this:

1. Workers send periodic heartbeats for their tasks
2. A reaper checks for missing heartbeats
3. Stale tasks are automatically recovered

Each worker process also holds a liveness lock. When its process ends, the reaper recovers its tasks without waiting for the heartbeat thresholds (see [Worker Liveness Lock](#worker-liveness-lock)).

## Heartbeat Types

### Claimer Heartbeat

Sent by the main worker process for CLAIMED tasks:

- Indicates worker is alive and will soon start the task
- Sent at `claimer_heartbeat_interval_ms` interval
- Covers the gap between claim and execution start

### Runner Heartbeat

Written by the worker process for the RUNNING tasks that its children hold:

- Indicates that the task's child process runs it
- One thread of the worker writes one statement per `runner_heartbeat_interval_ms` for all of these tasks, on a database connection of its own. The thread runs no other work of the worker: the claim loop, the reaper, the result writes and the other database work of the worker cannot delay a heartbeat. It does not run on the worker's event loop. It gets no more CPU than the other threads of the process, so a CPU limit that throttles the process delays it too (see [For CPU-Heavy Tasks](#for-cpu-heavy-tasks))
- The thread protects the database heartbeat only. With `fail_stale_running=True`, the renewal of the [run lease of each child](#the-run-lease-of-a-child) runs on the worker runtime, because that runtime drives the sockets of the children. A stall of the worker runtime delays the renewals. A child whose lease ends while it holds a task exits with code 83, also while the heartbeats land in the database
- The child writes no beat. A task gets its first beat at the first pass of the thread after its start; the passes are one `runner_heartbeat_interval_ms` apart
- Task code cannot stop it: C code that holds the GIL in a child does not reach the worker process

The statement beats a row only when all of these are true:

- The row is RUNNING and owned by this worker, at the claim generation of the dispatch
- The child marked no result as finalizing on the row
- The child process runs: it did not exit, and the worker sent it no kill

So the beats of a task end when the worker kills its child (for example at `timeout_ms`), when the child exits, when the child marks its result, and when the worker reads the result. An `async def` task in an isolated child that returns while asyncio tasks that it started still run is marked only after that work ended, so its beats cover that work (see [Async Tasks](/horsies/tasks/defining-tasks/#async-tasks)).

### When the Worker Cannot Write Heartbeats

The worker stops only when the reaper would fail its tasks, so the rule follows its recovery config. The worker decides it once, at start.

With `fail_stale_running=True` (the default), the worker fails closed, so the reaper does not fail a task that still runs inside a live worker. If the heartbeat thread dies, or no heartbeat lands for half of `running_stale_threshold_ms`, the worker:

1. Logs the cause at critical level
2. Kills every child that holds a task, with its session
3. Stops, and exits with code 1, so that a supervisor restarts it

If the worker has not stopped 120 seconds later, it exits with code 77. A failed write is tried again within that half, after 0.25 s and then after doubling waits of at most 5 s.

The half counts from when the last heartbeat landed. Heartbeats land one `runner_heartbeat_interval_ms` apart, plus the time the next one takes to land. So `RecoveryConfig` refuses, with `HRS-204`, a `running_stale_threshold_ms` below `2 × (runner_heartbeat_interval_ms + 2 s)` while `fail_stale_running` is on. At that smallest threshold, a heartbeat that takes more than 2 s to land stops the worker. The reaper may count a heartbeat from the start of its write. So after a heartbeat whose write took almost the whole half, the worker stops 0.5 s before `running_stale_threshold_ms` has passed from the start of that write.

Each killed task takes the [child crash](#child-process-crash) path when the worker can still reach the database, and stale RUNNING recovery when it cannot.

With `fail_stale_running=False`, or with no recovery config, no reaper fails a RUNNING row, so a missing heartbeat puts no running task at risk. The worker keeps running. It logs failed writes and late heartbeats, and a dead heartbeat thread once.

Failed writes are logged at the first failure of a run, then at most once per 60 seconds.

### The Run Lease of a Child

With `fail_stale_running=True`, each child that holds a task also has a run lease, so a task body stops also when the worker process cannot act (for example a worker stopped with SIGSTOP while its children run):

- The frame that gives the child a task carries its first lease. After each heartbeat pass that covered the tasks of the worker, the worker sends each child that holds a task a new lease.
- The lease ends where the worker would fail closed: half of `running_stale_threshold_ms` after the start of the newest covered pass. The child counts it on its monotonic clock from the moment it received the frame.
- When the lease ends while the child holds a task, the child ends itself with exit code 83, with every task it holds. Each of those tasks takes the [child crash](#child-process-crash) path when the worker runs again, or stale RUNNING recovery. A child with no task ignores its lease.
- The child checks its lease every 100 ms. When the last heartbeat write took almost the whole half, the reaper may act 0.5 s after the end of the lease; the check, the delivery of the lease and the exit of the child fit in that time.
- The exit waits at most 100 ms for its log line, then ends the child at once. It runs no exit handlers and does not flush buffered output, so a log stream that blocks (for example a full pipe that nobody reads) cannot delay it.
- A suspend that the host's kernel goes through (suspend to RAM, suspend to idle, hibernate) is not counted by the child's monotonic clock, so such a suspend alone never ends a child. A hypervisor pause, a live-migration stop or a stop of the VM process can be counted by that clock: the lease then ends at the resume when the pause was longer than the time left in it.
- In a Python child, the reader of the worker's frames, the lease check and the exit run on native threads, not on Python threads: a task body that holds the GIL, for example in a long C call, does not delay them. The exit does not flush Python's output buffers.

With `fail_stale_running=False`, the worker gives its children no lease that ends. Recovery configs are per process: when another process on the same database runs a reaper with `fail_stale_running=True`, that reaper can recover the RUNNING rows of a stopped worker whose config has it off, while the bodies of those tasks still run. Give every process that shares a database the same `fail_stale_running`.

## Worker Liveness Lock

Each worker process holds a session advisory lock on one connection of its own to the session URL (the URL of a separate `session_database`, else `database_url`). The key comes from the worker id, which is new at each process start. The worker takes the lock before its first claim and holds it until its stop ends. The server releases the lock when the session of the process ends: when the process exits or is killed, its operating system closes the connection.

Each acquisition of the lock writes a new generation for the worker id, in the same transaction, to the table `horsies_worker_liveness`. The worker counts the lock as held again only after that transaction committed.

The worker confirms the lock every 5 seconds. Each confirmation also reads whether the server of the session takes writes: a standby, or a primary whose transactions are read-only (an old primary that a failover fenced), counts as a lost connection, because its lock says nothing about the primary where the reapers look. After a lost connection, it opens a new one and takes the lock again. A lock that another session of the worker still holds, because the server has not yet ended the lost session, counts as held. After a lock statement of the worker failed or did not end, such a lock does not count until the worker takes the lock itself: the session of that statement can hold the lock with no generation. When the lock is not held for the regain bound of the worker (the declared outage duration plus the regain overhead, at most the fail-closed window; see [Database Outage Tolerance](/horsies/configuration/app-config/#database-outage-tolerance)):

- With `fail_stale_running=True` (the default) and a task held, the worker fails closed: it kills every child that holds a task and exits with code 79 at once, with no drain. A supervisor restarts it. Each killed task takes the [child crash](#child-process-crash) path when the worker can still reach the database, and stale RUNNING recovery when it cannot.
- With no task held, no task is at risk. The worker logs it, runs on, and keeps taking the lock again. A task that it starts before the lock is held again makes it fail closed.
- With `fail_stale_running=False`, the worker logs it and runs on. No reaper recovers a RUNNING row only when every process on the database has `fail_stale_running=False`.

A worker that is alive but stalled, for example a process paused by `SIGSTOP`, keeps its connection and so keeps its lock. Its children run on, and the task of such a child can be retried while it runs. The late writes of that attempt to horsies tables are refused; for its writes to other systems, use the [fencing token](/horsies/concepts/fencing-token/).

Each acquisition also records the regain bound of the worker in its row. Each reaper pass reads the owners of CLAIMED and RUNNING rows whose lock no session holds, each with the generation of its last acquisition and the regain bound that acquisition recorded. The read takes no lock. The owner-gone span of an owner is its recorded regain bound plus a margin of 15 seconds. The margin holds the kill of the children, the exit of the worker and the two reads, so the reaper never judges a worker gone before that worker would have failed closed. An owner is gone when all of these are true:

- Two passes of one reaper find its lock free, both at the same generation, and the later pass starts at least the owner-gone span after the end of the earlier one.
- No pass of that reaper between them finds the lock held, or finds another generation.
- A read of the generation after the second pass still finds that generation.

A worker that takes its lock again between two passes writes a new generation, so the reaper never counts two losses of the lock, with a hold between them, as one loss. An owner with no recorded generation is not judged gone by this rule: the heartbeat thresholds apply to its rows. A row of a 0.8.x worker has a generation and no recorded regain bound; its owner-gone span is 75 seconds, because those workers fail closed after 60 seconds. At each retention sweep (`retention_sweep_interval_seconds`), the reaper deletes the generation rows of workers that own no CLAIMED or RUNNING row and whose lock no session holds.

The reaper then recovers the rows that the gone worker claimed before the first of the two passes:

- Its RUNNING rows, with `fail_stale_running=True`, as [Stale RUNNING Recovery](#stale-running-recovery) states, whatever their heartbeats and their `finalizing_at`. The `WORKER_CRASHED` error names the time from which the lock was free.
- Its CLAIMED rows, with `requeue_stale_claimed=True`, back to PENDING as [Stale CLAIMED → PENDING](#stale-claimed--pending) states, whatever their heartbeats.

Each statement checks again, under the row lock, that the row still belongs to the gone worker: at the claim generation that the reaper read for a RUNNING row, and claimed before the first of the two passes for a CLAIMED row. The lock takes one connection per worker; see [Connections](/horsies/workers/worker-profiles/#connections).

## Formulas of the Outage Tolerance

The declared outage tolerance sets four times that you can compute before you deploy: the regain bound of a worker, the owner-gone span, the end-write span and the advance wait. This section gives the formulas. The values to pick are on [Choose the Outage Tolerance](/horsies/operations/deployment-topology/#choose-the-outage-tolerance).

| Symbol | Meaning | Default |
| ------ | ------- | ------- |
| `T` | The declared outage duration. 0 for `OutageTolerance.none()` | None: you declare it |
| `I` | `recovery.runner_heartbeat_interval_ms` | 30 s |
| `W` | The fail-closed window: half of `recovery.running_stale_threshold_ms` | 150 s |
| `F` | `recovery.finalizing_stale_threshold_ms` | 300 s |
| `E` | The longest end of a statement after its deadline: the cancel request (5 s) and the wait for its reply (5 s) | 10 s |
| `R` | The wait before a heartbeat is sent again: the smaller of 5 s and `I` | 5 s |
| `P` | The interval of the lock checks of a worker | 5 s |
| `C` | The connect bound of the session URL: `connect_timeout` times the number of hosts | 10 s with one host |
| `L` | The longest wait between two connect tries of the lock | 5 s |
| `S` | The bound of the lock statement | 5 s |

Formulas, in the order in which a worker uses them:

```text
O   (regain overhead)   = P + 2 x C + L + S
RB  (regain bound)      = T + O
owner-gone span         = RB + 15 s
end-write span (held)   = min(RB, F)
end-write span (not held) = one send, at most min(I, F)
T_max                   = min(max(0, W - I - E - R), W - O)
smallest running_stale_threshold_ms
                        = max(2 x (I + 2 s), 2 x O)
```

Rules that follow:

- The worker refuses to start when `W` is below `O`. No outage duration is valid then, `OutageTolerance.none()` included. Raise `running_stale_threshold_ms`, or lower `connect_timeout`, or remove hosts from the session URL.
- The worker refuses to start when `T` is above `T_max`. The message gives the maximum. A `T_max` of 0 is possible: a frozen connection can then use the whole window, and only `OutageTolerance.none()` is valid.
- With `fail_stale_running` off, no reaper acts on `RB`: `T` is not capped. The budget of held results still applies.
- The first term of `T_max` is the beat side: a heartbeat in flight when the outage ends takes at most `I + E`, then one wait `R`. The second term is the regain side: the regain must end inside the window.
- A reaper judges a worker gone only after its owner-gone span. A worker that was never recorded (a build before the regain bound was recorded) has a span of 75 s.

Values with the defaults (`I` = 30 s, `W` = 150 s, `E` = 10 s, `R` = 5 s, `P` = `L` = `S` = 5 s):

| Hosts | `C` | `O` | `W - I - E - R` | `W - O` | `T_max` | `T` | `RB` | Owner-gone span |
| ----- | --- | --- | --------------- | ------- | ------- | --- | ---- | --------------- |
| 1 | 10 s | 35 s | 105 s | 115 s | 105 s | 60 s | 95 s | 110 s |
| 2 | 20 s | 55 s | 105 s | 95 s | 95 s | 60 s | 115 s | 130 s |
| 1 | 10 s | 35 s | 105 s | 115 s | 105 s | 25 s | 60 s | 75 s |
| 1 | 10 s | 35 s | 105 s | 115 s | 105 s | `none()` (0) | 35 s | 50 s |

A `T` of 25 s with one host keeps the recovery time of earlier releases: `RB` is 60 s. A `T` of 60 s rides through an outage of 60 s. It recovers the tasks of a dead worker 35 s later than a `T` of 25 s does.

## The End of an Attempt

When the body of a task returns, the worker writes the end of the attempt. Until that write commits, the result exists only in the memory of the worker.

The word end in this section means each of these writes:

- The result of a task that returned.
- The failure of a task that raised.
- The `TASK_TIMEOUT` write. It sends up to four times, then hands over to its crash-recovery form within the same span.
- The release of an attempt whose start was not confirmed.
- The `START_REFUSED` charge.

A workflow task has a second write, the workflow advance. It has its own outbox record and its own recovery. This section does not cover it.

The worker handles an end in these steps:

1. The child sets `finalizing_at` on the row before it reports the result. The runner heartbeats of the task end here.
2. The worker reads the end once and builds the stored result once.
3. The worker sends the write. A send that fails with an error that can clear is sent again.

### Held Ends

With `OutageTolerance.tolerate(...)`, the worker holds the end in memory and sends its write again until the end-write span ends:

- The end-write span is the smaller of the regain bound of the worker and `finalizing_stale_threshold_ms`. It starts when the worker reads the end. See [Database Outage Tolerance](/horsies/configuration/app-config/#database-outage-tolerance).
- The wait between two sends is 0.5 s after the first failed send. It doubles after each failed send, up to 5 s. When the worker confirms its liveness lock again after a loss, the wait ends at once.
- Each send has a deadline: the smaller of `runner_heartbeat_interval_ms` and the time left in the span.
- Set `runner_heartbeat_interval_ms` long enough for the database to write one task result at peak load. The worker cancels a send at its deadline, and the database loses its work on that send. With a shorter interval, each send of a large result can be cancelled, and the end can reach the end of its span with no send applied.
- The worker writes the results of several plain tasks in one statement: up to 64 results and 8 MiB. When the worker cancels such a statement at its deadline, it writes each of its results alone at once. Each later send of these results in their spans is also a statement of one result. So the interval must hold the write of one result, not of a full statement.
- A held end counts as a held task for the [liveness lock](#worker-liveness-lock). With `fail_stale_running=True`, a worker that holds only ends and cannot confirm its lock for its regain bound exits with code 79, so no send comes after the span of an end.
- The runner heartbeats, the stop of a lost claim and the fail-closed kill of children do not read held ends.

The worker holds at most one end for each seat of its profile, and at most `held_results_budget` bytes. The worker claims nothing in these cases:

- Held ends, and ends on their way from a slot to the writer, are at the seat count.
- The free part of the budget is below one seat's share.
- The liveness lock is not confirmed.

 The gauges `horsies.finalize.held_ends` and `horsies.finalize.held_bytes` show both counts. See [When the Worker Records](/horsies/observability/metrics/#when-the-worker-records).

### Ends That Are Not Held

An end gets one send, at once, and no later send, in these cases:

- The app declares `OutageTolerance.none()`.
- Held ends are at the seat count.
- The result is larger than the free part of `held_results_budget`.

The deadline of that send is the smaller of `runner_heartbeat_interval_ms` and `finalizing_stale_threshold_ms`. The worker does not drop the result before this send.

A plain success that waits in the batch queue past that deadline is not sent. Its end records `EndWriteSpanEnded` with `last_send` `ROW_UNCHANGED`.

### When the Span Ends

When the span of a held end ends before a send applied, or the one send of an end that is not held fails:

- The row stays RUNNING. The worker writes nothing more for it.
- The worker records the event value `EndWriteSpanEnded` with `last_send`: `ROW_UNCHANGED` when no send reached the row, `COMMIT_UNKNOWN` when a send may have committed. It adds 1 to the counter `horsies.finalize.span_ended`.
- The reaper ends the attempt as [Stale RUNNING Recovery](#stale-running-recovery) states: `WORKER_CRASHED`, or a retry by policy. The attempt records `recorded_by` `RECOVERY`, and `finalizing_at` when the mark landed.
- A `COMMIT_UNKNOWN` end may already be in history. The reaper then finds no RUNNING row.

A database outage shorter than the span loses nothing: the result is stored once, and the task ends as the body returned it.

### What a Process Death Loses

No copy of a held end exists outside the worker process. These events lose the held ends of the worker:

- The worker process is killed: `SIGKILL`, a kernel out-of-memory kill, or a supervisor kill after its stop grace.
- The worker exits with code 79.

Result:

- Each row stays RUNNING, with its finalizing mark when the mark landed. After the lock of the worker is free for its owner-gone span, or when the heartbeat thresholds pass, the reaper ends the attempt `WORKER_CRASHED`, or retries it by policy. See [Recovery Time After a Worker Stops](#recovery-time-after-a-worker-stops).
- The body ran, and its result is lost. Its effects outside horsies happened.
- With `WORKER_CRASHED` in `retry_for`, the body runs again. A write to another system that is not keyed or fenced then happens twice. Key each external write, or use the [fencing token](/horsies/concepts/fencing-token/).

To keep held ends through a stop, give the supervisor a stop grace of at least the worker stop bound. See [Stop Grace of the Supervisor](/horsies/workers/worker-architecture/#stop-grace-of-the-supervisor). A `SIGTERM` during an outage waits for each held end to be written or to reach its span end.

## A Lost Claim Stops Its Run

A claim is lost when the row of a run is no longer CLAIMED or RUNNING at this worker and this claim generation. Stale recovery moved the row, or another worker claimed it. A lost claim stays lost.

The worker finds a lost claim in these cases:

- A runner heartbeat of a held run does not land, and the heartbeat statement does not answer that the run is held. The worker reads the claim state of each such run.
- The listener of the worker lost cancel notices (a reconnect, or a full queue), or a notice could not be read. The worker reads the claim state of every held run.
- The child asks for the start of its attempt, and the database answers a lost claim. The child stops before it runs the body.

The claim state of a run is one of these:

| State | Meaning | Action |
| ----- | ------- | ------ |
| Held | The row is CLAIMED, or RUNNING, at this worker and claim generation. A set finalizing mark does not change this | None |
| Ended by this claim | The attempt of this claim is in history | None |
| Cancelled by an operator | An operator cancelled the task while this claim ran it | The operator cancel |
| Lost | Any other state of the row, or no row | The stop of a lost claim |

The read has a deadline of 2 s for the connection plus at least 5 s for the statement. A read that fails is tried again at the next heartbeat miss or listener gap.

Time from the loss to the stop, with a reachable database, is at most `2 × runner_heartbeat_interval_ms + 17 s`:

- One heartbeat pass interval: `runner_heartbeat_interval_ms`.
- The deadline of the heartbeat statement: `runner_heartbeat_interval_ms` + 10 s.
- The claim-state read: 2 s + 5 s.

With the default interval of 30 s, this is 77 s.

The stop of a lost claim sends the cancel with the cause `CLAIM_LOST` to the run:

<!-- members: Execution -->
| Mode | The stop |
| ---- | -------- |
| `ISOLATED` | The worker kills the child `cancel_grace_ms` after the cancel when the task declares a grace (100 to 10,000 ms). Without a declared grace, it kills the child at once |
| `SHARED_ASYNC` | The task gets the cancel at its next `await`. After `cancel_grace_ms`: a second cancel and the cancel rounds. The child then takes no new task |
| `SHARED_THREAD` | The task reads the cause. A thread cannot be stopped. The child takes no new task, and the worker kills it when no task in it has time left: at the latest at the `timeout_ms` of its tasks |

Result:

- The worker writes nothing for the stopped attempt. Its record is `NotHeld`.
- The writes of the stopped body to horsies tables are refused by the fence.
- Effects of the body outside horsies that no [fencing token](/horsies/concepts/fencing-token/) guards go on until the stop ends the body. For an `ISOLATED` task with a declared grace, that is up to `cancel_grace_ms` after the cancel, next to the new attempt. For a `SHARED_THREAD` task, it is up to its `timeout_ms`.
- Between the loss and the cancel, the body runs on for the time stated above.
- A run whose result reached the worker before the stop reached the body is written as without a stop. The fence answers that the claim is not held, and nothing is stored.
- Until the child of the stopped run can no longer run it (the child reported the end and takes its next task, or its exit is seen), its child or seat counts as taken in the claims of the worker, and the worker claims no row of its task. The next attempt runs on another worker, or on this worker after that. See [Budgets per Execution Class](/horsies/workers/concurrency/#budgets-per-execution-class).

The stop needs a worker that runs. For a worker that cannot act, see [The Run Lease of a Child](#the-run-lease-of-a-child).

On Linux, with `fail_stale_running=True`, the worker sees a suspend that its kernel goes through (suspend to RAM, suspend to idle, hibernate): its heartbeat watchdog reads the boot clock next to the monotonic clock every 250 ms. At a suspend the worker runs one heartbeat pass at once, so the runs whose claims were recovered during the suspend are stopped without waiting for the next pass. A pass that started after the suspend must get an answer from the heartbeat statement by the end of the fail-closed window counted on the boot clock, and never sooner than `2 × (runner_heartbeat_interval_ms + 10 s) + 250 ms`. The claim-state read of the runs that it missed must then end within 34 s of that answer; when that read fails, the worker runs one more pass at once. Otherwise the worker fails closed with exit code 77. A hypervisor pause, a live-migration stop or a stop of the VM process does not go through the kernel's suspend path, and the worker does not see it as a suspend. On other platforms, and when the boot clock cannot be read, the worker sees no suspend. No fault row covers a suspend.

## Heartbeat Flow

<!-- todo:diagram-needed - Heartbeat sequence diagram -->

```text
CLAIMED                          RUNNING
   │                               │
   │  Claimer heartbeat            │  Runner heartbeat
   │  (from main process)          │  (from main process)
   │                               │
   ├──── HB ────┐                  ├──── HB ────┐
   │            │                  │            │
   ├──── HB ────┤  30s interval    ├──── HB ────┤  30s interval
   │            │                  │            │
   └────────────┴──────────────────┴────────────┴───>
```

## Stale Detection

The reaper periodically checks for stale tasks:

```text
# Simplified logic
for task in tasks.filter(status='CLAIMED'):
    last_hb = get_latest_heartbeat(task, role='claimer')
    if now - last_hb > claimed_stale_threshold:
        requeue(task)  # Safe - code never ran

for task in tasks.filter(status='RUNNING'):
    # Only the beats of this attempt: an earlier attempt's beats are older than started_at
    last_hb = get_latest_heartbeat(task, role='runner', since=task.started_at) or task.started_at
    if task.finalizing_at is recent:
        continue  # Child finished; parent may still be committing the result
    if now - last_hb > running_stale_threshold:
        fail(task)  # Not safe to requeue
```

## Recovery Actions

### Stale CLAIMED → PENDING

When a CLAIMED task has no recent claimer heartbeat:

- **Safe to requeue**: User code never started
- Task reset to PENDING
- Another worker will claim it
- No data corruption risk

A start that a child cannot confirm or that the database refuses runs no task code. The worker handles it by the cause:

- A start that is not confirmed, and that no server refused for good: nothing reached the server (no connection, a refused login such as `28P01`, a refused TLS certificate, a closed pool), the reply of the start is lost or late, or the cause may clear: SQLSTATE classes 08, 40, 53, 55, 57, and the answers of a server for its own state (`read_only_sql_transaction` `25006`, a standby or a demoted primary during a failover; `idle_in_transaction_session_timeout` `25P03`; `io_error` `58030`). The worker releases the attempt, from CLAIMED or from RUNNING when the start committed, fenced on its claim. No attempt is charged. The row is not claimed again for 1 s to 1.25 s (its `next_retry_at`: 1 s and a jitter of up to 25 %), and the worker wakes its queue when that wait ends, at most once per queue per 1.25 s; the row keeps its place in the queue.
- A start refused for good: the server ran the start statement (or the stop of a workflow task whose start missed) and refused it with a permanent SQLSTATE, or its answer does not decode. The worker charges the attempt with the code `START_REFUSED`, under the retry policy of the task. A retry runs only when `retry_for` names `START_REFUSED`, after the policy's backoff, and counts against `max_retries`. In a shared child only that run ends; the other runs of the child go on. When the database refuses the charge too, nothing is released. A RUNNING row waits for stale RUNNING recovery. A CLAIMED row waits until its claim lease ends: the claimer heartbeat renews the lease of each CLAIMED row of the worker until `claimed_at` + `max_claim_renew_age_ms` (180 s by default), and then the last lease (`claim_lease_ms`, 60 s by default) runs out, so the row is claimable again about 4 minutes after its claim with the defaults. Each later claim that meets the same refusal waits this long again.

### Stale RUNNING Recovery

When a RUNNING task has no recent runner heartbeat:

- **Not safe to blindly requeue**: Code was executing, may have partial side effects
- If the task has a retry policy with `WORKER_CRASHED` in `retry_for` and retries remaining: scheduled for retry (returns to PENDING with `next_retry_at`)
- Otherwise: marked as FAILED with `WORKER_CRASHED` error
- Recent `finalizing_at` suppresses recovery so a completed child is not failed
  while the parent is still writing terminal state
- Only the runner heartbeats sent at or after the task's `started_at` count. A
  task with no such heartbeat counts from `started_at`. A heartbeat of an
  earlier attempt of a retried task never counts for the new attempt

`running_stale_threshold_ms` measures missing heartbeats, not task wall-clock
duration. A task can run longer than the threshold while its child holds it and
the worker writes its runner heartbeats.

A task that returned and whose end did not commit stays RUNNING with its finalizing mark. The reaper treats it as a crashed attempt when the mark is older than `finalizing_stale_threshold_ms` and no runner heartbeat is newer than `running_stale_threshold_ms`: `WORKER_CRASHED`, with a retry when the retry policy allows it. The body of the task ran, so its side effects happened. See [The End of an Attempt](#the-end-of-an-attempt) for how long the worker sends the end again and what loses it.

### Child Process Crash

Each task runs in its own child process. When a child exits abnormally (a segfault in a C extension, a kill by the operating system such as an out-of-memory kill, `os._exit()` in task code, or the kill after `timeout_ms`), the worker detects this at once, without waiting for heartbeats. It recovers the task of that child and starts a new child in that slot:

<!-- members: TaskStatus subset -->
- CLAIMED task (user code not started): returned to PENDING
- RUNNING task (user code started): if the task has a retry policy with `WORKER_CRASHED` in `retry_for` and retries remaining, scheduled for retry; otherwise marked as FAILED with `WORKER_CRASHED` error

The worker writes this only after it sees the child exit. If the child does not exit within 30 seconds of a kill by the worker, the worker writes nothing and logs at critical level. A RUNNING task then goes through the stale RUNNING recovery above, and a CLAIMED task is claimed again when its claim lease ends.

Other children and their tasks continue. The worker also kills the subprocesses that the lost child leaves in its session. A task that exceeded `timeout_ms` fails with `TASK_TIMEOUT` instead, also only after the worker sees the child exit.

### Workflow Task Recovery

When a worker crashes during a **workflow** task, the reaper marks `tasks.status = FAILED`, but the worker dies before its phase 2 (`horsies_workflow_node_finish`). This leaves `workflow_tasks.status` stuck in `RUNNING` while the underlying task is already terminal.

The recovery loop detects this mismatch automatically:

1. Finds `workflow_tasks` rows in non-terminal status where the linked `tasks` row is terminal (`COMPLETED`, `FAILED`, or `CANCELLED`)
2. Deserializes the task's stored result
3. If no result is stored, synthesizes an error result:
   - `WORKER_CRASHED` for failed tasks
   - `TASK_CANCELLED` for cancelled tasks
   - `RESULT_NOT_AVAILABLE` for completed tasks with missing results
4. Triggers the normal completion path: updates `workflow_tasks` status, applies `on_error` policy, propagates to dependents, and checks workflow completion

This runs before workflow finalization, so dependents are resolved in the same recovery pass.

## Configuration

The `recovery` section of the app config sets the heartbeat intervals, the stale thresholds and the reaper interval. The fields, their defaults and their ranges are on [Recovery Config](/horsies/configuration/recovery-config/#fields). The API is on the client pages: [Recovery Configuration](/horsies/configuration/app-config/#recovery-configuration) (Python) and [AppConfig](/horsies/rust/configuration/app-config/#appconfig) (Rust), and [Recovery](/horsies/typescript/configuration/app-config/#recovery) (TypeScript).

## Timing Guidelines

### Rule: Thresholds Hold the Heartbeats

- With `fail_stale_running=True` (the default): `running_stale_threshold_ms >= 2 × (runner_heartbeat_interval_ms + 2_000)`. The worker stops when no heartbeat lands for half of the threshold, and that half must hold one interval plus the time the next heartbeat takes to land.
- With `fail_stale_running=False`: `running_stale_threshold_ms >= 2 × runner_heartbeat_interval_ms`.
- `finalizing_stale_threshold_ms >= 2 × runner_heartbeat_interval_ms`.
- `claimed_stale_threshold_ms >= 2 × claimer_heartbeat_interval_ms`.

A config that breaks a rule is refused with code `HRS-204`, which names the fields and the smallest valid value.

For example, with `runner_heartbeat_interval_ms` at 30,000 and `fail_stale_running` on:

- `running_stale_threshold_ms` at 64,000 is valid: 2 × (30 s + 2 s).
- `running_stale_threshold_ms` at 60,000 is refused: its half, 30 s, leaves no time for a heartbeat to land.
- `finalizing_stale_threshold_ms` at 60,000 is valid: 2 × 30 s.

The Python example is in [Threshold Rules](/horsies/configuration/app-config/#threshold-rules).

### For CPU-Heavy Tasks

A task that holds the GIL does not delay its runner heartbeats, because the worker process writes them, from a thread that runs no other work of the worker. A CPU-bound task needs no extra margin in the thresholds when the worker process gets the CPU it asks for. The thread does not protect the run-lease renewals of the children: they run on the worker runtime, and a stall of that runtime delays them (see [Runner Heartbeat](#runner-heartbeat)).

The thread does not protect the heartbeats from a CPU limit of the whole container, such as a cgroup CPU quota. The children share that limit with the worker process. When the tasks use all of it, the kernel stops every thread of the container until the next quota period, the heartbeat thread too, and each thread that runs gets about an equal part of the limit. With a limit of `L` CPUs, `N` children that each keep one CPU busy, a quota period `p` (100 ms by default), and `c` seconds of CPU for one heartbeat pass, a heartbeat takes about this long to land:

```text
landing time = c × (N + 1) / L + p
```

Set `running_stale_threshold_ms` to at least `2 × (runner_heartbeat_interval_ms + landing time)`. The smallest threshold that `HRS-204` accepts holds a landing time of 2 s. For example, with `L` = 0.25, `N` = 4 and `c` = 20 ms, the landing time is 20 ms × 5 / 0.25 + 100 ms = 0.5 s. A pass on an open connection needs little CPU. A pass that opens a new connection, after a failed attempt, also runs the TLS handshake and the password authentication, and needs more.

### For Quick Tasks

Fast tasks can use tighter detection: for example, `runner_heartbeat_interval_ms` at 10,000 (10 seconds) and `running_stale_threshold_ms` at 40,000 (40 seconds). The worker stops when no heartbeat lands for 20 seconds, so a heartbeat may take up to 10 seconds to land. The Python example is in [Quick Tasks](/horsies/configuration/app-config/#quick-tasks).

### Recovery Time After a Worker Stops

A child process crash is detected at once (see [Child Process Crash](#child-process-crash)). When the whole worker process or its machine stops, its children stop too, and its CLAIMED and RUNNING tasks are recovered by the reaper, which runs inside workers.

When the worker process ends and its machine runs on, the server releases its [liveness lock](#worker-liveness-lock) at once. A reaper finds the lock free at its next pass (`check_interval_ms`), and recovers the tasks at its first pass at least the owner-gone span of that worker after that: its regain bound plus 15 seconds. The regain bound follows the declared [outage tolerance](/horsies/configuration/app-config/#regain-bound). With one host in the session URL, the default thresholds and the default reaper pass every 30 s:

| `database_outage_tolerance` | Regain bound | Owner-gone span | Recovery after the worker stops |
|-----------------------------|--------------|-----------------|---------------------------------|
| `OutageTolerance.none()` | 35 s | 50 s | 1 to 1.5 minutes (passes 60 s apart) |
| `tolerate(duration=25 s, ...)` | 60 s | 75 s | 1.5 to 2 minutes (passes 90 s apart) |
| `tolerate(duration=60 s, ...)` | 95 s | 110 s | 2 to 2.5 minutes (passes 120 s apart) |

A larger tolerance rides through a longer database outage and recovers the tasks of a dead worker later. Each worker is judged by its own recorded bound, so workers with different outage tolerances on one database each get their own span. The recorded bound does not say whether the worker fails closed: give every process that shares a database the same `fail_stale_running` (see [When the Worker Cannot Write Heartbeats](#when-the-worker-cannot-write-heartbeats)).

When the server does not see the session end, for example when the machine of the worker lost power or its network, the lock stays held until the server's TCP keepalive or `tcp_user_timeout` ends the session. Set `tcp_keepalives_idle`, `tcp_keepalives_interval` and `tcp_keepalives_count`, or `tcp_user_timeout`, on the server (the PostgreSQL settings) to bound that time. Until then the heartbeat thresholds apply: the reaper treats a task as stale `running_stale_threshold_ms` after its last runner heartbeat and acts on it at its next pass. With the defaults (heartbeat every 30 s, threshold 300 s, reaper pass every 30 s), recovery happens 4.5 to 5.5 minutes after the worker stops.

A `WORKER_CRASHED` retry then waits its retry policy delay, counted from recovery. If no worker is running, recovery waits until a worker starts.

Until then, the `RUNNING` rows of the dead worker count against each queue's `max_concurrency`. A new worker has free children, but a queue at its limit waits for the reaper.

To recover faster, lower `runner_heartbeat_interval_ms` and `running_stale_threshold_ms` together. A lower threshold also makes a worker stop sooner when it cannot reach the database (after half of the threshold, when `fail_stale_running` is on; see [When the Worker Cannot Write Heartbeats](#when-the-worker-cannot-write-heartbeats)), and raises the risk of [false positives](#false-positives-tasks-marked-stale-but-running).

## Database Schema

Heartbeats are stored in the `horsies_heartbeats` table:

| Column | Type | Description |
| ------ | ---- | ----------- |
| `id` | int | Auto-increment ID |
| `task_id` | str | Task being tracked |
| `sender_id` | str | Worker id |
| `role` | str | 'claimer' or 'runner' |
| `sent_at` | datetime | Heartbeat timestamp |
| `hostname` | str | Machine hostname |
| `pid` | int | Process ID of the sender |

## Manual Recovery

Three calls do by hand what the reaper does, each with a threshold that the call takes:

- The stale read lists the RUNNING tasks whose latest runner heartbeat since their start, or their start when they have none, is older than the threshold. It changes nothing.
- The RUNNING pass recovers stale RUNNING tasks as [Stale RUNNING Recovery](#stale-running-recovery) states, and returns the number of tasks that it retried or failed.
- The CLAIMED pass returns stale CLAIMED tasks to PENDING as [Stale CLAIMED → PENDING](#stale-claimed--pending) states, and returns the number of tasks that it requeued.

The API is on the client pages: [Broker Methods](/horsies/monitoring/broker-methods/#methods) (Python: the three calls) and [Health Reads](/horsies/rust/monitoring/health-reads/) (Rust: the stale read), and [Stale and Expired Tasks](/horsies/typescript/monitoring/health-reads/#stale-and-expired-tasks) (TypeScript).

## Disabling Recovery

See [Disabling Recovery](/horsies/configuration/recovery-config/#disabling-recovery).

## Partitioned Storage and Cleanup

`horsies_heartbeats` is partitioned by hour. Workers create partitions ahead
of writes — at startup and on a periodic maintenance pass every
`partition_maintenance_interval_seconds` (default 900s), keeping
`heartbeat_leaf_horizon_hours` (default 6) complete future partitions
available.

The same pass prunes: per finite retention class, every partition past its
horizon is detached (`DETACH PARTITION CONCURRENTLY`, under a 5 s statement
timeout) and dropped whole — there is no row-delete pass and no row-by-row
scan. A refusal — recovery evidence still pinning a partition, or a reader
holding the detach past its timeout — skips that partition and reports it
with its reason on the worker health surface, and the partition is retried
on every pass until the blocker clears. The `forever` history class is
never pruned.

Detach latency is a rule, not a constant: the age of the longest in-flight
transaction that could still touch the parent, plus a few milliseconds. It
does not scale with partition size, and readers are never blocked — the
concurrent detach waits so that queries do not. In production the wait is
capped at 5 s: a longer-lived reader produces a contained timeout and a
retry on the next pass, never a stalled worker.

`heartbeat_retention_hours` was removed in 0.5.0 — setting it fails
validation naming the successor, because a row-delete window no longer
exists.

Partition coverage requires the worker role to hold `CREATE` on the partition
parents. A deployment that withholds that privilege must create partitions
from an external cron instead; coverage health is published on the worker
health surface and fails **before** fewer than two future partitions remain,
so the alarm precedes the lapse rather than reporting it.

## Troubleshooting

### False Positives (Tasks Marked Stale But Running)

With `fail_stale_running` on, a worker that cannot write runner heartbeats kills its tasks before the reaper acts on them. A task can still be marked stale while it runs when the worker process itself cannot run its threads:

- The worker process is paused, for example by SIGSTOP or a frozen container, while its children run. With `fail_stale_running` on, each child ends itself at the end of its [run lease](#the-run-lease-of-a-child), before the reaper may recover its tasks, so the body of the first attempt does not run next to a retry
- C code in the worker process, such as a C extension call in a workflow's `build_with()`, holds the GIL for longer than `running_stale_threshold_ms` minus one heartbeat interval. Python code does not: it lets other threads run

Raise `running_stale_threshold_ms`, for example to 600,000 (10 minutes).

The [liveness lock](#worker-liveness-lock) does not recover the tasks of a paused worker: it keeps its lock. When the reaper retries such a task while the first attempt still runs, the [fencing token](/horsies/concepts/fencing-token/) lets your store refuse the late writes of the first attempt. With `fail_stale_running=True`, the lock does not recover the tasks of a live worker either. A worker whose lock is not held for its regain bound ends before a reaper can judge it gone: the reaper waits that bound plus 15 seconds. A worker that takes its lock again writes a new generation, so two losses of its lock do not count as one.

### Worker Exits With Code 79

The worker held a task, and its liveness lock was not held for its regain bound (the declared outage duration plus the regain overhead; see [Database Outage Tolerance](/horsies/configuration/app-config/#database-outage-tolerance)). The log names the last cause: a connection that ended, or a new connection or lock statement that failed. Check the connectivity of the worker host to the session URL.

### Worker Exits With Code 82

The worker's release line was superseded: an advance of the database to a newer release line was requested from the worker's line, so the worker stopped claiming, drained, and exited with code 82. A worker that read a database already past its line (it missed the request) kills every child that holds a task and exits with code 82 at once, with no drain. A worker that starts while the database is at a newer line, or while an advance away from its line runs, exits 82 at its start.

Start the worker again with a wait, as after every other exit code. See [Supervisor](/horsies/workers/worker-architecture/#supervisor). A restarted worker of the older line exits 82 again until the rollout replaces its image. The restart takes no lock and does not delay the advance.

An abandoned advance request (the command that requested the advance was killed during its wait) has no holder. The older workers exit 82, and a supervisor that does not restart them keeps them stopped. A worker of the older line that starts and finds such a request notes the time of its first read. It exits 82 until 10 minutes (the abandonment grace) have passed from that time with no holder. After the grace it withdraws the request, and the fleet claims again. A supervisor that restarts after exit code 82 with a wait does this by itself. Two faster ways out: run `horsies upgrade --withdraw`, which withdraws the request at once, or run `horsies upgrade` again. See [Abandoned Drain](/horsies/operations/upgrading-the-release-line/#an-abandoned-drain).

### Worker Exits With a Runner Heartbeat Error

The log names the cause: the heartbeat thread died, or no heartbeat landed for half of `running_stale_threshold_ms`, with the last database error. Check the database connectivity of the worker host. Under a slow database, raise `running_stale_threshold_ms`: the worker stops after half of it, and the heartbeat attempts may take that half less one `runner_heartbeat_interval_ms` to land. One attempt is bounded: its connect and its statement have one `runner_heartbeat_interval_ms`. A statement with no reply by then gets a cancel request (sent within 5 s) and 5 s more for its reply. A statement with no successful reply by then fails, and the next attempt opens a new connection. So when one heartbeat statement takes longer than one `runner_heartbeat_interval_ms`, a larger `running_stale_threshold_ms` does not help: raise `runner_heartbeat_interval_ms`.

### Tasks Not Recovering

Check:

- `requeue_stale_claimed` / `fail_stale_running` enabled?
- Reaper loop running? (Check worker logs)
- Database connectivity?
