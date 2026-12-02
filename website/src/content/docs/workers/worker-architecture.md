---
title: Worker Architecture
section: shared
summary: Worker-owned child processes for claiming and executing tasks.
related: [concurrency, heartbeats-recovery, shared-async-tasks, shared-thread-tasks, ../../concepts/architecture]
tags: [workers, architecture, child-processes]
---

## Overview

<!-- todo:diagram-needed - Worker process architecture -->

```text
┌─────────────────────────────────────────────────────────┐
│  Worker Process (Main)                                  │
│  - Subscribes to NOTIFY channels                        │
│  - Claims tasks from PostgreSQL                         │
│  - Assigns tasks to child slots                         │
│  - Writes runner heartbeats (own thread, not the loop)  │
│  - Writes results back                                  │
│                                                         │
│  ┌─────────────────────────────────────────────────┐    │
│  │  Slots (one child, one socket each)             │    │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐            │    │
│  │  │ Child 1 │ │ Child 2 │ │ Child N │  ...       │    │
│  │  │ Task A  │ │ Task B  │ │ (idle)  │            │    │
│  │  └─────────┘ └─────────┘ └─────────┘            │    │
│  └─────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────┘
```

## Process Model

A worker owns one child process per slot:

- **Main process**: Coordinates claiming, dispatching, result handling, and writes the runner heartbeats of the running tasks
- **Isolated children**: Execute task code in isolation, one task at a time. Set by `IsolatedChildren(count=N)` in the [worker profile](/horsies/workers/worker-profiles/)
- **Shared async children**: Execute up to `seats` `SHARED_ASYNC` tasks at once, as coroutines on one event loop. Set by `SharedAsyncChildren(count=N, seats=K)`. See [Shared Async Children](#shared-async-children)
- **Shared thread children**: Execute up to `seats` `SHARED_THREAD` tasks at once, each on a thread of its own. Set by `SharedThreadChildren(count=N, seats=K)`. See [Shared Thread Children](#shared-thread-children)

Each child:

- Starts from the [preload parent](#preload-parent) on Linux, and with `exec` on other platforms. It inherits no socket or lock from the worker.
- Has its own session, so a kill also reaches the subprocesses of its task.
- Has its own socket to the worker. Tasks and results move over it as JSON frames.

Benefits of isolated children:

- GIL doesn't block concurrent task execution
- A crash, a timeout, or an exit in one child affects only the task of that child
- Memory isolation between tasks

Shared children trade these for more tasks per process. See [Choosing an Execution Mode](/horsies/workers/execution-modes/).

## Failure Isolation

Each isolated child holds one task, so a failure stays with that task. A shared child holds the tasks of its seats, so a crash or a kill of it ends every task in it; see [Shared Async Children](#shared-async-children) and [Shared Thread Children](#shared-thread-children).

| Case | Result |
| ---- | ------ |
| A task exceeds `timeout_ms` | Its child and the subprocesses in its session are killed. After the child exits, the task fails with `TASK_TIMEOUT`. Other tasks continue |
| A child crashes (segfault, out-of-memory kill, `os._exit()`) | The worker sees the exit at once and recovers that task. Other tasks continue |
| An operator cancels a running task | The cancel records the attempt as `CANCELLED` and moves the task to history. The worker sends the cancel to the child of the run, and the task code gets it. With `cancel_grace_ms` on an `ISOLATED` task, the worker kills its child when the code has not stopped `cancel_grace_ms` later. Other tasks continue. See [Action Semantics](/horsies/monitoring/action-semantics/#cancelling-a-running-task) |
| The worker dies | Each child stops at once, also while C code holds the GIL. A subprocess that a task started keeps running, because the child cannot act after a SIGKILL |
| A supervisor sends SIGTERM to every process | Running tasks continue, and the worker drains them |
| A task forks a helper, then its child dies | The worker sees the death at once. The helper does not hide it |
| A timeout fires as a task ends | The kill is bound to that task, so it cannot reach the next task. The killed child takes no next task |
| An `async def` task returns while asyncio tasks that it started are still on the loop | The child waits up to 1 s for them, then cancels them in three rounds 0.1 s apart. The worker writes what the task returned after that work ended, and replaces the child. The deadline no longer applies. Work still alive after the rounds, or no report within 26.3 s of the return: the worker kills the child, and writes what the task returned after the exit. See [Async Tasks](/horsies/tasks/defining-tasks/#async-tasks) |
| A task holds the GIL in C code | Its runner heartbeats continue: the worker process writes them, so the reaper does not fail the task |
| The worker cannot write runner heartbeats for half of `running_stale_threshold_ms`, or its heartbeat thread dies | With `fail_stale_running` on, the worker kills every child that holds a task, stops, and exits non-zero. With it off, the worker logs it and runs on. See [When the Worker Cannot Write Heartbeats](/horsies/workers/heartbeats-recovery/#when-the-worker-cannot-write-heartbeats) |

### Out-of-Memory Kills

On Linux, the kernel picks the process that an out-of-memory kill ends by its memory use plus its `oom_score_adj`. Each process that the worker starts sets its own `oom_score_adj` to 1000, the maximum, before its program runs:

- Each task child of each mode (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`), in Python, Rust and TypeScript.
- The [preload parent](#preload-parent). Each child that it forks gets the same value.
- The child that runs the [event handlers](/horsies/workers/event-handlers/).

The worker process keeps its own value, normally 0. So the kernel kills any child before the worker, whatever their sizes. Among the children, the one that uses the most memory goes first. The worker sees the exit, ends the tasks of that child on the crash path, and starts a new child. A subprocess that a task starts gets the value of its child.

One out-of-memory event can still kill two processes. The first victim can leave the process list of its cgroup shortly before its memory is free. An allocation at the limit in that time starts a second kill, which cannot see the first victim. The second victim is another child, never the worker. Its tasks also take the crash path: they end `FAILED` with `WORKER_CRASHED`, or run again when `WORKER_CRASHED` is in `retry_for`.

A child that cannot set its value runs on with the value of the worker, and the kernel does not prefer it over the worker. Causes: no writable `/proc`, or a process that is not dumpable. The worker logs the first such child once, as a warning that starts with `Child pid=`.

Other platforms have no `oom_score_adj`, and nothing changes there.

Memory limits:

- Give the worker a memory limit of its own: a container limit, `MemoryMax=` of a systemd unit, or a Kubernetes container limit. An out-of-memory kill then ends a process of this worker only. Without such a limit, the children are also the first victims of an out-of-memory kill of the whole host, before every other process on it.
- Size the limit as [Sizing](/horsies/workers/concurrency/#sizing) shows. Set the memory limit of each mode below it ([Memory Recycling](/horsies/workers/concurrency/#memory-recycling)), so the worker replaces a child that grows before the kernel kills it.
- Make the supervisor keep the other processes alive after one kill. systemd: set `OOMPolicy=continue` (see [systemd](#systemd)). Kubernetes on cgroup v2: the kubelet sets `memory.oom.group` on each container unless its configuration has `singleProcessOOMKill: true`, so one kill ends every process of the container. Docker does not set `memory.oom.group`, and a kill ends only its victim.
- Do not give the worker an `oom_score_adj` of 1000 (for example `docker run --oom-score-adj 1000`). The children cannot then rank above it.
- Kubernetes: give the worker pod the `Guaranteed` QoS class, with `requests.memory` equal to `limits.memory` (and CPU requests equal to limits, which the class needs). The kubelet gives a `Guaranteed` container an `oom_score_adj` of -997. It gives a `Burstable` container `1000 - 1000 × memory request / node memory`, at least 2 and at most 999, and a `BestEffort` container 1000. For example, a request of 512 MiB on a node with 64 GiB gives 992. A child at 1000 then outranks the worker by only 8 per mille of the memory limit, so a worker that uses more than that more than a child is killed first.
- At start on Linux, the worker reads its own `oom_score_adj`. When the value is above 500, it logs one warning that starts with `The worker has oom_score_adj`. At 500, the worker must use more than half of the memory limit more than a child to outrank it. When the worker cannot read the file, it logs one warning that starts with `The worker could not read its own oom_score_adj`.

## Execution Flow

### 1. Startup

A worker starts from the CLI of its client, with the name of a worker profile. The commands are on the client pages: [`horsies worker`](/horsies/cli/#horsies-worker) (Python) and [`worker`](/horsies/rust/cli/#worker) (Rust), and [`worker`](/horsies/typescript/cli/#worker) (TypeScript). The start steps:

1. Load app from module
2. Import task modules (for registry population)
3. Start the preload parent (Linux)
4. Start N children (each loads app independently). A child whose app has an `async def` task creates its event loop before it reports ready
5. Wait until each child reports ready
6. Subscribe to NOTIFY channels

### 2. Main Loop

```text
while not stopped:
    await claim_and_dispatch_all()
    await wait_for_any_notify()
```

1. **Claim pass**: Query for available tasks, claim them
2. **Dispatch**: Assign claimed tasks to child slots, oldest first
3. **Wait**: Block on NOTIFY until new tasks arrive
4. Repeat

### 3. Claiming

One stream per queue and execution class, simplified:

```sql
WITH next AS (
  SELECT id FROM tasks
  WHERE queue_name = :queue
    AND execution = :class
    AND status = 'PENDING'
    AND enqueued_at <= now()
    AND (good_until IS NULL OR good_until > now())
  ORDER BY priority ASC, enqueued_at ASC, id ASC
  FOR UPDATE SKIP LOCKED
  LIMIT :take
)
UPDATE tasks SET status='CLAIMED', claimed_at=now()
FROM next WHERE tasks.id = next.id
RETURNING tasks.id, tasks.execution
```

Key features:

- `FOR UPDATE SKIP LOCKED`: Non-blocking concurrent claiming
- One budget per execution class that the worker runs children for; see
  [Budgets per Execution Class](/horsies/workers/concurrency/#budgets-per-execution-class)
- Priority ordering within one class: Lower priority number = higher priority
- FIFO within same priority
- Expiry check: Skip tasks past `good_until`
- Class check: a claimed row of a shared class whose registered task has
  another class goes back to the queue as `ISOLATED`

### 4. Task Execution

In child process:

1. Set the row RUNNING. A workflow task also sets its node RUNNING, in one transaction with the row
2. Resolve task from registry by name
3. Deserialize arguments
4. Call task function. An `async def` task runs on the event loop that the child created at boot. The child keeps that loop until it stops, and the loop runs only while an async task runs
5. Serialize the result
6. Mark the row finalizing, and report the result. When the body of an `async def` task returned with asyncio tasks still on the loop, the child reports the return with the result, waits up to 1 second for that work, and cancels the work that is still alive. When that work has ended, it marks the row finalizing and reports how the work ended; work that did not stop gets no marker. The worker writes the result only after that report, and replaces the child

The child runs no heartbeat thread. While the child holds the task, a thread of the worker process writes its runner heartbeats. See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/#runner-heartbeat).

### 5. Result Handling

Main process receives result from child:

1. Parse the task result (ok or err)
2. Check for retry eligibility
3. Update task status (COMPLETED or FAILED)
4. Send NOTIFY for result waiters

A plain task that succeeded is written in a batch. Its finalizer hands the
outcome to the finalize batcher of the worker process and waits for the answer
of its own row. One statement in autocommit writes up to 64 rows
(`horsies_complete_tasks_fused`; a batch of one row runs
`horsies_complete_task_fused` itself). For each row, in task-id order, it
checks the claim generation, writes the attempt, moves the row to the history,
and wakes the workers of the queue. That is one database round trip per batch
with the defaults (`PostgresConfig.worker_pool_pre_ping=False`).

- The batcher has no timer. Two flushers write whenever rows wait, each on a
  connection of the worker pool. A lone row is written at once. The rows that
  come while both flushers write form the next batch.
- When a full batch of 64 rows waits while both flushers write, one more
  flusher starts, up to the size of the worker pool. Such a flusher writes full
  batches only, so it never makes a batch smaller.
- A finalizer ends, and frees its seat, only after the statement of its batch
  returned. So a seat is free only after the commit of its row.
- A row that the server refuses (for example a row whose retention class has
  no history partition) refuses the whole statement, and no row of it commits.
  The batcher then writes each row of that batch alone, once: the other rows
  commit, and the refused row takes a phase-1 error.
- A lost reply is a retryable error for each row of the batch. The run that
  retries a row finds it already applied when the batch committed.
- At a stop, the batcher closes after the finalizers: it writes the queued
  rows, for at most 10 seconds.

A workflow task is written in two phases, each with its own commit, so an
error in phase 2 never undoes phase 1.

- Phase 1, a success: one statement in autocommit
  (`horsies_finish_workflow_success`). It takes the task advisory lock, then
  the row lock under the claim generation, writes the attempt, and moves the
  row to the history with the phase-2 record of its node. It sends no wake.
  A failure, a timeout or a crash is the read of the retry facts and one
  call of `horsies_finish_failed_attempt`.
- Phase 2: one transaction that holds the workflow row lock from its first
  statement to its COMMIT. The first statement writes the node, deletes its
  phase-2 record, sends the capacity wake of the task's queue, which the
  COMMIT delivers, and returns whether a node of the workflow waits for this
  node. The engine then applies the failure policy, promotes the dependents
  and checks the completion of the workflow. A node that no node waits for
  does not read its dependents. One update moves the promoted dependents
  from PENDING to ENQUEUED, and the task of each one is inserted and linked
  in one statement per node, all in one round trip.
- A lost reply in phase 1 is a retryable error. The run that retries it
  finds the task already applied, reads the stored result, and runs phase 2.
  A worker that stops between the phases leaves the phase-2 record, and the
  recovery pass runs phase 2.

Round trips with the defaults (`worker_pool_pre_ping=False`; with it on, one
more per phase whose connection waited in the pool for more than 1 s):

| Finalize of a workflow task | Phase 1 | Phase 2 |
|---|---|---|
| Success, promotes its dependents | 1 | 8 |
| Success, the last node of the workflow | 1 | 7 |
| Failure, its dependent is skipped (`on_error=FAIL`) | 2 | 12 |
| Failure, the last node of the workflow (`on_error=FAIL`) | 2 | 8 |

## Shared Async Children

A shared async child runs `SHARED_ASYNC` tasks of the claimed rows. It has four threads:

- The control thread reads the frames of the worker. It hands each frame to the event loop, so EOF still means the worker is gone, whatever the loop does.
- The main thread runs the event loop from the end of the start steps to the stop frame. A run frame starts its task at once on a free seat, as an asyncio task, while other tasks run.
- The writer thread writes the frames of the child. The loop queues a frame and returns, so a worker that reads slowly never stops the loop.
- The watchdog thread watches the event loop. When the loop has not turned for 5 seconds, it names the task that holds the loop, with the source line, and reports it to the worker through the writer thread. The encode of a returned result does not count toward the 5 seconds.

The start steps, after the import of the app and the `on_child_start` hooks: the child opens an async connection pool on its loop, runs the [`on_shared_async_child_start` hooks](/horsies/workers/child-process-hooks/#shared-async-child-start-hooks), and sends its ready frame. Each task then runs on the loop: the RUNNING update, the task body, and the finalizing marker. Each write goes through the async pool, so no write of the child blocks the loop.

The worker places each `SHARED_ASYNC` task on the open shared child with the fewest tasks in flight and a free seat. Each result frame names its run, and a free seat takes the next queued task at once. The runner heartbeats of every task of the child come from the worker process, as for an isolated child.

| Case | Result |
| ---- | ------ |
| A task reaches `timeout_ms` | The child cancels it. When its coroutine and the work that it started have ended, the worker writes `TASK_TIMEOUT`, the retry and the next workflow step. Other tasks of the child continue |
| A task returns a value after its deadline fired | The outcome is `TASK_TIMEOUT` |
| A task is still alive `cancel_grace_ms` after its cancel | The child cancels it a second time, with the asyncio tasks that it started, in up to three rounds 0.1 s apart. The child takes no new task, and a new child replaces it when its tasks end |
| A task is still alive after the cancel rounds | The task is stuck and keeps its seat. The worker kills the child when every task left in it is stuck; each fails with `TASK_TIMEOUT`, and its retry runs in an isolated child |
| The event loop has not turned for 5 s | The worker kills the child at once. The task that held the loop fails with `TASK_BLOCKED_LOOP` and retries isolated; each other task before its deadline fails with `NEIGHBOUR_BLOCKED_LOOP`; a task past its deadline with `TASK_TIMEOUT` |
| The child reports neither the second cancel nor the end of a task by `timeout_ms + cancel_grace_ms + 10 s` | C code holds the GIL in the child. The worker kills it: each task past its deadline fails with `TASK_TIMEOUT`, and every other task takes the crash path. A task that the child reported stuck retries in an isolated child |
| The child reported the second cancel of a task, or the cancel of the work that a task left, then reports neither the task stuck nor its end by `timeout_ms + cancel_grace_ms + 20.3 s` | The child froze after its report. The worker kills it, with the same outcomes as in the row above |
| The child crashes | Every task of the child takes the crash path, after the worker saw the exit. A task that returned before its deadline, and whose left work the child reported stuck, ends with what it returned. A new child starts |
| The child reaches a recycle limit | It takes no new task, its tasks finish, then it stops and a new child starts |

At a stop the worker closes each shared child: it takes no new task, and it exits by stop frame when its tasks have ended. At the drain deadline the worker kills a shared child that still runs tasks: each of them past its deadline fails with `TASK_TIMEOUT`, and every other one takes the crash path. A task that the worker already named as the cause of a stuck stop (a task that a shared async child reported stuck, or the task whose deadline closed a shared thread child) retries in an isolated child at this kill too.

## Shared Thread Children

A shared thread child runs `SHARED_THREAD` tasks of the claimed rows. Its threads:

- The control thread reads the frames of the worker and hands each one to the main thread.
- The main thread starts the deadline of each run and hands the run to a free seat.
- `seats` seat threads, started at boot. Each one runs one task at a time, and takes the next run when its task has ended.
- The deadline thread reports each deadline at its time.
- The writer thread writes the frames of the child.

The child boots as an isolated child does: the import of the app, the `on_child_start` hooks, and one sync connection pool. Then it starts its threads and sends its ready frame. A refused thread fails the boot (`ThreadStartRefused`), and that cause can clear. Each task runs on its seat thread: the RUNNING update, the task body, and the finalizing marker. The seat threads share the sync pool of the child.

The worker places each `SHARED_THREAD` task on the open shared thread child with the fewest tasks in flight and a free seat. The runner heartbeats of every task of the child come from the worker process.

| Case | Result |
| ---- | ------ |
| A task reaches `timeout_ms` | The child reports the deadline, and the task runs on: a thread cannot be cancelled. The child closes: it takes no new task |
| No task in a closed child has time left | The worker kills the child with its session. After the exit, each task that was still in it fails with `TASK_TIMEOUT`, with the retry and the next workflow step; the task whose deadline closed the child retries in an isolated child. A new child starts |
| A task ends by itself after its deadline | The outcome is `TASK_TIMEOUT` |
| A task in the closed child still has time left | It runs to its end or to its own deadline |
| The child does not report a deadline by `timeout_ms + 10 s` | C code holds the GIL, and no thread of the child runs. The worker kills it: each task past its deadline fails with `TASK_TIMEOUT`, and every other task of the child takes the crash path. The task whose deadline closed the child, when one did, retries in an isolated child |
| The child crashes or is killed | Every task of the child takes the crash path, after the worker saw the exit. A new child starts |
| The child reaches a recycle limit | It takes no new task, its tasks finish, then it stops and a new child starts |

See [Shared Thread Tasks](/horsies/workers/shared-thread-tasks/).

## Child Process Initialization

Each child process:

1. Reads its settings from the worker over its socket. The database URL is not in `argv`, because `ps` shows `argv`.
2. Loads the app
3. Imports task modules
4. Populates local task registry
5. Suppresses sends during import (prevents side effects)

A child differs from a `multiprocessing` process:

- `multiprocessing.parent_process()` returns `None`.
- `multiprocessing.current_process().name` is `horsies-child-<slot>`.
- `__main__` is the child program, not your script. The worker refuses a `__main__:app` locator at startup.

## Preload Parent

On Linux, a worker starts one extra process: the preload parent. It imports code once, then forks each child. A child then starts in milliseconds and shares those memory pages with the other children.

`WorkerProfile.preload` selects what it imports:

| Mode | Imports | Use it when |
| ---- | ------- | ----------- |
| `library` (default) | Horsies and its dependencies | Always. Each child still imports your app |
| `app` | Horsies, its dependencies, and your app | Your app has no side effect at import |
| `none` | Nothing, and there is no preload parent | You must rule the preload parent out. Every child starts with `exec` |

Conditions: 8 children, Linux, tasks that run pydantic, SQLAlchemy, and pandas (pandas app only), Postgres in the loop. Memory is the summed PSS of the children and the preload parent.

| App | `preload` | Next child, p50 | Memory |
| --- | --------- | --------------- | ------ |
| Small | `none` | 618 ms | 461 MiB |
| Small | `library` | 27 ms | 169 MiB |
| Small | `app` | 20 ms | 151 MiB |
| With pandas | `none` | 1,174 ms | 715 MiB |
| With pandas | `library` | 486 ms | 472 MiB |
| With pandas | `app` | 26 ms | 236 MiB |

With `app`:

- Your app's module code runs once, in the preload parent, before any child exists. Put per-child setup in an [`on_child_start` hook](/horsies/workers/child-process-hooks/), which still runs in every child.
- The worker refuses to start if the import leaves a Python thread or a socket. A fork copies a lock in whatever state another thread left it, and all children would share one socket.

With 4 children, the whole worker at start, including its main process, is measured as summed PSS:

| App | `none` | `library` | `app` |
| --- | ------ | --------- | ----- |
| Small | 290 MiB | 159 MiB | 146 MiB |
| With pandas | 445 MiB | 342 MiB | 212 MiB |

Throughput is on the [performance](/horsies/internals/performance/#worker-start-paths) page.

The worker stays the real parent of each child, so exit codes, kills, and parent-death behavior do not change.

If the preload parent dies, running children continue, and new children start with `exec`. The worker replaces it after 5 seconds, up to 5 times. In `ps`, a forked child shows the command line of the preload parent.

Other platforms have no preload parent, and every child starts with `exec`. Linux also falls back to `exec` and logs a warning if the kernel has no `pidfd_open` (below 5.3) or blocks `prctl`.

### Choosing a Mode

Keep `library` unless memory is your limit. Most of the gain from `library` is Horsies and its dependencies, so an app with heavy imports gains little from it. With 4 children, an app that imports boto3, openai, google-genai, firebase-admin, and lxml uses 651 MiB on 0.4.6, 575 MiB with `library`, and 298 MiB with `app`.

Before you use `app` in production, run it on staging with real calls to every client library inside tasks. An import that passes the guard does not prove that a library works after a fork.

### Limits of Each Mode

Both preload modes:

| Limit | Effect |
| ----- | ------ |
| Library code loads before your app | Anything your app sets first arrives too late. See [Things to Avoid](#things-to-avoid) |
| A recycled child does not reload library code | After an in-place package upgrade, restart the worker |
| Copied pages grow as tasks run | Python reference counts write to shared pages, so memory rises after start |
| One more process | The preload parent uses about 20–30 MiB. The tables above include it |

`app` only:

| Limit | Effect |
| ----- | ------ |
| Your module code runs once | Anything built at import is shared by all children |
| A recycled child does not reload your code | New app code needs a worker restart. Recycling still returns memory |
| The guard does not see native threads | A BLAS pool or a gRPC client built at import passes the guard. It may hang or fail in a child |
| Native libraries may not be fork-safe | Build their clients in a hook, after the fork |

## Worker Configuration

The worker command of each client builds the worker manifest of the core from the app config, the registered tasks and the command line. The core checks the manifest, picks the profile, and runs the worker:

| Part | Source |
| ---- | ------ |
| Database | The URLs, `pgbouncer_transaction_mode` and the connection settings of the broker config |
| Profiles | Every profile of `AppConfig.worker_profiles` ([Worker Profiles](/horsies/workers/worker-profiles/)), and the `--profile` value. The core refuses a missing or unknown name |
| Metrics endpoint | `--metrics-listen`, or no endpoint |
| Claim | The queues of the app, `prefetch_buffer`, the claim lease, `max_claim_renew_age_ms` and `cluster_wide_cap` |
| Recovery, retention, resilience, payload | `AppConfig.recovery`, `retention`, `resilience` and `payload` |
| Tasks | The execution class and the declared error codes of each registered task |
| Event handlers | The event handlers of the app, and the switch of the spans of the attempts that the worker ended |
| Child launch | The program that each child runs, and the preload of the profile |

Workers require PostgreSQL `LISTEN` for dispatch. When using transaction-pooled
PgBouncer, set `PostgresConfig.session_database` to a separate direct or
session-capable URL. Workers fail startup instead of silently switching to
poll-only dispatch if `LISTEN` is unavailable.

Each child builds its own connection pool in its core, inside the child
process, so it inherits no database socket of the worker. Child DB connections
remain lazy by default: the `min_size` of each child pool is 0. Each connection of a child pool is in autocommit: the RUNNING update
of a plain task and the finalizing mark are one statement each, and one round
trip each with `pre_ping` off (the default). The RUNNING update of a
workflow task and the start of its node run in one transaction. An isolated
child uses one connection at a time: for the RUNNING
update, and for the finalizing mark. Its pool is `IsolatedChildren.pool`, 0 to
1 connection by default; see
[Connection Pools and the Default Executor](/horsies/workers/worker-profiles/#connection-pools-and-the-default-executor). The seats of a
shared child share the pool of the child for the same writes. See
[Connections](/horsies/workers/shared-thread-tasks/#connections). The worker process holds one more
connection, for the runner heartbeats.

## Graceful Shutdown

On SIGTERM/SIGINT the worker:

1. Stops new claims. A claim pass that runs at the signal ends after the statement it is in, and dispatches none of its rows
2. Returns tasks that wait for a child or a seat to `PENDING`, because they have not started
3. Waits up to the `drain_timeout` of the profile for running tasks (default 300 seconds). A shared child takes no new task in this time
4. Kills the children that still run a task. Each of these tasks takes the [child crash](/horsies/workers/heartbeats-recovery/#child-process-crash) path; for a shared child, every task in it. The pool waits 30 seconds for its slots after the kills, then aborts them and waits 30 seconds more
5. Waits for the end writes. Each end write stops by itself: a held end at the end of its end-write span, and an end that is not held after its one send, which must start and end within `runner_heartbeat_interval_ms` of the end of the task. The wait is the longer of the end-write span and `runner_heartbeat_interval_ms`, plus 10 seconds, so a database outage during the stop does not cut an end write short
6. Returns every task still claimed by the worker to `PENDING` and wakes their queues: the tasks of a cut claim pass, of a claim whose result was unknown and that committed by then, and of a release that failed. A claim whose cancel did not reach the database can commit after this step: its tasks wait for their claim lease (`claim_lease_ms`, 60 seconds by default), and then any worker claims them again
7. Releases its liveness lock and closes database connections

At the deadline, the worker records each killed task at once. A task whose child does not exit within 30 seconds of the kill is left to stale-task recovery, or, with stale RUNNING recovery off, written when the worker sees the exit before it stops.

### Stop Grace of the Supervisor

Give the supervisor a stop window of at least the worker stop bound:

```text
worker stop bound = claim statement
                  + drain_timeout + 60 s
                  + max(end-write span, runner_heartbeat_interval_ms) + 10 s
                  + 10 s
                  + release of claimed tasks
                  + 77.5 s + 30 s
```

| Term | Step of the stop |
| ---- | ---------------- |
| claim statement | The statement of the claim pass that runs at the signal: `runner_heartbeat_interval_ms` + 10 s for a claim budget up to 1,000 tasks (the seats plus `prefetch_buffer`, or `claimed_per_worker` when larger), one more per 1,000 tasks above |
| `drain_timeout` + 60 s | The running tasks. A slot that still runs after the kills at the drain timeout gets 30 s, then 30 s more after its abort |
| `max(end-write span, runner_heartbeat_interval_ms)` + 10 s | The end writes. The end-write span of a held end is the smaller of the regain bound and `finalizing_stale_threshold_ms`. With no outage tolerance no end is held, and the term is `runner_heartbeat_interval_ms` + 10 s. The one send of an end that is not held starts and ends within `runner_heartbeat_interval_ms` of the end of the task: a successful result that cannot be sent in that time is answered as not sent, and stale recovery ends its row. 10 s is the cancel of the last statement |
| 10 s | The close of the finalize batcher |
| release of claimed tasks | The return of the tasks still claimed to `PENDING`: `runner_heartbeat_interval_ms` + 10 s for a claim budget below 10,000 tasks, one more per 10,000 tasks above |
| 77.5 s | The stop of the handler child (72 s with its kill waits), the stop of the two watchdogs, and the release of the liveness lock (5 s) |
| 30 s | The children are reaped |

The time up to the release of the liveness lock, without the last 30 s, is the lock release bound. The worker records it in its liveness row. The worker logs both bounds at start, for example `the worker stop ends within 662.50s (...): give the process supervisor a stop grace of at least 663s`.

With the default recovery config (`runner_heartbeat_interval_ms` 30 s, `running_stale_threshold_ms` 300 s, `finalizing_stale_threshold_ms` 300 s) and a session URL with one host:

| `drain_timeout` | Outage tolerance | End-write span | Worker stop bound |
| --------------- | ---------------- | -------------- | ----------------- |
| 300 s (default) | None | No held end | 597.5 s |
| 300 s (default) | 60 s | 95 s | 662.5 s |
| 300 s (default) | 105 s, the largest that the worker takes | 140 s | 707.5 s |
| 120 s | 60 s | 95 s | 482.5 s |

While stale RUNNING recovery is on, the end-write span is at most half of `running_stale_threshold_ms` (150 s by default, reached with more hosts in the session URL), so 717.5 s covers every outage tolerance and host count with the default `drain_timeout` and recovery config.

If the supervisor kills the worker before its stop ends, its running tasks wait for the reaper, and its held ends wait for stale recovery, which ends each of these tasks `WORKER_CRASHED` (or retries it by policy). The default stop windows below are shorter than the worker stop bound:

| Supervisor | Default stop window | Signal goes to |
| ---------- | ------------------- | -------------- |
| Fly.io | 5 s (`kill_timeout`), SIGINT | Main process |
| Docker | 10 s (`docker stop --time`) | Main process |
| Kubernetes | 30 s (`terminationGracePeriodSeconds`) | Main process |
| Amazon ECS | 30 s (`stopTimeout`) | Main process |
| Heroku | 30 s | Every process |
| systemd | 90 s (`TimeoutStopSec`) | Every process, or the main process with `KillMode=mixed` |


Children ignore SIGTERM and SIGINT. The worker decides when a child stops, so a task continues when a supervisor signals every process. A subprocess that a task starts does not ignore these signals. To keep such a subprocess running on systemd, set `KillMode=mixed`.

If the worker process dies, each child stops at once. A child that continues has no way to write its result, and a retry could overlap it. The reaper recovers these rows. See [Recovery Time After a Worker Stops](/horsies/workers/heartbeats-recovery/#recovery-time-after-a-worker-stops).

## Supervisor

A supervisor starts the worker and starts it again after it exits. Horsies has no restart loop of its own. A worker that exits is gone until its supervisor starts it again.

Rules:

- Start the worker again after every exit that you did not ask for. A worker exits with 1, 77, 79 or 82 to fail closed or to give way, and its supervisor starts it again. See [Exit Codes](/horsies/cli/#exit-codes).
- Wait between restarts. A worker that cannot start exits at once, so a restart with no wait is a tight loop.
- Never stop the restarts after a number of fast failures. A worker that exits 82 at its start, because an upgrade is in progress, must be started again when the upgrade ends.
- Set the stop window of the supervisor to at least the worker stop bound. See [Stop Grace of the Supervisor](#stop-grace-of-the-supervisor).
- Do not exclude exit code 82 from the restart. Exit 82 means that an advance of the release line superseded the worker. See [Exit Code 82](/horsies/cli/#exit-code-82).

### systemd

```ini
[Unit]
Description=Horsies Worker
After=postgresql.service
StartLimitIntervalSec=0

[Service]
Type=simple
User=app
WorkingDirectory=/app
ExecStart=/usr/bin/horsies worker myapp.instance:app --profile default
Restart=always
RestartSec=5s
KillMode=mixed
TimeoutStopSec=720
OOMPolicy=continue

[Install]
WantedBy=multi-user.target
```

| Setting | Effect |
| ------- | ------ |
| `Restart=always` | systemd starts the worker after every exit, whatever the exit code |
| `RestartSec=5s` | The wait before each restart |
| `StartLimitIntervalSec=0` in `[Unit]` | Turns off the start limit. The default limit is 5 starts in 10 seconds. Past it, systemd puts the unit in the `failed` state and does not start it again. A worker that exits 82 at its start while an upgrade runs reaches the limit |
| `TimeoutStopSec` | At least the worker stop bound. The default, 90 seconds, is shorter, and systemd then kills a worker that still drains |
| `KillMode=mixed` | The signal goes to the worker only. See above |
| `OOMPolicy=continue` | An out-of-memory kill of a child leaves the worker running, and the worker replaces the child. The default policy, `DefaultOOMPolicy=` of the system manager, is normally `stop`: one kill then stops every process of the unit. See [Out-of-Memory Kills](#out-of-memory-kills) |

`StartLimitIntervalSec` belongs in `[Unit]`. In `[Service]` systemd ignores it.

To make the wait grow, set `RestartSteps=` and `RestartMaxDelaySec=` in `[Service]` (systemd 254 and later). For example, `RestartSec=5s`, `RestartSteps=5` and `RestartMaxDelaySec=60s` raise the wait from 5 seconds to 60 seconds in 5 steps.

### Docker

```bash
docker run --restart unless-stopped --stop-timeout 720 myorg/myapp \
    horsies worker myapp.instance:app --profile default
```

- `--restart unless-stopped` starts the container again after every exit, also after a reboot of the host. It does not start a container that you stopped. Docker waits longer between restarts after each fast failure.
- `--stop-timeout` is the stop window. The default is 10 seconds. Set it to at least the worker stop bound. In Compose, set `stop_grace_period` and `restart: unless-stopped`.
- Use the exec form of `CMD`, so that the worker gets `SIGTERM`. See [Docker](/horsies/cli/#docker).

### Kubernetes

- Run the workers in a Deployment (or StatefulSet). The pod restart policy of these is `Always`, so the kubelet starts a container again after every exit. It waits longer after each fast failure, up to 5 minutes (`CrashLoopBackOff`). A worker that exits 82 during an upgrade waits in this back-off and starts when the upgrade ends.
- Set `terminationGracePeriodSeconds` to at least the worker stop bound. See [Observability Deployment](/horsies/observability/deployment/#workers).
- On cgroup v2 nodes, set `singleProcessOOMKill: true` in the kubelet configuration. Without it, an out-of-memory kill of one child ends every process of the container, the worker too. See [Out-of-Memory Kills](#out-of-memory-kills).
- Do not run a worker as a Job with `restartPolicy: Never`. A Job stops after `backoffLimit` failed pods. Use a Job only for `horsies upgrade`: see [Upgrading the Release Line](/horsies/operations/upgrading-the-release-line/#run-the-upgrade-as-a-kubernetes-job).

### The Stop Bound at Start

The worker logs its stop bound when it starts, for example `the worker stop ends within 662.50s (...): give the process supervisor a stop grace of at least 663s`. Read the number from the log of the deployed profile, and set the stop window of the supervisor from it. The bound changes with `drain_timeout`, the recovery config, the outage tolerance and the hosts in the session URL.

## Resilience

Workers recover from transient infrastructure failures without operator intervention. Configure via `WorkerResilienceConfig` in `AppConfig`.

### What It Handles

- **Database outages**: Worker retries on connection loss during startup and claiming. It sends the write of a task end again for its end-write span, `min(regain bound, finalizing_stale_threshold_ms)` from the end of the body (one send under `OutageTolerance.none()`, or for a result larger than the free part of `held_results_budget`). If the database stays unreachable for longer when a task ends, the result is lost and the task ends `WORKER_CRASHED` (or is retried by policy) after stale recovery. If heartbeats cannot be written for half of `running_stale_threshold_ms`, or the liveness lock is not held for its regain bound, the worker kills its children and exits (code 1, 77 or 79), and a supervisor must restart it: see [When the Worker Cannot Write Heartbeats](/horsies/workers/heartbeats-recovery/#when-the-worker-cannot-write-heartbeats).
- **A long schema install at startup**: The start puts no time limit on the schema install. A migration or an index build takes as long as it needs, and the worker waits for it. Each step of the install has its own limit: the wait for the install lock (300 seconds), the lock wait of each migration (`pool_timeout_seconds`), and the deadline of each statement other than the migration text. A check that runs no DDL (the client family read, and the release line read of a handle that installs no schema) stops after 30 seconds, and the worker tries the start again with the backoff. An install whose connection lost the install lock is tried again with the backoff: each migration commits with its record, so the next install runs only what did not commit. A concurrent index build first waits for every older transaction of other sessions, with no limit, so a long transaction elsewhere delays the install. A stop request during the start ends the start at once. When the stop cuts a running migration statement, the worker sends a cancel request (within 5 seconds): the server ends the statement, rolls back the migration and releases the install lock. The next install replaces an index build that the stop cut.
- **Coverage gate held at startup**: On a new database, another process can hold the partition coverage gate while it creates the history partitions, for example a producer whose first send installs the schema. When no heartbeat partition covers the present instant, the worker does not fail. It logs one info line for each wait, for example `Worker start waits for the partition coverage gate: another process creates the history partitions (coverage_gate_busy). Trying again in 512 ms`, and tries the start again with the backoff of the [configuration](#configuration). If the gate is still held when `database_retry_max_attempts` is spent, the start fails with the boot cause `DATABASE_UNAVAILABLE`, and the message names the gate, the time waited and the attempts.
- **Heartbeat partition busy or failed at startup**: When another session holds the lock of a heartbeat partition that the start must create, and no heartbeat partition covers the present instant, the worker does not fail. It logs one info line for each wait, for example `Worker start waits for the heartbeat leaf horsies_heartbeats_2026_12_01_09: another session holds its lock (heartbeat_leaf_busy). Trying again in 512 ms`, and tries the start again with the backoff. If the lock is still held when `database_retry_max_attempts` is spent, the start fails with the boot cause `DATABASE_UNAVAILABLE`, and the message names the partition, the time waited and the attempts. A database error while the start creates a heartbeat partition follows its own rule: an error that can clear, such as a lost connection, is tried again with the backoff. Only a conflict between the partition catalog and the tables refuses the start with `CONFIG_REFUSED`.
- **Silent NOTIFY channels**: If the PostgreSQL NOTIFY mechanism stops delivering (broken listener connection, dropped trigger), the worker falls back to periodic polling so tasks are still picked up. A lost cancel notice (`horsies_task_cancel`) is found by one read of the cancels of the held runs, after a reconnect of the listener and when a runner heartbeat of a held run does not land.
- **Child loss**: If a child dies, the worker starts a new child in that slot. Other children continue. A task still in CLAIMED status is requeued back to PENDING. A task already in RUNNING status is recovered through the same retry policy used by the reaper: if `WORKER_CRASHED` is listed in `retry_for` and retries remain, the task is scheduled for retry; otherwise it is marked FAILED with a `WORKER_CRASHED` result.
- **Child start failure**: The cause of the failure decides what the worker does. See [Child Start Failures](#child-start-failures).

### Child Start Failures

A child that cannot start reports the cause of the failure to the worker, before it exits. The worker sees the causes that the child cannot report: a spawn that the OS refuses, a child that dies with no report, and a child that is not ready in time.

| Cause | Class | What the worker does |
| ----- | ----- | -------------------- |
| The app or a task module does not import (`AppLoadFailed`) | Repeats | Counts an attempt |
| The child connection pool cannot be set up, for example a URL that does not parse (`ChildPoolSetupFailed`) | Repeats; can clear after the first start while another child of the same execution class serves | Counts an attempt; takes the slot down after the first start while another child of the same execution class serves |
| The child dies with no report: a crash in native code, `os._exit()` in app code (`LostBeforeReady`) | Repeats | Counts an attempt |
| No ready report within 120 seconds (`NotReadyInTime`) | Repeats; can clear after the first start while another child of the same execution class serves | Counts an attempt; takes the slot down after the first start while another child of the same execution class serves |
| The child cannot create its event loop for `async def` tasks for a cause other than the errno values below, for example an event loop policy that raises (`TaskLoopCreateFailed`) | Repeats | Counts an attempt |
| The OS refuses to start the child process with another errno, for example `ENOENT` or `EACCES` for the interpreter, or a forked child does not reach the worker in 5 seconds (`SpawnFailed`) | Repeats | Counts an attempt |
| An `on_child_start` [hook](/horsies/workers/child-process-hooks/) fails | Repeats | Stops the worker at once |
| A start step of the child or of the worker (the socket pair, the spawn, the event loop) fails with `OSError` `EMFILE`, `ENFILE`, `ENOMEM` or `EAGAIN` (`ResourceShortage`) | Can clear | Takes the slot down |
| The OS refuses a thread that the child starts at boot: the control thread, the watchdog of a start hook, a thread of the connection pool (`ThreadStartRefused`) | Can clear | Takes the slot down |

A pool setup that fails and a ready report that does not come in time can clear after the first start, while another child of the same execution class serves. That child started the same code with the same settings (the connection pool of its class), so the cause is the moment, not the code: for example a connection limit of the database or a CPU spike. The worker then takes only that slot down, and its other slots go on. These causes repeat and count an attempt in the other cases: at the first start, so that a deploy that breaks a class does not report a start, and when only children of another class serve, because their settings differ. A worker whose class cannot start a child so fails where its supervisor sees it.

A child that dies with no report names no cause, so the worker counts it as a cause that repeats. The worker cannot tell a crash that clears from a crash in the code. Counting it stops a worker whose code crashes at every start, instead of keeping a slot down with no end.

- After three counted attempts in a row, the worker exits non-zero, so that its supervisor restarts it. This also applies when other children serve tasks.
- A slot that is down takes no task, and the claim budget leaves it out: a worker with 4 processes and 1 slot down claims as a worker with 3 processes. The worker starts a new child for that slot after 1 second, then 2, 4, up to 60 seconds between attempts. Each failed attempt logs one line with the slot, the cause, and the next wait. The slot returns to service when a child starts.
- A cause that can clear counts an attempt only when every other slot is down too. A worker that serves no task must fail where its supervisor can see it. A failed attempt that does not count, because another slot is in service, starts the count again. A worker with 1 process has no other slot, so each of its failed attempts counts.
- At the first start, the worker starts when each slot has a ready child or is down, and at least one child is ready. Its [worker state](/horsies/monitoring/worker-health/#which-slots-are-down) names the slots that are down. When no child starts, the worker exits non-zero.
- An outside SIGKILL of a booting replacement child, such as an out-of-memory kill, does not count an attempt while another child is serving: the worker waits up to 5 seconds and starts another. A kill during the first start counts, and so does a kill when no other child is serving.

### Configuration

The `resilience` field of the app config holds these settings. The Python example is in [Resilience Configuration](/horsies/configuration/app-config/#resilience-configuration).

| Field | Default | Description |
| ----- | ------- | ----------- |
| `database_retry_initial_ms` | `500` | Initial backoff delay (100–60,000ms) |
| `database_retry_max_ms` | `30000` | Maximum backoff delay (500–300,000ms) |
| `database_retry_max_attempts` | `0` | Max retry attempts; `0` = infinite (0–10,000) |
| `notify_poll_interval_ms` | `5000` | Poll interval when NOTIFY is silent (1,000–300,000ms) |

Backoff uses exponential growth (`initial_ms * 2^attempt`) with ±25% jitter, capped at `database_retry_max_ms`. Backoff resets after each successful loop iteration.

## Module Discovery

Workers need to know where tasks are defined: the app lists its task modules, and the list is passed to child processes for import. See [Register Tasks for Workers](/horsies/tasks/defining-tasks/#register-tasks-for-workers) (Python) and [Registration and State](/horsies/rust/configuration/app-config/#registration-and-state) (Rust).

## Error Handling

| Error Type | Handling |
| ---------- | -------- |
| Task exception | Stored as the error of the task |
| Serialization error | WORKER_SERIALIZATION_ERROR |
| Task not found | WORKER_RESOLUTION_ERROR |
| Child crash | Detected at once, `WORKER_CRASHED` for that task only |

## Multiple Workers

Run several worker processes of one app, on one machine or on several, for horizontal scaling. Each one starts with the same command as a single worker: see [Startup](#1-startup).

- Each worker claims independently
- `SKIP LOCKED` prevents duplicate claims
- Advisory locks serialize certain operations
- `cluster_wide_cap` limits total concurrency

## Things to Avoid

**Don't build a client at import with `preload=ChildPreload.APP`.** The client exists before the fork, and a client with native threads, such as gRPC, can hang in a child.

Build such a client in an `on_child_start` hook. The Python example is in [Things to Avoid](/horsies/workers/child-process-hooks/#things-to-avoid) of Child-Process Hooks.

**Don't set a library's import-time setting in a `.env` file that your app loads.** The `library` and `app` preload modes import the libraries before your app runs, so the app reads the file too late. Set such a value in the environment of the worker process. The Python example is in [Things to Avoid](/horsies/workers/worker-profiles/#things-to-avoid) of Worker Profiles.

**Don't expect a recycle to load new code with `preload=ChildPreload.APP`.** A recycled child is a new fork of the same preload parent. Restart the worker.

**Don't count children by process name.** A forked child shows the command line of the preload parent, and there is one more process than the profile has children. Read `processes` in [worker health](/horsies/monitoring/worker-health/).

**Don't add `children_memory_mb` to get the real footprint.** It sums RSS, so with preload it counts each shared page once per child. Read the container or cgroup total.

