---
title: Shared Thread Tasks
section: shared
summary: SHARED_THREAD tasks run on threads, many at once, in shared thread children - when threads help (measured), what runs where, the timeout and the kill, the rules for task authors, recycling and sizing.
related: [execution-modes, worker-profiles, worker-architecture, shared-async-tasks, ../tasks/defining-tasks]
tags: [workers, threads, shared-thread, execution, timeouts, concurrency, free-threading]
---

# Shared Thread Tasks

A task with `execution=Execution.SHARED_THREAD` can run in a shared thread child. A shared thread child is one process that runs up to `seats` such tasks at once, each on a thread of its own. A seat that becomes free takes the next task at once.

## Why and When

Threads share one process, so a thread task costs less memory and less start time than an isolated task. Whether the threads run at the same time depends on the work and on the Python build. Conditions of the table: Linux with 4 CPUs; CPython 3.13 and 3.14, standard and free-threaded builds; tasks per second of 4 threads in a `ThreadPoolExecutor`, against 1 thread and against a pool of 4 processes:

| Work | Standard CPython: 4 threads against 1 | Free-threaded CPython: 4 threads against 1 | 4 threads against 4 processes |
|------|---------------------------------------|--------------------------------------------|-------------------------------|
| C code that releases the GIL (`zlib.compress` of 1 MB, `hashlib.sha256` of 10 MB) | 2.8 to 3.8 times | 2.6 to 3.8 times | 0.89 to 1.13 |
| Pure Python (a loop and a dict) | 0.84 to 1.02 times: no gain | 3.0 to 3.6 times | standard 0.30 to 0.37, free-threaded 0.93 to 1.06 |
| `json.loads` of 1 MB | 0.56 to 1.00 times: no gain | 1.9 to 2.7 times | standard 0.22 to 0.40, free-threaded 0.73 to 0.94 |

- C code that releases the GIL scales with threads on every build, as processes do.
- Pure-Python code needs a free-threaded build to scale with threads. On a standard build, more seats give the throughput of about one CPU.
- More threads than CPUs added nothing in this set, for any work.
- A third-party C extension without free-threading support can turn the GIL back on in a free-threaded build.
- Threads that wait in sync I/O (a sync database or HTTP client) were not measured. Such a wait releases the GIL, so the threads wait at the same time.

Use a shared thread task for `def` code that waits in a sync client, or that calls C code that releases the GIL, such as hashing, compression or image work. Use [Shared Async Tasks](/horsies/workers/shared-async-tasks/) for code that has an async client. Keep `Execution.ISOLATED` (the default) for CPU work in pure Python on a standard build, and for tasks that must not share a process with other tasks.

## What Runs Where

<!-- members: Execution subset -->
| Row class | Worker with shared thread children | Worker with none |
| --------- | ---------------------------------- | ---------------- |
| `SHARED_THREAD` | a shared thread child, on a seat thread | an isolated child, one task in the process |
| `ISOLATED` | an isolated child | an isolated child |

A worker may run a task more isolated than its row says, never less. A worker with no shared thread children claims `SHARED_THREAD` rows into its `ISOLATED` budget and runs them in isolated children, with the usual kill at `timeout_ms`. A worker with shared thread children claims them into its `SHARED_THREAD` budget, whose capacity is the seats of those children; its isolated children and its shared async children never run one. See [Budgets per Execution Class](/horsies/workers/concurrency/#budgets-per-execution-class).

A shared thread child runs only `def` tasks. When a deploy changed the function of a queued `SHARED_THREAD` row to `async def`, the worker writes `ISOLATED` on the row and returns it to the queue before any child takes it.

Enqueue stores a `timeout_ms` on every `SHARED_THREAD` row. A row without a usable one (absent, out of bounds, not an int, or options that do not parse) fails with `WORKER_SERIALIZATION_ERROR` on every worker, after its RUNNING update and before the task resolves. The task never runs, and the row does not return to the queue. Such a row comes only from a write outside enqueue.

## How To

Declare the task with the `SHARED_THREAD` class and a `timeout_ms`. A thread cannot be stopped from outside, so a thread task takes no `cancel_grace_ms`. Start a worker whose profile has shared thread children. A profile with 2 isolated children and 2 shared thread children of 4 seats runs `ISOLATED` tasks in the 2 isolated children and `SHARED_THREAD` tasks on 2 × 4 = 8 seats.

The API is on the client pages: [Choose the Execution Class](/horsies/tasks/defining-tasks/#choose-the-execution-class) and [Run Shared Tasks](/horsies/workers/worker-profiles/#run-shared-tasks) (Python), and [Attributes](/horsies/rust/tasks/defining-tasks/#attributes) and [Worker Setup](/horsies/rust/workers/worker-setup/) (Rust), and [Thread Seats](/horsies/typescript/workers/thread-seats/) (TypeScript).

In the TypeScript client, a thread seat is a `worker_threads` isolate of its own, on Node only. The isolate runs the app's entry file and does not load the addon: its sends, reads and workflow calls go to the main thread of the child. A body reads the cancel state with `runtime.cancelState()`, and an async body also gets `runtime.signal`.

## The Timeout

The shared thread child holds the deadline of each of its tasks. It starts the deadline when it takes the task. A thread cannot be stopped from outside, so a deadline cannot stop the task:

1. At `timeout_ms`, the child reports the deadline, and the task runs on. The child sets the cancel state of the `TaskRuntime` of the task to the cause `DEADLINE`, when no operator cancel came first, so code that reads it can stop. The child closes: it takes no new task, and a new child starts when it has ended.
2. When no task in the child has time left, that is, when every task still in it is past its own deadline, the worker kills the child with its session, so the subprocesses of its tasks go with it. After the exit, the worker writes `TASK_TIMEOUT`, the retry of the retry policy, and the next workflow step for each of those tasks. The task whose deadline closed the child is the culprit: its retry runs in an isolated child, where its own timeout kills only it. A task that is alone in its child is killed at its deadline.
3. A task in the child that still has time left runs on, to its end or to its own deadline.
4. A task that ends by itself after its deadline fails with `TASK_TIMEOUT`, also when it returns a value.

The outcome of a task is fixed when its body returns: what it returned before its deadline, or `TASK_TIMEOUT` after it. After a return before the deadline, the seat thread encodes the result in slices (at most 10,000 values or 1 MiB of text each), and gives the GIL to the other threads of the child between two slices. The deadline of the task does not apply to that encode, and the deadline of another task is reported within one slice. While the encode works, the child reports its work to the worker once per second at most, so the worker keeps a child whose end path moves. An operator cancel or a lost claim still stops the encode at its next slice: the child reports `cancel_fired` after the encode stopped, and the end is the cancel. A task that returned has no deadline left, so the finalizing marker that follows cannot turn its value into a timeout. That marker is written only for a task that returned before its deadline, and the seat waits for a pooled connection for it at most until that deadline. A task that timed out gets no marker: the child reports its end at once, and the runner heartbeats of the worker cover the row until the worker reads that end.

The attempt ends before its row moves, so a retry never runs next to the attempt that it replaces. A timeout is terminal by default; add `OutcomeCode.TASK_TIMEOUT` to `retry_for` for a retry.

The worker keeps one more timer per task, at `timeout_ms + 10 seconds`. A child reports each deadline at once, so a child that has not reported the deadline by then is frozen: C code holds the GIL, and no thread of the child runs. The worker kills that child. Each task in it that is past its deadline fails with `TASK_TIMEOUT`, and every other task takes the crash path (`WORKER_CRASHED`, or a retry when its policy names that code). The worker cannot tell which thread held the GIL, so it names no new culprit. A task whose deadline already closed the child keeps its retry in an isolated child at this kill, and at the drain deadline of a stop.

## An Operator Cancel

An operator can cancel a running task (`cancel_task` with the policy `INCLUDE_RUNNING`, or the web UI). The cancel moves the task to history as `CANCELLED` and records its attempt as `CANCELLED` in one statement. Then the worker sends the cancel to the shared thread child of the run:

1. The child sets the cancel state of the `TaskRuntime` of the task to the cause `OPERATOR`. A task whose code has not started yet does not start.
2. The thread runs on. Code that reads the cancel state (Python `runtime.cancel_state()`, Rust `rt.is_cancelled()` or `rt.cancel_state()`, TypeScript `runtime.cancelState()`) can stop at its next read.
3. What the task returns after the cancel is dropped: the task stays `CANCELLED`. The seat stays in use until the thread returns.
4. The deadline rules above still apply to the child: a task past its deadline closes the child, and the worker kills the child when no task in it has time left.

## Rules for Task Authors

**The function runs next to itself.** Up to `seats` calls of the same function, and of the other thread tasks of the app, run at once in one process, each on its own thread.

**Do not use module state without a lock.** Module variables, caches and clients are shared by every thread of the child. Use a lock for state that a task changes, or keep the state inside the call. A client is safe to share only when its library says so.

The Python example is in [Choose the Execution Class](/horsies/tasks/defining-tasks/#choose-the-execution-class).

**Set `timeout_ms`, and give each blocking call its own timeout.** The decorator refuses a `SHARED_THREAD` task without one (`HRS-109`). A task that passes its deadline closes its child, and the kill ends every task that is still in it once none has time left. Set the timeout of a sync client below `timeout_ms`, so that a call that hangs returns an error to the task instead of closing the child.

**Expect to share the process.** A crash of the child, an out-of-memory kill, or a kill by the worker ends every task in it. Such a task takes the crash path, or `TASK_TIMEOUT` after the kill of a closed child. A task that must not share a process stays `ISOLATED`.

**Do not start threads that outlive the task.** A thread that a task starts and does not join keeps running beside the next tasks of the child.

**Read the cancel state between the steps of long work.** The deadline and an operator cancel set it. A task that reads it stops in time and frees its seat; a task that does not read it runs to its end or to the kill of its child.

## Recycling

A shared thread child is replaced when it reaches a limit of `SharedRecycle`, as a shared async child is:

- `after_per_seat`: after `after_per_seat.tasks × seats` tasks. The default is 100 tasks per seat.
- `above`: when its RSS, read after each task, reaches the limit. Its tasks share the process, so this bounds them together.

At a limit the child closes: it takes no new task, its running tasks finish, and then it stops and a new child starts. A child that does not exit 10 seconds after its stop frame is killed.

## Sizing

- For C code that releases the GIL, and for pure Python on a free-threaded build, use up to one seat per CPU in all the thread children of the machine. More seats added no throughput in the measurement above.
- For tasks that wait in sync I/O, the seats needed are about the rate of tasks times their mean duration.
- `seats` is at most 256. Each seat is an OS thread with a stack of its own: 8 MiB of address space by default on Linux with glibc, 512 KiB on macOS.

A new task goes to the open shared thread child with the fewest tasks in flight, so the tasks spread over the children. A crash or a kill then ends about the tasks in flight divided by the children.

## Connections

Each shared thread child opens one sync connection pool, sized by `SharedThreadChildren.pool`. By default its `max_size` is derived from the seats (`PoolSizeFromSeats()`); see [Sizes Derived from the Seats](/horsies/workers/worker-profiles/#sizes-derived-from-the-seats). Its seat threads share that pool for two writes of each task: the RUNNING update at its start, and the finalizing marker at its end (only for a task that returned before its deadline). The worker process writes the runner heartbeats over its own connection. See [Connections](/horsies/workers/worker-profiles/#connections).

A seat thread waits up to 30 seconds for a free connection. A thread that gets none in that time does not run its task: the task stays claimed, and its claim lease returns it to the queue. A thread whose task reaches its deadline during that wait does not start the task either: the child reports the deadline, the task stays claimed, and the worker returns it to the queue with no `TASK_TIMEOUT`.

The pool size that the seats give is a default. The connections that a child uses come from its writes. To size the pool from the writes, set `pool=SharedPool(max_size=PoolSize(connections=N))`:

- Each write holds one connection for one statement in autocommit: one database round trip, and one more when the `pre_ping` of the pool is on. The RUNNING update of a workflow task holds it for a transaction of four round trips.
- Connections in use, on average = tasks per second of the child × 2 writes × the time of one write.
- Example: a child that ends 20 tasks per second, with 10 ms per write, uses 20 × 2 × 0.01 = 0.4 connections on average. A pool of 2 is enough.
- Example: the same child against a remote database, with 50 ms per write, uses 2 connections on average. A pool of 2 is then full, and seat threads wait for each other. Set `max_size=PoolSize(connections=4)` or more.
- Keep the pool above the average. As the average comes near the pool size, the waits grow.

Each child kind has its own pool setting: `IsolatedChildren.pool`, `SharedAsyncChildren.pool` and `SharedThreadChildren.pool`. Each added connection counts once per child of that kind in the connection budget of the worker.

Task code that sends through the app uses the app's broker, whose core pool holds `SharedThreadChildren.task_send_pool` connections (default 2). The seat threads share it. See [The Task-Send Pool](/horsies/workers/worker-profiles/#the-task-send-pool).

## Limits

- A deadline does not stop a thread. The kill of the child does, when no task in it has time left.
- A task with a long timeout keeps a closed child, and the tasks past their deadline in it, alive until that timeout.
- C code that holds the GIL stops every thread of the child, also the thread that reports deadlines. The report of a deadline is then late. When it has not come by `timeout_ms + 10 seconds`, the worker kills the child.

## Things to Avoid

**Don't mark pure-Python CPU work `SHARED_THREAD` on a standard build.** It gets the throughput of one CPU, whatever the seats. Keep it `ISOLATED`, or run a free-threaded build.

**Don't call a sync client without a timeout.** A call that never returns keeps the thread until the worker kills the child, with the other tasks in it.

**Don't mark `async def` code `SHARED_THREAD`.** The decorator refuses it (`HRS-108`). Use `SHARED_ASYNC`.
