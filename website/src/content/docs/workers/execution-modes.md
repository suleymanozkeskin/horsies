---
title: Choosing an Execution Mode
section: shared
summary: Which execution mode fits a task - isolated, shared async or shared thread - what each mode requires, what a timeout and a crash do, the rules for task authors, and a worker profile for each, with measured conditions and results.
related: [worker-profiles, shared-async-tasks, shared-thread-tasks, worker-architecture, concurrency, ../tasks/defining-tasks]
tags: [workers, execution, isolated, shared-async, shared-thread, profiles, timeouts, free-threading]
---

# Choosing an Execution Mode

A task declares its execution mode with `execution=` on `@app.task()`. The mode sets how a worker runs the task: alone in a child process, as a coroutine next to other tasks in one process, or on a thread next to other tasks in one process. The worker profile sets how many children of each mode a worker starts. This page helps you choose a mode. The linked pages hold the details.

## The Three Modes

<!-- members: Execution -->
| `execution` | A child runs | Function | `timeout_ms` | Details |
| ----------- | ------------ | -------- | ------------ | ------- |
| `Execution.ISOLATED` | one task at a time, in a process of its own. This is the default | `def` or `async def` | optional | [Worker Architecture](/horsies/workers/worker-architecture/) |
| `Execution.SHARED_ASYNC` | up to `seats` tasks at once, as coroutines on one event loop | `async def` | required | [Shared Async Tasks](/horsies/workers/shared-async-tasks/) |
| `Execution.SHARED_THREAD` | up to `seats` tasks at once, each on a thread of its own | `def` | required | [Shared Thread Tasks](/horsies/workers/shared-thread-tasks/) |

The decorator refuses a declaration that breaks these rules, one code per rule (`HRS-107` to `HRS-111`). See [Choose the Execution Class](/horsies/tasks/defining-tasks/#choose-the-execution-class).

A worker gives a task more isolation than its row asks for, never less. A worker with no shared async children runs `SHARED_ASYNC` tasks in its isolated children, with the usual kill at `timeout_ms`. The same applies to `SHARED_THREAD` tasks on a worker with no shared thread children. So you can mark a task shared before any worker has shared children. See [Budgets per Execution Class](/horsies/workers/concurrency/#budgets-per-execution-class).

## Choose by the Work

| The work of the task | Mode |
| -------------------- | ---- |
| Waits on the network, a database or an API, with an async client | `SHARED_ASYNC` |
| Waits on the network, a database or an API, with a sync client only | `SHARED_THREAD` |
| CPU work in C code that releases the GIL, such as `zlib`, `hashlib` or many NumPy array operations | `SHARED_THREAD` |
| CPU work in pure Python, on a free-threaded build (CPython 3.13t or 3.14t) | `SHARED_THREAD` |
| CPU work in pure Python, on a standard build | `ISOLATED` |
| Needs a process of its own (see [When to Keep a Task Isolated](#when-to-keep-a-task-isolated)) | `ISOLATED` |

### Waits on the Network: Shared Async

A shared async seat is one coroutine on the event loop of the child. A seat that waits costs no process and no thread. It holds at least one socket while it waits, and the process has a limit of open files (`ulimit -n`, often 1024). `seats` is at most 1000 per child.

The list below shows what a cancel did to common clients. Conditions: one shared async child, CPython 3.13, a local network, 30 runs per case. A paused database container stood in for a server that stops answering.

- A healthy server: httpx, aiohttp, psycopg, asyncpg and SQLAlchemy ended within 16 ms of the first cancel.
- httpx and aiohttp, against a server that does not answer or stops mid-body: ended within 6 ms of the first cancel. One run took 64 ms, during a stall of the host.
- psycopg 3.3.6 or later, against a server that stops answering: ended 10.0 s after the first cancel, and within 5 ms of the second cancel.
- asyncpg, against a server that stops answering: did not end after the first cancel. The second cancel ended a connection within 1 ms. A pool needed one more cancel round, about 0.1 s.
- `asyncio.to_thread()` and a DNS lookup: no cancel stopped the thread. It ran until the client timeout or the resolver gave up (9.7 s with glibc defaults).

When the task is still alive at `timeout_ms + cancel_grace_ms`, the child sends the second cancel, then two more rounds. The full table is in [The Timeout](/horsies/workers/shared-async-tasks/#the-timeout).

A cancel of one task did not slow the other tasks of the loop. Conditions: one event loop with 25 tasks; 24 tasks sent HTTP requests to a server with a 100 ms delay through one shared `httpx.AsyncClient`; one task ran one of 13 cancel cases, among them servers that stop answering; 10 runs per case, about 26,500 requests per case. Result: the request latency of the 24 tasks stayed within 0.6 ms (p50) and 1.6 ms (p99) of runs with no cancelled task.

### Waits in a Sync Client: Shared Thread

A wait in a sync client releases the GIL, so the seat threads of a child wait at the same time. This case was not measured. A thread cannot be cancelled, so give each call a client timeout below `timeout_ms`. A call that hangs keeps its seat, and its child closes at the deadline of the task.

### CPU Work in C That Releases the GIL: Shared Thread

C code that releases the GIL runs on several threads of one process at the same time. Conditions: Linux with 4 CPUs; CPython 3.13 and 3.14, standard and free-threaded builds; `zlib.compress` of 1 MB and `hashlib.sha256` of 10 MB. Results:

- 4 threads did 2.6 to 3.8 times the work of 1 thread, on every build.
- 4 threads did 0.89 to 1.13 times the work of 4 processes.

The measurement covered `zlib` and `hashlib` only. Other C code scales in the same way only when it releases the GIL for the whole call.

A shared thread seat is an OS thread with a stack of its own: 8 MiB of address space by default on Linux with glibc, 512 KiB on macOS. `seats` is at most 256 per child.

### CPU Work in Pure Python

On a standard build, the GIL lets one thread run Python code at a time. Conditions as above, with a pure-Python loop and `json.loads` of 1 MB. Results:

| Build | 4 threads against 1 thread | 4 threads against 4 processes |
| ----- | -------------------------- | ----------------------------- |
| Standard CPython 3.13 and 3.14 | 0.56 to 1.02 times: no gain | 0.22 to 0.40 |
| Free-threaded CPython 3.13t and 3.14t | 1.9 to 3.6 times | 0.73 to 1.06 |

- On a standard build, keep pure-Python CPU work `ISOLATED`. Each isolated child is a process, so the children use the CPUs at the same time.
- On a free-threaded build, `SHARED_THREAD` scales like processes. The measurement used the standard library only.
- On a free-threaded build, each C extension that the child imports must support free-threading, those of horsies and its dependencies included. An extension without that support turns the GIL back on. In a worker child, `sys._is_gil_enabled()` returns `False` when the GIL is off.

### More Threads Than CPUs

For CPU work, more thread seats than CPUs added nothing. Conditions: 4 CPUs, all four builds, all four workloads above. Result: 8 and 16 threads stayed within the run-to-run spread of 4 threads. Processes showed the same limit.

For CPU work, give all the thread children of a machine together at most one seat per CPU. For tasks that wait in a sync client, the seats needed are about the rate of tasks times their mean duration. See [Sizing](/horsies/workers/shared-thread-tasks/#sizing).

### When to Keep a Task Isolated

Keep a task `ISOLATED` when one of these is true:

- It must be killed at its deadline (`timeout_ms`). The worker writes the outcome after the child has exited. An isolated task is killed at its deadline, with the subprocesses in its session. A shared task is not: see [Timeouts and Crashes](#timeouts-and-crashes).
- It must stop within a known time after an operator cancel, also when its code does not read the cancel. Only an isolated task can have that kill: `cancel_grace_ms` on an `ISOLATED` task.
- It runs native code that can crash the process. A crash of a shared child ends every task in it.
- Its memory grows while it runs. The tasks of a shared child share one process and one memory limit.
- It starts subprocesses or threads that must end with it.
- It keeps module state that is not safe to share with other tasks.
- It runs pure-Python CPU work on a standard build.

## Timeouts and Crashes

| Event | `ISOLATED` | `SHARED_ASYNC` | `SHARED_THREAD` |
| ----- | ---------- | -------------- | --------------- |
| The task reaches `timeout_ms` | The worker kills the child and the subprocesses in its session | The child cancels the task: `asyncio.CancelledError` at its next `await` | The child reports the deadline and takes no new task. The task runs on, because a thread cannot be cancelled |
| After that | `TASK_TIMEOUT`, after the child has exited | `TASK_TIMEOUT`, after the coroutine and the work that it started have ended. Still alive `cancel_grace_ms` later: a second cancel, and the child takes no new task. Still alive 0.3 s after the second cancel: the task is stuck | `TASK_TIMEOUT`, after the worker kills the child. The kill comes when no task in the child has time left |
| The task returns while asyncio tasks that it started are alive | `async def` only. The child waits up to 1 s for them, then cancels them in three rounds 0.1 s apart. The worker writes what the task returned after they ended, and replaces the child. Still alive after the rounds: the worker kills the child, and writes what the task returned after the exit | The child waits up to `cancel_grace_ms` for them, then cancels them in three rounds 0.1 s apart and takes no new task. The worker writes what the task returned after they ended. Still alive after the rounds: the task is stuck, and keeps what it returned | Does not apply: a `def` task has no event loop |
| The task blocks the process | Nothing else is affected | A loop that has not turned for 5 s: the worker kills the child at once. The task fails with `TASK_BLOCKED_LOOP`, each other task before its deadline with `NEIGHBOUR_BLOCKED_LOOP`. The encode of a returned result does not count | C code that holds the GIL stops every thread. When the child has not reported the deadline by `timeout_ms + 10 s`, the worker kills it |
| The child crashes | That task fails with `WORKER_CRASHED` | Every task in the child fails with `WORKER_CRASHED` | Every task in the child fails with `WORKER_CRASHED` |
| An operator cancels the running task | The task code gets the cancel: an async body at its next `await` (Python `asyncio.CancelledError`, Rust `cancelled()`, TypeScript `runtime.signal`), a sync body through the cancel state of `TaskRuntime`. The task is `CANCELLED` at once | As `ISOLATED` for an async body | The task code gets the cancel state of `TaskRuntime`. The task is `CANCELLED` at once |
| The cancelled code does not stop | It runs until it returns, or until its `timeout_ms` kill. With `cancel_grace_ms` on the task, the worker kills the child `cancel_grace_ms` after the cancel | After `cancel_grace_ms`: a second cancel and the cancel rounds, and the child takes no new task. Still alive: the task is stuck, and keeps its seat until no task in the child has time left | The thread runs until it returns |
| The claim of the running task is lost (`CLAIM_LOST`): stale recovery or another worker took the row | The task code gets the cancel with the cause `CLAIM_LOST`. With a declared grace, the worker kills the child `cancel_grace_ms` after the cancel. Without one, it kills the child at once. Effects that no fencing token guards can run next to the new attempt for up to `cancel_grace_ms` | The task gets the cancel at its next `await`. After `cancel_grace_ms`: a second cancel and the cancel rounds, and the child takes no new task. Still alive after the rounds: the task is stuck, as for an operator cancel | The task code reads the cause in the cancel state of `TaskRuntime`. The thread runs on, the child takes no new task, and the worker kills the child when no task in it has time left: at the latest at the `timeout_ms` of its tasks |

A task retries only when its `retry_for` names the code. In every mode, the worker writes the outcome only after the attempt has ended, so inside one live worker a retry never runs next to the attempt that it replaces. If the parent process of the worker stalls (for example it is paused by `SIGSTOP`), its child runs on, and the reaper can retry the task while the child runs. Use the [fencing token](/horsies/concepts/fencing-token/) for the writes of the task to other systems. A task whose claim is lost while its body runs gets the stop of the last row of the table. The writes of that body to horsies tables are refused. The worker writes nothing for the stopped attempt. The stop ends an `ISOLATED` body at once, or `cancel_grace_ms` after its cancel when the task declares a grace, so an unfenced effect of the old body can run that long next to the new attempt. See [A Lost Claim Stops Its Run](/horsies/workers/heartbeats-recovery/#a-lost-claim-stops-its-run). A shared task that the worker names as the cause of a kill or of a stuck stop retries in an isolated child.

## Rules for Task Authors

Each mode adds rules to [Defining Tasks](/horsies/tasks/defining-tasks/). The pages of the modes explain each rule.

Every mode:

- Read the cancel of an operator: let `asyncio.CancelledError` propagate in an async body, and read the cancel state of `TaskRuntime` between the steps of a sync body. See [Cancellation](/horsies/tasks/defining-tasks/#cancellation) (Python) and [Task Runtime](/horsies/rust/tasks/defining-tasks/#task-runtime) (Rust), and [Cancellation](/horsies/typescript/tasks/cancellation/) (TypeScript).

`ISOLATED`:

- Set `timeout_ms` as a hang backstop above the normal runtime.
- Set `cancel_grace_ms` when an operator cancel must stop the task also when its code does not read the cancel.
- In an `async def` task, await the asyncio tasks that it starts. Work left on the loop delays the outcome by up to 1.3 s and costs a child restart. See [Async Tasks](/horsies/tasks/defining-tasks/#async-tasks).

`SHARED_ASYNC` ([Rules for Task Authors](/horsies/workers/shared-async-tasks/#rules-for-task-authors)):

- Let `asyncio.CancelledError` propagate. Catch it only to clean up, then raise it again.
- Give each client call its own timeout, below `timeout_ms`.
- Open long-lived clients in an `@app.on_shared_async_child_start` hook.
- Do not block the event loop: no `time.sleep()`, no sync client, no long CPU work.
- Await what you start.
- Send with `send_async()`.

`SHARED_THREAD` ([Rules for Task Authors](/horsies/workers/shared-thread-tasks/#rules-for-task-authors)):

- Use a lock for module state that a task changes.
- Give each blocking call its own timeout, below `timeout_ms`.
- Do not start threads that outlive the task.

## Profile Examples

A worker profile sets the children of each mode. A profile can mix the modes. For example, an app with three profiles:

| Profile | Children | For |
| ------- | -------- | --- |
| `default` | 8 isolated | Every task in an isolated child |
| `io` | 2 isolated; 4 shared async with 25 seats each | Network waits on 4 × 25 = 100 seats; other tasks in the 2 isolated children |
| `compute` | 2 isolated; 2 shared thread with 4 seats each | C code that releases the GIL, on a machine with 8 CPUs: 2 × 4 = 8 seats |

The app has one task of each mode. A worker with the `io` profile runs the `SHARED_ASYNC` task on a shared async seat. It runs the `SHARED_THREAD` task and the `ISOLATED` task in its isolated children, because the profile has no shared thread children. A worker with the `compute` profile runs the `SHARED_THREAD` task on a seat thread, and the `SHARED_ASYNC` task in an isolated child.

The Python example is in [Mix the Modes](/horsies/workers/worker-profiles/#mix-the-modes). The Rust profile types are in [Worker Setup](/horsies/rust/workers/worker-setup/#define-a-profile). The TypeScript profile types are in [Worker Setup](/horsies/typescript/workers/worker-setup/#define-a-profile).

A TypeScript thread seat is a `worker_threads` isolate, not an OS thread of the core. The isolate does not load the addon: its sends, reads and workflow calls go to the main thread of its child. Shared thread children run on Node only. See [Thread Seats](/horsies/typescript/workers/thread-seats/).

A profile can also hold only shared children. Its worker claims no `ISOLATED` rows, so another worker must have isolated children for them. The fleet check reports a class that no live worker serves. See [Does a live worker serve every pending class?](/horsies/monitoring/worker-health/#does-a-live-worker-serve-every-pending-class)

Each child opens one connection pool, whatever its seats, so a shared child counts as one child in the connection budget. See [Connections](/horsies/workers/worker-profiles/#connections).

## Things to Avoid

**Don't mark CPU work `SHARED_ASYNC`.** It holds the event loop, and every other task of the child waits. A block of 5 seconds kills the child. The encode of a returned result does not count.

**Don't mark pure-Python CPU work `SHARED_THREAD` on a standard build.** All its seats together get about one CPU.

**Don't add thread seats above the CPU count for CPU work.** They add no throughput.

**Don't mark a task shared when it must stop exactly at its timeout.** A shared task stops at a cancel, or when its child is killed. Keep it `ISOLATED`.
