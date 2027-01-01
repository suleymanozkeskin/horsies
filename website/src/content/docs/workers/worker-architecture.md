---
title: Worker Architecture
section: shared
summary: The processes of a worker, what runs in the worker process and what runs in child processes, the steps of one attempt, the database connections of each process, and how to read the state of a worker.
related: [execution-modes, concurrency, heartbeats-recovery, child-process-hooks, ../quick-start/running-a-worker]
tags: [workers, architecture, children, seats, claim, health]
---

# Worker Architecture

A worker is one operating system process, `perennial worker <app>`, and the child processes that it starts. The `Worker` value of the app describes the child processes. The worker process claims runs from the database and writes their ends. The child processes run user code.

## Client Forms

The worker has the same parts in each client. Only the way to write them differs.

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Run a worker | `perennial worker <module:app>` | `perennial worker ./setup.ts` | the binary of the app, which calls `perennial::cli::run(client)`: `<binary> worker` |
| Describe the worker | `Worker("name", ...)` | `worker: { name: "name", ... }` in the options of `Perennial.create` | `Worker::new("name")`, set with `Config::worker` |
| Shared async group | `shared_async=SharedAsyncProcesses(count=, seats_per_process=, max_drain_time=)` | `sharedAsync: { count, seatsPerProcess, maxDrainTime }` | `.shared_async(SharedAsyncProcesses::new(SharedProcessSpec { count, seats_per_process, max_drain_time }))` |
| Shared thread group | `shared_thread=SharedThreadProcesses(...)` | `sharedThread: { ... }` | `.shared_thread(SharedThreadProcesses::new(...))` |
| Isolated group | `isolated=IsolatedProcesses(count=)` | `isolated: { count }` | `.isolated(IsolatedProcesses::new(count))` |
| Read the state of the workers | `app.ops.health()` | `app.ops.health()` | `app.ops().health()` |
| Ask a worker to drain | `app.ops.drain_worker(worker_id, reason=)` | `app.ops.drainWorker(workerId, { reason })` | `app.ops().drain_worker(&worker_id, reason)` |

The name of a worker is a free text of 1 to 255 bytes with no control character, such as a line feed. The app refuses another length (`NAME_INVALID`) or a control character (`NAME_TEXT_INVALID`) when it is created.

A process runs one worker at a time. A second `serve` while the first one runs is a defect (`PerennialDefect`), because each child process runs the program of the worker again. After the first one ended, for example with a refusal, the program can call `serve` again.

The code examples on this page are Python.

## The Process Tree

```text
worker process
├── beat thread               one database connection of its own; writes the heartbeat
├── self-stop watchdog thread monotonic clock; stops the worker when the beat fails
├── async runtime             claim, begin, end writes, calls of attempts, background passes,
│                             LISTEN connection
├── preload process           Python on Linux only; forks the children below
├── shared async children     count x seats_per_process async seats
├── shared thread children    count x seats_per_process thread seats
└── isolated children         count x 1 seat
```

At least one child process group is required (`WORKER_HAS_NO_CHILD_PROCESSES`).

### The Preload Process on Linux

A Python worker on Linux starts one more process, the preload process. It imports the Perennial library once and forks each child process. The children share the memory of the library, and they start faster. It runs no task and opens no database connection.

- Each child imports your app itself, so the state of your modules is never shared between children. `Worker(child_preload=)` changes this: see the table below.
- The worker is the parent of each child. The end of the preload process touches no running child.
- When the preload process ends, new children start as new processes until it runs again. The worker starts it again after 5 s, at most five times.
- When it cannot start, the worker writes one WARNING record with the cause, and each child starts as a new process.
- Its process name is `perennial-fork` (`ps -o comm`). Each forked child shows the same command line in `ps`, with the name of the Python program.
- In each child, the threads that run the work of the Perennial core have the name `perennial-tasks` (`ps -L -o comm`).
- The memory that the kernel reports for a child includes the shared pages. To see what one more child costs, read `Private_Clean` and `Private_Dirty` in `/proc/<pid>/smaps_rollup`.

`Worker(child_preload=)` says what the children share:

| `ChildPreload` | The preload process imports | Use it when |
|----------------|-----------------------------|-------------|
| `LIBRARY` (default) | Perennial and its dependencies | Always, if you have no reason for another one |
| `APP` | Your app too | The imports of your app are large, and memory is the limit |
| `NO_PRELOAD` | There is no preload process: each child starts as a new process | Code must run before Perennial and its dependencies are imported, for example a patch of a module |

With `ChildPreload.APP`:

- The code of your modules runs once, in the preload process. All children get a copy of its result. A `child_process_start` hook still runs in each child.
- Make a client, a connection or a thread in the `child_process_start` hook and not at import. When the import fails, or leaves a thread or a socket open, `serve` refuses with `DeployError` `APP_PRELOAD_REFUSED`, and the detail names the cause.
- The check sees threads and sockets. It does not prove that each library works after a fork. Run your tasks on a test system first.
- Start the worker with `perennial worker <app>`. A worker that your own program starts is refused with the same code.

On other platforms `child_preload` has no effect. There, and for the Rust and TypeScript clients, each child starts as a new process: a Rust child is the program itself, and a TypeScript child loads its own copy of the library.

### Child Processes on macOS

On macOS a child process can go on for a while after its worker ended. macOS has no signal that ends a child with its parent, so a child ends when its socket to the worker closes. The worker makes this socket in two steps: the socket, and then the mark that no other program gets it. A program that another thread of the worker process starts between the two steps gets a copy of the socket, and the child ends only when that program ends too. On Linux both steps are one, and the kernel ends each child with its worker.

### The Files of a Running Worker

A child process loads the files of the program when it starts: the modules in Python and TypeScript, the binary in Rust. The worker starts children during its whole life, for example after a crash, a kill or a recycle limit. So when the files change under a running worker, each later child has the new code. A child that the preload process forked has the Perennial library of the start of the worker, and the new code of your app. With `ChildPreload.APP` it has the app code of the start of the worker too.

The worker gives each child a list of its definitions. The child compares it with the definitions that its own program serves:

| Definition | What is compared |
|---|---|
| Task | The name, the queue, the execution kind, the timeout, the cancel grace, the retry policy, the run limit, the retention, the names of its published values |
| Workflow | The name, the form, the signals, the names of its published values |
| Workflow version | The number, the queue, the priority, the execution kind, the deadline, the run limit, the retention, the steps, the wait targets, the end hooks, the signals, the steps of one segment |
| Schedule | The name and the target |

Nothing else is compared. The name of the worker, the database settings, the counts of processes and seats, the log settings, and the times and the input of a schedule can differ in each process. So a worker name can hold the process id.

- When they are the same, the child serves. A changed body with the same definition runs in each later child, because the comparison covers the definitions and not the code of the bodies.
- When they differ, the child takes no run. The worker logs `the program of the child serves another app than the worker`, with the definitions that differ, for example `the task "send_report" differs in its timeout`. After 3 such starts, the worker stops and `serve` gives the `DeployError` `CHILD_BOOT_ATTEMPTS_EXHAUSTED` with the same cause. A process supervisor that starts the worker again starts it with the new files.

A program gets the same refusal when it serves one app and then another one: each child runs the program from its start and reaches the first `serve`. Serve one app in one program. The definitions must be the same each time that the program starts. Do not make a value of a definition from the time, a random value or the process id: the refusal names the definition and the field.

Do not change the files under a running worker. A deployment starts new workers with the new files and drains the old ones. See [Deploying Code Changes](/perennial/operations/deploying-code-changes/).

## What Runs Where

| Work | Runs in |
|------|---------|
| The body of a task attempt | A child process, on a seat of the mode of the task |
| The builder of a graph, and every later wake-up of a graph run | A child process, on a seat of the mode of the graph |
| The body of a durable function, one wake-up at a time | A child process, on a seat of the mode of the function |
| Claim, begin and end of an attempt | The worker process |
| The calls of an attempt (`attempt.output.write`, `attempt.publish`, `attempt.read_published`, `attempt.app`) | The worker process, for the child, which waits for the commit |
| Heartbeat, stop-request poll, reaper, lease expiry, relay of caller transactions, worker snapshot | The worker process |
| User code | Never in the worker process |

User code never runs in the worker process. A crash, an out-of-memory kill or a hang of user code ends a child process and no more.

## The Steps of One Attempt

1. **Claim.** One transaction takes due runs from the queue into free seats of their mode. It takes the permits of capped queues and of the cluster cap first. A claim holds the run for `claim_lease`.
2. **Begin.** One transaction marks the claimed attempts as begun. The worker sends the attempt to a child only after the begin committed. A claimed attempt that never began returns to the queue and uses no attempt.
3. **Run.** The child runs the body. The calls of the attempt go through the worker process.
4. **End.** The worker writes the end of the attempt, in groups of up to 64 ends per transaction, and the retry, if the policy has one.

After a child exits, the worker reads the result frames that the child already wrote until the reader ends or the drain deadline passes (5 s), counted once from the observed exit. A result frame from a finished attempt is not read as a lost channel under load; a helper that keeps the socket open still reports the child's death at the latest at the drain deadline.

## Connections of a Worker

One worker opens at most these connections to the Perennial database:

| Part | Connections |
|------|-------------|
| Pool of the worker process | 1 for each 10 seats of the worker, at least 5 and at most 20 |
| Listener | 1 |
| Heartbeat | 1 |
| Child process, when `Definitions` holds no workflow | 0 |
| Isolated child process, when `Definitions` holds a workflow | 1 |
| Isolated child process that a worker with no isolated group starts for work that must run alone (at most one at a time), when `Definitions` holds a workflow | 1 |
| Shared child process, when `Definitions` holds a workflow | 1 for each 10 seats of the child, at least 2 and at most 40 (async seats) or 26 (thread seats). Count each shared child process twice: a child that drains runs beside its replacement. |

Example: the `Definitions` hold a workflow, and the worker has 2 shared async child processes with 50 seats each. The worker needs 10 + 1 + 1 + 2 × 2 × 5 = 32 connections.

- The table gives the most. A shared child process with async seats opens 1 connection for each 20 seats (at least 2) at once, and follows its need above that. It opens 1 more after each second in which its calls waited for a connection for more than half of the time. It closes 1 when all of them were in use for less than an eighth of the time, for 10 seconds in a row. So a worker near its database holds fewer connections than one on a slow network.
- Behind PgBouncer in transaction mode (`pooler_session_url`) such a child opens its connections at once, up to the most: there they are connections to the pooler, and not sessions of the server.
- An isolated child process opens one more connection while a database step runs in it for longer than a second, or sooner when a command comes for the run. It reads there whether the run is told to stop. The connection closes when the step ends.
- `Database(pool_size=)` is the most connections of the pool for the calls of your own code (15 by default). It does not change the pools of the worker.
- `perennial check --live` compares the number of one worker of the checked build with the limit of the server (`CONNECTIONS_ABOVE_SERVER_LIMIT`). It adds the `database_step_connections` of a group to each shared child process of the group. It does not add the other workers. Multiply the number by your count of workers, and add the pools of the producers.
- With `pooler_session_url`, the worker opens a second pool of the same size as its own pool on that URL. The live check does not compare the connections of such a worker, because a pooled connection is not a connection of the server.

## Where the Time Limits Live

| Setting of `Worker` | Default | Meaning |
|---------------------|---------|---------|
| `claim_lease` | 60 s | A claim that the worker does not renew expires after this time. |
| `beat_interval` | 30 s | The interval of the heartbeat. |
| `self_stop_after` | 120 s | A worker that has not confirmed a beat for this time stops itself. It is greater than `beat_interval`. |
| `liveness_margin` | 30 s | The reaper waits this extra time before it declares a worker dead. |
| `shutdown_wait_limit` | 300 s | The longest wait of a stopping worker for its running work. |

| Python | TypeScript (key of `worker`) | Rust (method of `Worker`) |
|--------|------------------------------|---------------------------|
| `claim_lease` | `claimLease` | `claim_lease` |
| `beat_interval` | `beatInterval` | `beat_interval` |
| `self_stop_after` | `selfStopAfter` | `self_stop_after` |
| `liveness_margin` | `livenessMargin` | `liveness_margin` |
| `shutdown_wait_limit` | `shutdownWaitLimit` | `shutdown_wait_limit` |

See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/) for what these times do.

## Other Settings of the Worker

| Setting | Default | Bound | Meaning |
|---------|---------|-------|---------|
| `Worker(parent_cpu=)` | `ParentCpu.SHARED` | | `ParentCpu.OWN_CORE` gives the parent process a CPU core of its own on Linux. |
| `Worker(child_preload=)` | `ChildPreload.LIBRARY` | | Python only. What the child processes share on Linux before they load the app: see [The Preload Process on Linux](#the-preload-process-on-linux). |
| `WorkflowPolicy(wake_up_crash_limit=)` | required | 1 to 1,000 | The count of failed wake-ups that quarantines a run: see [What Counts Toward the Crash Limit](#what-counts-toward-the-crash-limit). |
| `WorkflowPolicy(wake_up_time_limit=)` | 60 s | 1 s to 1 h | The longest wall time of one wake-up. |
| `WorkflowPolicy(wake_up_time_slice=)` | 10 s | 1 s to 10 min | The cadence at which a wake-up flushes its steps. |
| `WorkflowPolicy(linger=)` | 2 s | 0 to 60 s | How long a wake-up of a durable function keeps its seat while all that it waits for can answer now: a task step or a child run that runs or is ready to run, or a signal. A wait for a time or for a change of another run gives the seat back at once, and so does a wake-up whose seat another due run or task needs. It ends sooner when the run is due: at the bound of its wait, at its deadline or at the end of its end window. `wake_up_time_slice` plus `linger` stays below `wake_up_time_limit`. |
| `Cluster(stored_value_limit=)` | 8 MiB | 1 KiB to 255 MiB, or `StoredValueLimit.LARGEST_STORABLE` | The size limit of one stored value: see [The Size Limit of a Stored Value](/perennial/internals/serialization/#the-size-limit-of-a-stored-value). |
| `Cluster(batches_at_once=)` | 4 | 0 to 10,000 | The batches that the cluster writes at once. The live lock table size is checked against it. |
| `Cluster(lock_entries_for_other_apps=)` | 1,000 | | The lock table entries that the check leaves for other applications on the same server. |
| `Cluster(suspected_tasks=)` | `SuspectedTasks.TEST_ALONE` | `TEST_ALONE`, `KEEP_SHARED` | What becomes of a task that was in a crash of a shared child process. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes). |

| Python | TypeScript | Rust |
|--------|------------|------|
| `Worker(parent_cpu=ParentCpu.OWN_CORE)` | `worker: { parentCpu: "OWN_CORE" }` | `Worker::new(name).parent_cpu(ParentCpu::OwnCore)` |
| `Worker(child_preload=ChildPreload.APP)` | Not there: a child has no import to share | Not there: a child is the program itself |
| `WorkflowPolicy(wake_up_crash_limit=, wake_up_time_limit=, wake_up_time_slice=, linger=)` | `worker: { workflows: { wakeUpCrashLimit, wakeUpTimeLimit, wakeUpTimeSlice, linger } }` | `WorkflowPolicy::new(wake_up_crash_limit).wake_up_time_limit(..).wake_up_time_slice(..).linger(..)` |
| `Cluster(stored_value_limit=, batches_at_once=, lock_entries_for_other_apps=)` | `Definitions({ cluster: { storedValueLimit, batchesAtOnce, lockEntriesForOtherApps } })` | `Cluster::new().stored_value_limit(..).batches_at_once(..).lock_entries_for_other_apps(..)` |
| `Cluster(suspected_tasks=SuspectedTasks.KEEP_SHARED)` | `Definitions({ cluster: { suspectedTasks: "KEEP_SHARED" } })` | `Cluster::new().suspected_tasks(SuspectedTasks::KeepShared)` |

Workflows also have a wake-up time limit (`WorkflowPolicy(wake_up_time_limit=...)`, default 60 s). A wake-up that overruns it is charged to its own code: an overrun that fires inside an inline step stays charged to the step's code through the step's end write, so the step ends with `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT` and the wake-up with `TIME_LIMIT_ALONE_IN_OWN_CODE` or `TIME_LIMIT_ON_SHARED_SEAT`, never `TIME_LIMIT_IN_DATABASE_CALL`. The step ends when its code has stopped. A step whose code does not stop within 5 s makes the wake-up stuck: the worker ends the child process, and the step ends with `TASK_STUCK`. Repeated attributed overruns count toward `wake_up_crash_limit`; only time inside a Perennial database call is not charged.

A wake-up holds its seat until its code has ended: the body of a durable function or the builder of a graph, and the work that this code started. A suspend of a durable function is recorded after that, so its body never runs beside the code of an earlier wake-up. The steps of a graph start when its builder has returned, and do not wait for work that the builder left. When a body returns and no step of the run is open, the end of the run is recorded at once, and does not wait for work that the body left. With open steps, the run stops them first and ends in a later wake-up. The worker that still holds the seat starts that wake-up when the seat is free. A run that a cancel or a fail command stops ends only when its code has ended, or when its child process is gone. Code that does not end holds the seat up to the time limit of the wake-up. Then the worker ends the child process. A run that has ended keeps its result. For every other run, the wake-up ends with `STUCK_CHILD_KILLED`, which counts toward `wake_up_crash_limit`. See [When a Seat Is Free Again](/perennial/workers/execution-modes/#when-a-seat-is-free-again).

A database call that fails is no time limit. When a database call of a wake-up fails for a cause that can clear (a lost connection, a deadlock, a lock timeout, a server shutdown), the wake-up ends with `DATABASE_CALL_FAILED`. Nobody is blamed, and `wake_up_crash_limit` does not count it. The run is due again at once. After more such ends in a row it is due after 1 s, then after twice the time before, up to 30 s. It is retried for as long as the database fails, and a wake-up that ends in another way starts this again.

The database can also refuse a statement of Perennial for a cause that stays, for example a broken constraint. The wake-up then ends with `DATABASE_STATEMENT_REFUSED`. When a row that Perennial keeps for the run, or an answer of the database, breaks its contract, the wake-up ends with `RECORD_UNREADABLE`. The run is due again after the same delays as after `DATABASE_CALL_FAILED`, and all three ends make one row for the delay. Both ends count toward `wake_up_crash_limit`. The wake-up that reaches the limit quarantines the run with the reason of the same name. The detail names the cause: for a refused statement, the statement, the SQLSTATE and the text of the server. The child process and its other runs go on.

The database can also refuse the begin of a claimed wake-up for a cause that stays. Nothing of the wake-up is written then, so it has no wake-up record, and the worker begins the other wake-ups that it claimed. The refused one is due again after 1 s, then after twice the time before, up to 30 s. The refusal counts only when the same claim pass also began another wake-up, because that begin shows that the cause belongs to the refused run. A refused run that is alone in each of its passes is not counted, and comes back until another wake-up begins beside it. A cause that refuses every run of one workflow quarantines them while wake-ups of other workflows begin. When the database refuses every write of the row of the run, nothing can be counted, and the run keeps coming back. The metric `perennial.workflow.wake_up.begins.refused` shows each refusal by SQLSTATE.

A value codec can fail on the value that ends a run: its output, or the data of its error. The wake-up then ends with `RESULT_REFUSED_BY_VALUE_CODEC`. The error of a codec does not say whether its cause clears, so this end counts toward `wake_up_crash_limit` too. Its key service can be away for some time, so the run is due again after 30 s each time, from the first failure on. With a limit of `n`, the run is quarantined `(n - 1) x 30 s` after the first failure: 60 s for a limit of 3. Set a higher limit when an outage of your key service can last longer. The recorded steps stay.

### What Counts Toward the Crash Limit

Each run has one count of failed wake-ups. The run is quarantined when the count reaches `wake_up_crash_limit`.

| The wake-up ended with | Counts | Reason of the quarantine at the limit |
|------------------------|--------|---------------------------------------|
| `CRASHED_ALONE_IN_FRESH_CHILD_PROCESS`: the child process died, and this wake-up was the only work that it ever ran | Yes | `WAKE_UP_CRASH_LIMIT_REACHED` |
| `TIME_LIMIT_ALONE_IN_OWN_CODE`: the wake-up time limit passed in the code of the run, alone in its child process | Yes | `WAKE_UP_CRASH_LIMIT_REACHED` |
| `BLOCKED_SHARED_EVENT_LOOP`: the wake-up blocked the event loop of its shared child process | Yes | `WAKE_UP_CRASH_LIMIT_REACHED` |
| `STUCK_CHILD_KILLED`: the code of the run did not stop, and its child process was killed | Yes | `WAKE_UP_CRASH_LIMIT_REACHED` |
| `DATABASE_STATEMENT_REFUSED`: the database refused a statement for a cause that stays | Yes | `DATABASE_STATEMENT_REFUSED` |
| No end, because the wake-up did not begin: the database refused the begin for a cause that stays, and the same claim pass began another wake-up | Yes | `DATABASE_STATEMENT_REFUSED` |
| No end, because the wake-up did not begin: the database refused the begin, and the claim pass began no other wake-up | No | |
| `RECORD_UNREADABLE`: a row that Perennial keeps for the run, or an answer of the database, broke its contract | Yes | `RECORD_UNREADABLE` |
| `RESULT_REFUSED_BY_VALUE_CODEC`: the value codec of the app failed on the output or the error data of the run | Yes | `RESULT_REFUSED_BY_VALUE_CODEC` |
| `DATABASE_CALL_FAILED`: a database failure that can clear, such as a lost connection, a deadlock (40P01) or a serialization failure (40001) | No | |
| A stop or a loss of the worker, a neighbour that was stuck or blocked the event loop, a time limit on a shared seat or inside a database call, and every other end that names no culprit | No | |

- The wake-up that reaches the limit gives the reason. The wake-ups before it can have ended with another code of the table.
- A worker with a lower limit can begin a wake-up of a run whose count is at its limit already. The run is quarantined at that begin with `WAKE_UP_CRASH_LIMIT_REACHED`, whatever counted before.
- A stored value that does not decode into its declared type (the input of the run, a step outcome, a signal payload) does not wait for the limit. It quarantines the run at once with `RECORD_UNREADABLE`, at every limit.
- A wake-up that ran well sets the count to 0: it suspended its run, gave its seat back or started a new segment. An end that does not count leaves the count as it is, and so does a wake-up that only finds a retry of an inline step not due yet.
- The ending of a run starts with the count 0. When a cancel or another end comes while a wake-up runs, a failure of that wake-up does not count and quarantines nothing: the ending goes on.
- A resume sets the count to 0, also while a wake-up runs.
- A pair of reads that a change came between can break a contract once, and the next wake-up runs well. So a limit of 1 quarantines a run for a cause that clears by itself.

When the end of an inline step of a wake-up that ended with `DATABASE_CALL_FAILED`, `DATABASE_STATEMENT_REFUSED`, `RECORD_UNREADABLE` or `RESULT_REFUSED_BY_VALUE_CODEC` was not written, the attempt of the step ends with `INLINE_STEP_STOPPED_BY_DATABASE_FAILURE`. The step runs again only if its retry policy lists this code.

## Stop the Worker

`SIGTERM` or `SIGINT` starts a drain. `app.ops.drain_worker(worker_id, reason=)` starts the same drain from another process.

1. The worker stops claiming. Each run that it claimed and did not begin goes back to the queue, with the same attempt number.
2. Each running body gets a stop request with the cause `WORKER_DRAINING`. A body may finish its work and return its result. A body that returns the stop request releases its attempt: the run has no failure and no retry, and a worker claims it again.
3. The worker waits for the running work up to `shutdown_wait_limit`. Then it ends the work that is still running as lost at the worker shutdown (`ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, never blamed).
4. The worker exits with the code 0.

## Run the Worker under a Supervisor

- Start the worker again after the exit codes 4 (`TRANSIENT_ERROR`), 5 (`SELF_STOPPED_BY_LIVENESS`), 9 (`DEPLOYMENT_PROBLEM_MAY_CLEAR`) and 70 (`WORKER_DEFECT`; a Rust program gives 101), and after a crash. After 1, 2, 3, 6 and 64, a new start gives the same exit until you change the configuration, the code, the schema or the build. In systemd that is `RestartPreventExitStatus=1 2 3 6 64`. A cause that does not pass gives 9 at each start, for example a start hook with a defect. So put an alert on a worker that starts again and again: the code in its output names what to repair. The default start limit of systemd (5 starts in 10 s) does not end such restarts when one start takes longer than 2 s. See [CLI Reference](/perennial/cli/).
- Give the worker at least the stop time that it logs at its start, and let the supervisor start it again for as long as an outage of the database lasts. See [Restart Settings](#restart-settings).

### Restart Settings

The worker exits with the code 5 after an outage of the database that is longer than it rides through ([The Outage That a Worker Rides Through](/perennial/workers/heartbeats-recovery/#the-outage-that-a-worker-rides-through)). A new start tries the database again by itself: 16 times, with waits from 0.5 s to 30 s, 331.5 s in all before a jitter of up to 25 %. A start that still fails then exits with the code 4. So the supervisor must start the worker again for as long as the outage lasts. A worker that is in a start when the database is back connects within one wait: at most 30 s before its jitter, 37.5 s with it, and the time of one connect.

The longest stop is the sum of `shutdown_wait_limit` (25 s by default), `self_stop_after`, two times `beat_interval` and 82 s for the fixed steps: 287 s with the default times. A worker takes this long only when running work uses its whole drain time and the database does not answer. The worker logs the number at its start. One of two rules must hold for the stop time of the supervisor:

- **Rule A:** the stop time is at least the stop time that the worker logs. A body that runs past `shutdown_wait_limit` is ended by the worker itself, with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`.
- **Rule B,** for a platform whose stop time is shorter: `shutdown_wait_limit` and the steps of the stop after the drain fit inside the stop time. Then the worker ends each body that still runs itself, with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, and writes its own stop before the supervisor kills it. After the drain, the worker kills the child processes that still run and waits for them (up to 10 s), writes the ends, stops the spawner (up to 10 s), writes its own stop, and closes its pools (up to 5 s and 5 s). The writes wait for the database, so leave a margin for them. With a database that answers, all these steps together took under 0.5 s in our measurement, so the default of 25 s fits a stop time of 30 s: see [Rolling Deploys](/perennial/operations/rolling-deploys/).

When neither rule holds, the supervisor kills the worker in its stop. The running work is then lost (`ATTEMPT_LOST_WITH_WORKER`), and another worker recovers it only after the death span and the settle span. By default such an attempt does not run again: see [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost).

**systemd**, in the unit of the worker ([systemd.service](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html), [systemd.unit](https://www.freedesktop.org/software/systemd/man/latest/systemd.unit.html), [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html), [systemd-system.conf](https://www.freedesktop.org/software/systemd/man/latest/systemd-system.conf.html)):

| Setting | Value | Why |
|---------|-------|-----|
| `Restart=` | `on-failure` | systemd starts the worker again after an exit code other than 0, and after a signal other than a clean stop signal. A stop with the exit code 0 stays stopped. |
| `StartLimitIntervalSec=`, `StartLimitBurst=` | the defaults | A unit that starts more than 5 times in 10 s is not started any more (`DefaultStartLimitBurst=5`, `DefaultStartLimitIntervalSec=10s`). An outage does not reach this limit, because each start with no database lasts about 331.5 s. The limit stops a start that fails at once again and again, for example after a wrong setting: the unit then stays failed until an operator starts it. |
| `RestartSec=` | the default | The wait before each new start, 100 ms by default. A start with no database waits by itself. |
| `KillMode=` | `mixed` | systemd sends `SIGTERM` to the worker only, and the worker drains its child processes. With the default `control-group`, each process of the unit gets `SIGTERM` at the stop. The child processes of all three clients ignore it, so the worker drains them too. A process that a body started itself ends at once, unless it handles the signal. With both values, `SIGKILL` ends each process that is left when `TimeoutStopSec=` has passed. |
| `TimeoutStopSec=` | by rule A or rule B | The default is 90 s. At its end systemd sends `SIGKILL`. |

**Kubernetes**, in the pod of the worker ([Pod Lifecycle](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/)):

| Setting | Value | Why |
|---------|-------|-----|
| `terminationGracePeriodSeconds` | by rule A or rule B | The default is 30 s. The kubelet sends `SIGTERM` to process 1 of each container, and `SIGKILL` to each process that is left when the time has passed. |

The kubelet starts a container that exited again after a wait that doubles: 10 s, 20 s, 40 s and so on, at most 300 s (5 minutes). The wait goes back to 10 s after the container ran for 10 minutes. A start with no database lasts about 331.5 s, so in a long outage the wait grows by one step for each failed start. The wait of 300 s comes after the stop for the outage and five failed starts, about 35 minutes into the outage. A worker that waits between two starts when the database is back first waits for the rest of that wait.

**Docker and Docker Compose**: give the stop time with `docker stop --timeout` or `stop_grace_period`, by rule A or rule B. The default is 10 s.

In a container, start the worker below an init process, for example with `docker run --init` or `tini`. When the worker is process 1 of the container, a helper process that the code of a killed child process started stays as a zombie process after its end.

### Out-of-Memory Kills on Linux

Each child process sets its own `oom_score_adj` to 1000 before its program runs. The worker process keeps its own value, normally 0. So the kernel ends a child before the worker, whatever their sizes, and among the children the one that uses the most memory. The runs of that child end as after any other death of a child process, and the worker starts a new child. One out-of-memory event can end a second child.

- Give the worker a memory limit of its own: a container limit, or `MemoryMax=` of a systemd unit. Without it, the children are also the first victims of an out-of-memory kill of the whole host.
- Let one kill end one process only: `OOMPolicy=continue` in the systemd unit, and `singleProcessOOMKill: true` in the kubelet configuration of Kubernetes nodes with cgroup v2.
- Kubernetes: set `requests.memory` equal to `limits.memory`. The `Guaranteed` QoS class also needs equal CPU values. A `Burstable` pod gets an `oom_score_adj` of up to 999 and a `BestEffort` pod gets 1000, so the kernel hardly prefers a child over the worker.
- At its start, the worker writes one WARNING record when its own `oom_score_adj` is above 500, or when it cannot read the value.
- `recycle_above_memory_bytes` of a group replaces a child above that size. Set it below the memory limit.

Other platforms have no `oom_score_adj`.

## Read the State of a Worker

`app.ops.health()` returns `Found(HealthReport)`. The report lists each worker with its facts, and the checks of the cluster. A worker writes its first snapshot only after its first partition coverage pass; after that it writes one snapshot per 30 seconds by default. Its heartbeat beats continue while the coverage pass runs.

The fields of `WorkerFacts` have the same names in each client. TypeScript writes them in camelCase (`seatsBusy`). Rust writes them in snake_case, as Python does. The call gives `Found(HealthReport)` in Python and TypeScript, and `Result<HealthReport, OpsReadReason>` in Rust.

`app.py`, `tasks.py`:

```python title="tasks.py"
import asyncio
import os
import time
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Attempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Pause:
    seconds: float


@perennial.task("fetch", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok("fetched")


@perennial.task("fetch_then_die", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch_then_die(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    os._exit(9)


@perennial.task("hash_blocking", execution=Execution.SHARED, timeout=timedelta(seconds=2))
def hash_blocking(attempt: Attempt, input: Pause) -> TaskResult[str]:
    time.sleep(input.seconds)
    return Ok("hashed")


@perennial.task("render", execution=Execution.ISOLATED, timeout=timedelta(seconds=10))
async def render(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    os._exit(9)


DEFINITIONS = Definitions(tasks=(fetch, fetch_then_die, hash_blocking, render))
```

```python title="app.py"
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    IsolatedProcesses,
    Ok,
    SharedAsyncProcesses,
    SharedThreadProcesses,
    Worker,
)

from tasks import DEFINITIONS

WORKER = Worker(
    "modes-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
    shared_thread=SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
    isolated=IsolatedProcesses(count=1),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`health.py`:

```python title="health.py"
import asyncio
import os

from perennial import AsyncPerennial, Database, Err, Found, NotRead, Ok, WorkerFacts

from tasks import DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.ops.health():
            case Found(report):
                pass
            case NotRead(reason):
                raise SystemExit(f"health refused ({reason.code}): {reason.detail}")

        for worker in report.workers:
            if not isinstance(worker, WorkerFacts):
                continue
            print(f"worker {worker.profile}: {worker.state.value}, seats {worker.seats_busy}/{worker.seats_total}")
            print(f"  seats: isolated {worker.seats_isolated}, async {worker.seats_shared_async}, thread {worker.seats_shared_thread}")
            for child in worker.child_processes:
                print(f"  child {child.pid}: {child.execution.value} {child.state}, occupants {child.occupants}")
        for check in report.checks:
            print(f"check {check.name.value}: {check.status.value}")


asyncio.run(main())
```

With the worker running, the program prints (the process ids differ):

```text
worker modes-worker: LIVE, seats 0/7
  seats: isolated 1, async 4, thread 2
  child 57644: ISOLATED SERVING, occupants 0
  child 57642: SHARED_ASYNC SERVING, occupants 0
  child 57643: SHARED_THREAD SERVING, occupants 0
check SCHEMA: PASSING
check FUTURE_ID_RANGES: PASSING
check FEED_READER_LAG: PASSING
check TASK_BODY_MISSING: PASSING
check FEED_SEQUENCER_LAG: PASSING
check PINNED_RANGES: PASSING
check ENDING_RUNS: PASSING
check UNSERVED_ROUTES: PASSING
check APP_DATABASE_RELAYS: PASSING
```

A `WorkerFacts` also holds the memory and CPU of the worker and its children, the queues that it serves, the `tasks_without_body` that it claimed and released, and the state of its telemetry. `worker.state` is `LIVE`, `DRAIN_REQUESTED`, `STOPPED` or `DECLARED_DEAD`. A worker that stopped cleanly reads `STOPPED` at once. A worker that has registered and not yet written a snapshot reads as not yet reported (`WorkerWithoutSnapshot`); this covers its first boot until its partition coverage pass returns. `FUTURE_ID_RANGES` is the readiness check for sends: a send, a start or a fire by hand during that first boot is refused with `ID_RANGE_NOT_OPEN` (a `TransientError` with retry `LATER`). The refusal clears when the worker's coverage pass ends; repeat the call after the check passes.

## Next Steps

- [Choosing an Execution Mode](/perennial/workers/execution-modes/)
- [Concurrency](/perennial/workers/concurrency/)
- [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/)
- [Child-Process Hooks](/perennial/workers/child-process-hooks/)
