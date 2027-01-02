---
title: Architecture
section: shared
summary: The processes of a Perennial deployment, what each one reads and writes in PostgreSQL, and how a send, a claim, an attempt, a workflow wake-up and a schedule fire move through them.
related: [task-lifecycle, queue-modes, guarantees, fencing-token, ../workers/worker-architecture]
tags: [concepts, architecture, design]
---

# Architecture

Perennial is a task queue, a graph engine and a durable function engine on PostgreSQL. The state of every run is a row in the database. The processes of a deployment hold no state that the database does not hold, except a result between the return of a body and its commit.

One core, written in Rust, serves the Python, the TypeScript and the Rust client. A database belongs to one client: the core refuses a database that another client installed.

## Processes

| Process | Role | Reads and writes |
|---------|------|------------------|
| Producer | Any process that holds an app with no `Worker`. It sends tasks, starts workflows, sends signals, reads state, and gives operator commands. | Sends and commands write. Reads read. |
| Worker parent | `perennial worker`. It claims runs, hands each to a seat, writes the end of each attempt, and runs the scheduler and the relay when the app has them. | Claims, ends, beats, schedule fires, relay passes. |
| Child process | Runs task bodies and workflow wake-ups. Three kinds: shared async, shared thread, isolated. | A child that serves only tasks opens no database connection. A child that serves wake-ups writes their records and runs database step tasks on its own connections. |
| PostgreSQL | The only store. It holds runs, the registry of definitions, queues, limits, schedules, workers, the event feed and the history. | |
| Web UI | A request handler that a host process mounts (Python: an ASGI app). It reads, and it writes when commands are on. | See [Web UI Overview](/perennial/monitoring/web-ui-overview/). |

```text
Producer                     PostgreSQL                         Worker parent            Child process
   |  send / start / signal      |                                    |                        |
   |---------------------------->| write run row                      |                        |
   |                             |  notice on the doorbell of the     |                        |
   |                             |  claim route ----------------------+                        |
   |                             |<---------------- claim (lease) ----|                        |
   |                             |                                    |-- attempt to a seat -->|
   |                             |                                    |                        | body runs
   |                             |<---------------- end of attempt ---|<-- result -------------|
   |  wait / state               |                                    |                        |
   |<----------------------------| read                               |                        |
```

## Execution Modes

In Python and Rust, a task declares `SHARED` or `ISOLATED`, and the kind of its body (async or blocking) picks the seat. In Python the declaration is `execution=Execution.SHARED` or `Execution.ISOLATED`, and the body is `async def` or `def`. In TypeScript, a task declares `SHARED_ASYNC`, `SHARED_THREAD` or `ISOLATED`.

| Mode | Seat | Child process |
|------|------|---------------|
| Shared, `async def` | An async seat. | A shared child runs many bodies as coroutines. |
| Shared, `def` | A thread seat. | A shared child runs many bodies on threads. |
| Isolated | One child process for one attempt at a time. | The child runs one body. A later run can use the same child. |

A worker describes its child processes with `SharedAsyncProcesses`, `SharedThreadProcesses` and `IsolatedProcesses`. A crash of an isolated child ends one attempt. A crash of a shared child loses the attempts that it held. See [Running a Worker](/perennial/quick-start/running-a-worker/).

## Wake-up and Claim

- A write that makes a run claimable owes a notice on the doorbell of its claim route: a send, a retry, a workflow start, an armed wake-up, a queue resume. The notice is `NOTIFY` on `perennial_route_<route id>`. After the commit, the notice reaches the workers that serve the route. On a direct or session-mode connection a send of one task rings the doorbell itself, right after its commit.
- A worker keeps one listener for all its routes. A notice that arrives wakes one claim turn. A burst of notices wakes the loop once.
- A lost notice does not lose a run. The claim loop also claims on a safety poll every 5 seconds, and after a reconnect of the listener.
- A doorbell pre-empts a lingering wake-up only when a due attempt or a due wake-up of its budget is still unclaimed and no seat is free. A doorbell that arrives after the claim that already seated the work does not suspend the wake-up that waits for it; the claim check excludes the runs that the worker holds.
- A claim takes a lease on the run. A worker that stops renewing the leases of its runs loses them: see Liveness below.

## Liveness and Recovery

- The worker parent writes a heartbeat every `beat_interval` from a dedicated OS thread with its own connection. A stall of task code, of the async runtime or of the main connection pool does not stop it.
- A second thread watches a monotonic clock. On Linux it also reads the boot clock, so the time of a host suspend counts toward `self_stop_after`. A worker that has had no committed beat for `self_stop_after` stops itself, before its leases expire.
- A reaper declares a worker dead after the death span of that worker with no beat. The death span is `self_stop_after` plus `beat_interval` plus the child kill wait plus `liveness_margin`. Recovery takes over the running work after the settle span, `beat_interval` plus the child kill wait, so a worker that still runs has the time to stop. The fencing token of each attempt stops the old attempt from writing after its replacement started. See [Fencing Token](/perennial/concepts/fencing-token/) and [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).
- All times that decide a lease or a deadline are database times.

## Workflows

A graph and a durable function are workflow runs. One engine runs both.

- A workflow run advances in **wake-ups**. A wake-up runs in a child process, records what it did, and ends. A wake-up of a durable function replays its recorded calls, then goes on past the last one.
- A step of a workflow run is a task run or a child workflow run. A task run that is a step and has not begun has the state `WAITS_FOR_WORKFLOW_RUN` while its workflow run is paused or quarantined. A step that runs goes on.
- A run whose wake-up crashes, meets a refused statement, meets a stored row that breaks its contract, or meets a value codec that fails on its end tries again, until its count of such wake-ups reaches `wake_up_crash_limit` (the `WorkflowPolicy` of the worker). Then the run goes to quarantine. A crash gives the reason `WAKE_UP_CRASH_LIMIT_REACHED`; the other three give `DATABASE_STATEMENT_REFUSED`, `RECORD_UNREADABLE` and `RESULT_REFUSED_BY_VALUE_CODEC`. A quarantined run waits for an operator command. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit).
- A wake-up that finds a recorded call that its code no longer makes quarantines the run with `JOURNAL_MISMATCH`. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

## Schedules

The scheduler is a loop in a worker process. A fire is one transaction that writes the runs of the due fire times and moves the next fire time. The run id comes from the schedule name and the fire time, so any number of schedulers make one run for a fire time. See [Scheduler Overview](/perennial/scheduling/scheduler-overview/).

## Caller Transactions and the Outbox

A send, a start or a signal can join the transaction of the caller.

- A new run with no key on the Perennial database (`tx.now`: a send, a start, a batch of each, a rerun) is written in the caller's transaction. The run exists exactly when the caller's own writes commit. A worker takes it after the commit.
- Every other call is held (`tx.after_commit`). On the Perennial database, the command is held in `perennial_caller_commands`, in the caller's transaction.
- When the caller's database is another database (`AppDatabase`), every call is written to an outbox table in that database, in the caller's transaction.

A relay in a worker applies each held command to the Perennial database after the commit. For a separate outbox, one relay at a time applies the rows, oldest first.

A relay pass tries at most 64 commands, also the commands that stay queued. A relay wake (a notice, a safety pass or a poll interval) starts the next pass.

## Events and Telemetry

- Each change of a run writes an event to the feed in the same transaction. A sequencer orders the events. A reader that registers by name reads them in order and resumes from a saved position. See [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/).
- A worker serves its own metrics on `Telemetry(metrics=MetricsEndpoint(port=...))`. The web UI mount serves the fleet gauges of the cluster at `/metrics`. Traces go to an OTLP endpoint. See [Observability](/perennial/observability/overview/).

## Concurrency Limits

| Limit | Declared with | Bounds |
|-------|---------------|--------|
| Queue cap | `Queue(name, priority=, cap=Cap.at_most(n))` | Attempts and wake-ups of the queue that are claimed or running, cluster wide. |
| Run limit | `RunLimit(name, initial_max_open=, when_full=)` | Open runs that name the limit, per limit or per key. |
| Seats | `seats_per_process`, `count` of the groups of a `Worker` | Runs that one worker holds at once. |
| Cluster cap | `Cluster(cluster_cap=Cap.at_most(n))` of the `Definitions` | Runs that all workers of the cluster hold at once. |

See [Queues](/perennial/concepts/queue-modes/) and [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/).

## Connections

A worker opens its pool for the claim and end statements (`pool_size`), one connection for its heartbeat thread, and one for its listener. When `pooler_session_url` is set, it also opens a session pool and a second heartbeat connection. A worker that runs workflows also opens, in each child that serves wake-ups, the pool of the child and its `database_step_connections`. See [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). A pooler in transaction mode serves the SQL. Session features (the listener, the schema install, the partition maintenance) need a session connection: `Database(pooler_session_url=...)` takes the session URL.
