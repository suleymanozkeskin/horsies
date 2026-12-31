---
title: Questions & Answers
section: shared
summary: Short answers about design choices, the database requirement, failure behavior and the two workflow forms.
related: [concepts/architecture, concepts/guarantees, workers/execution-modes, workers/heartbeats-recovery, tasks/retry-policy, internals/serialization]
tags: [faq, design]
---

## Why errors as values?

A task returns `TaskResult[T]`: `Ok(value)` or `Err(error)`. A call that reads a run returns an outcome: `Completed`, `NotCompleted`, `StillOpen` or `NotRead`. A call that sends returns `Sent`, `NotSent` or `MaybeSent`.

An expected failure is a value that the caller must match. It is not an exception that the caller may forget.

See [Getting Started](/perennial/quick-start/getting-started/) for the outcomes of `send` and `wait`.

## Why PostgreSQL only?

Each guarantee of Perennial is a PostgreSQL primitive:

- **Claiming.** A claim statement takes entries with `FOR UPDATE ... SKIP LOCKED`. Each claim takes a new claim generation. A write that carries an old generation is refused.
- **Ending a run.** One end function writes the run end in one transaction.
- **Recovery.** All state is rows and timestamps. A reaper repairs the state of a dead worker from the rows.
- **Workflows.** A graph and a durable function run on the same engine. Both keep their state in rows. See [Database Schema](/perennial/internals/database-schema/).
- **Dispatch.** A write owes a `NOTIFY` and a drain sends it after the commit. On a direct or session-mode connection a send of one task sends its `NOTIFY` itself, in the same round trip, after its commit. A worker also polls every 5 s, so a lost notice delays a due entry by at most that time. See [Notifications](/perennial/internals/database-schema/#notifications).
- **Inspection.** All state is plain tables. You can read it with SQL.

A write that Perennial makes to PostgreSQL is fenced. A write that task code makes to another system is not. Use the [fencing token](/perennial/concepts/fencing-token/) for such writes.

## How does it handle retries?

A task declares a retry policy. A policy lists the error codes that it retries. See [Retry Policy](/perennial/tasks/retry-policy/).

## What happens to an exception in a task?

A task body that raises is caught. The run ends with the code `UNHANDLED_EXCEPTION`, and the worker keeps running.

## What does perennial check before the worker starts?

`AsyncPerennial.create` returns `Err(InvalidConfig)` with every problem of the definitions and the settings, found with no database access. `perennial check <app>` prints the same problems and exits with 8 when it finds a problem. `perennial check <app> --live` also reads the database.

See [CLI Reference](/perennial/cli/) for the exit codes.

## What happens to other tasks when one task crashes or hangs?

It depends on the execution mode of the task.

- `Execution.ISOLATED`: the run is in a child process that runs one task at a time. A crash, a memory kill or a timeout kill ends that child only.
- `Execution.SHARED`: the run has a seat in a child process that other runs share. A crash of the child ends every run on its seats.

When a shared child process dies with two or more runs in it, the culprit is not known, and the attempt of each run gets the code `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`. A run whose retry policy lists that code runs again, alone in an isolated child. Otherwise the run ends failed. Perennial then runs the next attempts of the tasks in that process alone, until it knows which task crashes. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes), [Execution Modes](/perennial/workers/execution-modes/) and [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## What are the two workflow forms?

- A graph: nodes with join rules, built with `GraphBuilder`.
- A durable function: a function that records each call and replays it after a wake-up.

Both run on one engine, and each can start the other as a child run. See [First Graph](/perennial/quick-start/first-graph/), [First Durable Function](/perennial/quick-start/first-durable-function/) and [Child Workflows](/perennial/concepts/workflows/subworkflows/).

## Does it have a scheduler?

Yes. The worker of an app that is created with a `Scheduler` runs it. More than one scheduler never fires the same slot twice, because every fire locks the schedule state row first. See [Scheduler Overview](/perennial/scheduling/scheduler-overview/).

## Does it have monitoring?

Yes. Python: `app.ops.web_ui(access=..., allow_commands=...)` returns an ASGI app that you mount in your own server. TypeScript: `app.ops.webUi({ access, allowCommands })` returns a `WebUi` with `handle(request)`. Rust: `app.ops().web_ui(access, allow_commands)` returns a `WebUi` with `handle(request)`. See [Web UI Overview](/perennial/monitoring/web-ui-overview/).

## Does it limit concurrency by queue in one deployment?

Yes. A queue can have a cap. The cap counts claimed and running attempts and workflow wake-ups of the queue across all workers. See [Database Schema](/perennial/internals/database-schema/#perennial_queue_permit_pools).

## How does it compare with Redis-backed or RabbitMQ-backed queues?

Perennial spends database round trips on each run to keep fenced ownership, durable state, typed results, retries, deadlines and workflows. A usual send takes 1 round trip and the end of an attempt takes up to 5. This page states no throughput comparison. Measure both systems on your own workload.

The statements that Perennial runs and the rows that it writes are in [Database Schema](/perennial/internals/database-schema/). The cost drivers are in [Performance](/perennial/internals/performance/).

## How do I get the most throughput?

- Run workers close to PostgreSQL. Each claim and each end is a round trip.
- Connect over the Unix socket when an app or a worker runs on the machine of PostgreSQL: `postgresql://perennial@/perennial?host=/var/run/postgresql`. A round trip over the socket takes less time than over TCP. The server checks this connection with the `local` lines of `pg_hba.conf`.
- Send many runs of one task with `send_batch` (`sendBatch` in TypeScript). A usual batch of up to 1,000 items takes 1 round trip and 1 commit, as one send does, and it commits every item or none. See [Performance](/perennial/internals/performance/#deployment-consequences).
- Use direct database connections when the connection limit allows it. See [Broker Connections](/perennial/configuration/broker-connections/).
- Set `prefetch_buffer` on the `Worker` for a database with a high round-trip time.
