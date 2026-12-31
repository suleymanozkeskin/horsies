---
title: Health Reads
summary: Read the health report, database time and registered workflows, drain a worker, run the live check and replay open durable runs with the Rust client.
related: [monitoring-queries, event-handlers, ../configuration/app-config, ../../monitoring/worker-health]
tags: [rust, monitoring, health, HealthReport, check_live, replay_test, drain_worker]
---

# Health Reads

The reads and commands of the application layer are on `app.ops()`. Another read of a run is on
`app.state(&run)` and `app.attempts(&run)`; see [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).

## The Health Report

```rust
use perennial::{Client, HealthReport};

pub async fn print_health(app: &Client) -> Result<HealthReport, String> {
    let report = app.ops().health().await.map_err(|reason| reason.to_string())?;
    for worker in &report.workers {
        println!("worker: {worker:?}");
    }
    for check in &report.checks {
        println!("check: {check:?}");
    }
    Ok(report)
}
```

`app.ops().health().await` gives `Ok(HealthReport)` with one entry per worker and a list of named checks. A check has
a name, a detail and `HealthCheckStatus::Passing` or `Failing`. The named checks include `Schema`,
`FutureIdRanges`, `FeedReaderLag` and `TaskBodyMissing`. A worker state is `WorkerStateCode::Live`,
`DrainRequested`, `Stopped` or `DeclaredDead`. The app is ready for sends when the report has the worker with its
snapshot (`WorkerEntry::Reported`) and the check `FutureIdRanges` passes. Before a worker has registered its definitions,
that check passes too, with 0 classes.

A worker snapshot lists up to 64 child processes (`ChildProcessFacts`). A child process has a `ChildProcessState`:
`Serving`, `Closing`, `Draining` or `KilledExitNotSeen`. Its `drain` field is a `DrainClock`. The clock is
`DrainClockRunning { started_at, deadline }` only while the state is `Draining`; otherwise it is `NoDrainClock`. The
clock starts when an occupant of the child process is first stuck. The worker kills the child process at `deadline` at
the latest.

A worker writes its first snapshot only after its first partition coverage pass; until then it reads as not yet
reported and its entry is `WorkerEntry::WithoutSnapshot { id, state, started_at, last_beat_at }` instead of
`WorkerEntry::Reported`, and its beats continue while the pass runs. `FUTURE_ID_RANGES` is the readiness check for sends: a send, a start or a fire by hand
during that first boot is refused with `ID_RANGE_NOT_OPEN` (a transient error with retry `Later`). The refusal clears
when the coverage pass ends; repeat the call after the check passes. Before any worker
has registered its definitions, `FUTURE_ID_RANGES` passes with zero classes ahead, a send is refused with
`TASK_NOT_REGISTERED`, and a start with `WORKFLOW_VERSION_NOT_REGISTERED`. So a program that waits for its first worker
waits for both: the entry of the worker is `WorkerEntry::Reported`, and the check passes.

### Refused Held Calls

`refused_held_calls` counts the calls of `tx.after_commit()`, and of an app outbox, that were refused at their apply. The transaction of the caller committed, and the run was not made. `window` is how far back the counts go: 24 hours, or less when that time has more than 10,000 refusals. `by_code` has one entry for each refusal code, with `code` and `calls`, the most frequent first. It is a fact, and no check fails for it: a key conflict or a full run limit is a normal result of a call. A deploy code or an invalid call code needs a repair. The metric [`perennial.held_calls.refused`](/perennial/observability/metric-reference/#perennialheld_callsrefused) counts the same refusals.

## Database Time and Workers

- `app.ops().database_time().await` gives the database clock as a `Timestamp`. Use it to pin a run-list snapshot while
  you page: pass the timestamp to the `.before(timestamp)` of the filter, for example
  `RunFilter::ended_task_runs().before(timestamp)`.
- `app.ops().drain_worker(&worker_id, reason).await` asks a worker to finish its running work and claim nothing new.
  The worker reads the request at its next beat, up to `beat_interval` later. Running work then has up to
  `shutdown_wait_limit` to finish, and a body that still runs then ends with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`. An attempt is released with no failure and no retry only when its body ends with the
  `WorkerDraining` stop request (`AttemptStop::Stopped`). The command gives `CommandOutcome`.
- `app.ops().registered_workflow(name, None).await` lists every registered version of a workflow; `Some(version)` reads one.
- `app.queues().state(name)`, `app.queues().pause(name, reason)` and `app.queues().resume(name, reason)` read and
  control the claim state of a queue. See [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).
- `app.tasks().state(name)`, `app.tasks().run_alone(name, reason)` and `app.tasks().share_again(name, reason)` read
  and change where the attempts of a task run. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

## Live Check and Replay

- `app.ops().check_live().await` reads the database: the connections of one worker against the server limit, workers that disagree on settings or modes,
  waiting work on an unserved route, synchronous replication, idle-transaction timeout, outbox schema and schedule
  ownership. It gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckReport { problems, findings, .. }`.
- `app.ops().replay_test(max_runs).await` replays the open durable-function runs on this build with no side effects.
  It gives `ReplayClean`, `ReplayFoundProblems` (runs that would quarantine, grouped by first difference) or
  `ReplayIncomplete`. Run it before a deploy. The replay runs no step. A run whose next inline or database step has
  no body in this build is a problem too.

## Install at Startup

`Client::create` does no I/O. The first worker (`serve`) installs the schema of the core, or validates the schema that is
there. A client with no worker installs nothing. The live check runs against the installed schema. See
[App Config](/perennial/rust/configuration/app-config/#install-at-startup).

The static check `perennial::check(&definitions)` needs no database. It gives `Result<CheckPassed, InvalidConfig>`.
The shared behaviour and the meaning of each health problem are on [Worker & Database Health](/perennial/monitoring/worker-health/).
