---
title: Health Reads
summary: Read the health report, database time and registered workflows, drain a worker, run the live check and replay open durable runs with the Rust client.
related: [monitoring-queries, event-handlers, ../configuration/app-config, ../../monitoring/worker-health]
tags: [rust, monitoring, health, HealthReport, check_live, replay_test, drain_worker]
---

# Health Reads

The reads and commands of the application layer are on `app.ops()`. Another read of a run is on
`app.state(&run)` and `app.attempts(&run)`; see [Monitoring and Operations](/horsies/rust/monitoring/monitoring-queries/).

## The Health Report

```rust
use horsies::{Client, HealthReport};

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
`DrainRequested` or `DeclaredDead`.

## Database Time and Workers

- `app.ops().database_time().await` gives the database clock as a `Timestamp`. Use it to pin a run-list snapshot while
  you page: pass the timestamp to `RunFilter::before(timestamp)`.
- `app.ops().drain_worker(&worker_id, reason).await` asks a worker to finish its running work and claim nothing new.
  Its attempts that began are released with no failure and no retry. The command gives `CommandOutcome`.
- `app.ops().registered_workflow(name, version).await` lists the registered versions of a workflow.
- `app.queues().state(name)`, `app.queues().pause(name, reason)` and `app.queues().resume(name, reason)` read and
  control the claim state of a queue. See [Monitoring and Operations](/horsies/rust/monitoring/monitoring-queries/).

## Live Check and Replay

- `app.ops().check_live().await` reads the database: connection budget, workers that disagree on settings or modes,
  waiting work on an unserved route, synchronous replication, idle-transaction timeout, outbox schema and schedule
  ownership. It gives `LiveCheckAnswer::LiveCheckPassed` or `LiveCheckFoundProblems { problems }`.
- `app.ops().replay_test(max_runs).await` replays the open durable-function runs on this build with no side effects.
  It gives `ReplayClean`, `ReplayFoundProblems` (runs that would quarantine, grouped by first difference) or
  `ReplayIncomplete`. Run it before a deploy.

## Install at Startup

`Client::create` does no I/O. The first operation of a client on the horsies database installs the schema of the core,
or validates the schema that is there. The live check runs against the installed schema. See
[App Config](/horsies/rust/configuration/app-config/#install-at-startup).

The static check `horsies::check(&definitions)` needs no database. It gives `Result<CheckPassed, InvalidConfig>`.
The shared behaviour and the meaning of each health problem are on [Worker & Database Health](/horsies/monitoring/worker-health/).
