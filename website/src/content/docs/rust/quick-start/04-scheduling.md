---
title: Scheduling Tasks
summary: Define code schedules with Schedule and SchedulePattern, list them in Definitions, and run the scheduler from the client config.
related: [getting-started, 05-workflow-patterns, ../scheduling/schedule-config]
tags: [rust, quickstart, schedule, Schedule, SchedulePattern, Scheduler]
---

# Scheduling Tasks

A schedule is a value that names a task, a workflow or a graph call and a pattern. A code schedule is listed in
the `ScheduleSet` of `Definitions`. The name of the set says which service owns the schedules. A worker whose config
has `.scheduler(Scheduler::new())` runs the scheduler that fires them.

## Define a Schedule

```rust
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Schedule, SchedulePattern, ScheduleSet, Scheduler,
    Task, TaskSpec, Timestamp, Weekday,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportInput {
    pub region: String,
}

pub struct BuildReport;

#[perennial::task]
impl Task for BuildReport {
    const NAME: &'static str = "build_report";
    type Input = ReportInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(300))
    }

    async fn run(_attempt: Attempt, input: ReportInput) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("report of {}", input.region))
    }
}

pub struct CleanCache;

#[perennial::task]
impl Task for CleanCache {
    const NAME: &'static str = "clean_cache";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

pub fn nightly_report() -> Schedule {
    let call = BuildReport::call(ReportInput { region: "eu".to_owned() });
    Schedule::new("nightly-report-eu", call, SchedulePattern::daily(3, 0), chrono_tz::Europe::Berlin, 3)
}

pub fn weekly_audit() -> Schedule {
    let call = CleanCache::call(());
    Schedule::new(
        "weekly-audit",
        call,
        SchedulePattern::weekly(&[Weekday::Monday], 9, 30),
        Tz::UTC,
        1,
    )
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<BuildReport>()
        .task::<CleanCache>()
        .schedules(
            ScheduleSet::new("reports")
                .schedule(nightly_report())
                .schedule(weekly_audit()),
        )
}

pub fn scheduler() -> Scheduler {
    Scheduler::new().check_interval(Duration::from_secs(1))
}
```

- `Schedule::new(name, call, pattern, timezone, catch_up)` takes the schedule name, a task, durable-function or graph call, a `SchedulePattern`, an IANA zone (`chrono_tz::Tz`) and the number of missed fires to catch up (1 to 2,147,483,647).
- `SchedulePattern` has `interval(every)`, `hourly(minute, second)`, `daily(hour, minute)`, `weekly(&[Weekday], hour, minute)`, `monthly(day, hour, minute)` and `cron("5-field expression")`.
- A schedule fires in its zone. After downtime the newest `catch_up` missed fires run once each, oldest first; older ones are skipped and counted. A missed fire of a past UTC day fires too. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on: see [After Downtime](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up).
- The target call takes no option (`SCHEDULE_OPTION_NOT_FOR_TARGET`). Set `.priority(n)`, `.start_within(duration)` and `.retention(..)` on the `Schedule`.

## Run the Scheduler

The worker of this client runs the two tasks, and `.scheduler(..)` makes it fire the schedules of its set. The block uses `scheduler()` and `definitions()` of the block above:

```rust
use perennial::{Client, Config, Database, SharedAsyncProcesses, SharedProcessSpec, Worker};

pub fn build_scheduler_client(database_url: &str) -> Result<Client, perennial::InvalidConfig> {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    let config = Config::new(Database::new(database_url))
        .worker(Worker::new("report-worker").shared_async(processes))
        .scheduler(scheduler());
    Client::create(definitions(), config)
}
```

Run it with `app.serve().await` in `main`, as in [Getting Started](/perennial/rust/quick-start/getting-started/).

Several schedulers never fire one slot twice. A worker whose config has no `.scheduler(..)` fires no schedule. The
command `check` gives the finding `WORKER_HAS_NO_SCHEDULER` when its definitions list one. That is no fault when another
worker fires them. A client with no worker fires nothing; it can still manage schedules through `app.schedules()`. Data schedules are created with `app.schedules().create(schedule,
reason)`. The `Schedules` type has `state`, `change`, `remove`, `pause`, `resume`, `fire` and `fires`. See
[Schedule Config](/perennial/rust/scheduling/schedule-config/).

## The Next Step

Continue with [Workflow Patterns](/perennial/rust/quick-start/05-workflow-patterns/).
