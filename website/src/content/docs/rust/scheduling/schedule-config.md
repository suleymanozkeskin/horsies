---
title: Schedule Config
summary: Define code schedules with Schedule and SchedulePattern, list them in Definitions, run the scheduler, and manage data schedules through Client::schedules.
related: [../configuration/app-config, ../tasks/defining-tasks, ../concepts/workflows/workflow-api, ../../scheduling/scheduler-overview]
tags: [rust, scheduling, Schedule, SchedulePattern, Scheduler, Weekday, Tz]
---

# Schedule Config

A schedule names a call and a pattern. A code schedule is a `Schedule` value in the `ScheduleSet` of `Definitions`. A
worker whose config has `.scheduler(Scheduler::new())` runs the scheduler that fires them. How the scheduler fires a slot, keeps its state
rows, reads the database clock and catches up is on [Scheduler Overview](/perennial/scheduling/scheduler-overview/).

## Define Schedules

```rust
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Schedule, SchedulePattern, ScheduleSet, Scheduler,
    Task, TaskSpec, Weekday,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionInput {
    pub region: String,
}

pub struct BuildReport;

#[perennial::task]
impl Task for BuildReport {
    const NAME: &'static str = "build_report";
    type Input = RegionInput;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(300))
    }

    async fn run(_attempt: Attempt, input: RegionInput) -> Result<String, AttemptStop<NoError>> {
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

pub fn nightly_eu_report() -> Schedule {
    let call = BuildReport::call(RegionInput { region: "eu".to_owned() });
    Schedule::new("nightly-eu-report", call, SchedulePattern::daily(3, 0), chrono_tz::Europe::Berlin, 3)
}

pub fn cache_cleanup() -> Schedule {
    let call = CleanCache::call(());
    Schedule::new("cache-cleanup", call, SchedulePattern::interval(Duration::from_secs(15 * 60)), Tz::UTC, 1)
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<BuildReport>()
        .task::<CleanCache>()
        .schedules(
            ScheduleSet::new("reports")
                .schedule(nightly_eu_report())
                .schedule(cache_cleanup()),
        )
}

pub fn scheduler() -> Scheduler {
    Scheduler::new().check_interval(Duration::from_secs(1))
}
```

`Schedule::new(name, call, pattern, zone, catch_up)` takes the schedule name, a task, durable-function or graph call,
a `SchedulePattern`, an IANA zone (`chrono_tz::Tz`) and `catch_up` (1 to 2,147,483,647): the number of missed fires
that run after downtime, oldest first; older ones are skipped and counted. A missed fire of a past UTC day fires too.
When the worker cannot make the storage of that day, the fire waits for a later tick. Only when retention deletes that day, or deleted it, is the fire refused (`ID_RANGE_CLOSED`), and the schedule goes on: see [After Downtime](/perennial/scheduling/scheduler-overview/#after-downtime-catch_up). The target call takes no option
(`SCHEDULE_OPTION_NOT_FOR_TARGET`): `delay`, `start_by` or `deadline`, `priority`, `queue` and `retention` on it are refused. Set
`.priority(n)`, `.start_within(duration)` and `.retention(..)` on the `Schedule`. A schedule of a workflow starts the
version of the definition that its call names.

## SchedulePattern

| Variant | Rule |
|---|---|
| `SchedulePattern::interval(every)` | Whole seconds, 1 second or more |
| `SchedulePattern::hourly(minute, second)` | Each 0 to 59 |
| `SchedulePattern::daily(hour, minute)` | `hour` 0 to 23, `minute` 0 to 59 |
| `SchedulePattern::weekly(&[Weekday], hour, minute)` | At least one day, no repeat; `Weekday` is `Monday` to `Sunday` |
| `SchedulePattern::monthly(day, hour, minute)` | `day` 1 to 31 |
| `SchedulePattern::cron("5-field expression")` | A five-field cron expression; see the shared patterns page |

A time of day is in the zone of the schedule. `SchedulePattern::fire_times(zone, start, end, limit)` lists the fire
times in `[start, end)` with no database:

```rust
use chrono::Datelike;
use chrono_tz::Tz;
use perennial::{SchedulePattern, Timestamp, Weekday};

pub fn mondays_of_a_window() -> Result<(), Box<dyn std::error::Error>> {
    let pattern = SchedulePattern::weekly(&[Weekday::Monday], 9, 30);
    let start: Timestamp = "2027-01-01T00:00:00Z".parse()?;
    let end: Timestamp = "2027-01-20T00:00:00Z".parse()?;
    let times = pattern.fire_times(Tz::UTC, start, end, 10)?;
    let days: Vec<u32> = times.iter().map(|time| time.day()).collect();
    assert_eq!(days, vec![4, 11, 18]);
    Ok(())
}
```

## Run the Scheduler

```rust
use std::time::Duration;

use perennial::{Client, Config, Database, Scheduler};

pub fn build_scheduler_client(database_url: &str) -> Result<Client, perennial::InvalidConfig> {
    let config = Config::new(Database::new(database_url))
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)));
    Client::create(definitions(), config)
}
```

- `Scheduler::new().check_interval(duration)` sets the time between two checks of the schedules (1 to 60 s, default 1 s).
- `.scheduler(..)` is the only switch that makes a worker fire schedules: the ones of the code and the ones of the database.
- A worker with no `.scheduler(..)` can still list schedules: its start deletes each schedule of its set that it does not list, so every worker of a service lists all of them. It fires none. The command `check` gives the finding `WORKER_HAS_NO_SCHEDULER` for it, and `create` does not refuse it. The start of such a worker logs the same finding as a warning. When another worker fires the schedules, nothing is wrong.
- Several schedulers never fire one slot twice.
- `ScheduleSet::new(name)` names the service that owns the schedules (1 to 255 bytes). A worker that starts deletes only schedules of its own set. See [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service).
- Code schedules come from `Definitions::schedules`. Data schedules come from `app.schedules().create(schedule, reason)`. `change(schedule, reason)` and `remove(name, reason)` work only on data schedules. `pause`, `resume`, `fire(name, fire_time, reason)`, `state(name)` and `fires(name, from, to, page)` work on both.

```rust
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{Client, Schedule, ScheduleCreateOutcome, SchedulePattern};

pub async fn enable_schedule(app: &Client, region: &str) -> Result<String, String> {
    let call = BuildReport::call(RegionInput { region: region.to_owned() });
    let schedule = Schedule::new(format!("report_{region}"), call, SchedulePattern::interval(Duration::from_secs(300)), Tz::UTC, 1);
    match app.schedules().create(schedule, "enabled by an operator").await {
        ScheduleCreateOutcome::ScheduleCreated { name, .. } => Ok(name),
        ScheduleCreateOutcome::ScheduleAlreadyCreated { name, .. } => Ok(name),
        ScheduleCreateOutcome::ScheduleNameTaken => Err("another schedule has this name".to_owned()),
        ScheduleCreateOutcome::ScheduleNotCreated(reason) => Err(format!("not created: {reason}")),
        ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => Err(format!("not confirmed, call create again: {}", maybe.reason)),
    }
}
```

- `fire_time` must be a fire time of the pattern in the zone of the schedule (`NOT_A_FIRE_TIME_OF_PATTERN`).
- A refused fire by hand gives `NotFired` with `FIRE_TIME_TAKEN_BY_ANOTHER_RUN`, `RUN_LIMIT_FULL` or `ID_RANGE_CLOSED`, or with the transient code `ID_RANGE_NOT_OPEN` while the id range of the fire time is not provisioned yet. The refusal writes no fire record, so the scheduler can still fire that fire time.
- A data schedule whose target no worker registered is refused with `SCHEDULE_TARGET_NOT_REGISTERED`.

A schedule call whose reply was lost gives a `Maybe...` outcome with `SameCallReadsTheState`: the same call again is safe, and its answer says which state it found. `app.repeat` does not take it. The same `create` again answers `ScheduleAlreadyCreated` with the next fire time, and a name that has another definition answers `ScheduleNameTaken`. `next_fire_at` is `None` while the schedule is paused. A second `fire` answers `AlreadyFired` with the run of the first fire. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

See [App Config](/perennial/rust/configuration/app-config/) for the client settings and the shared
[Scheduler Overview](/perennial/scheduling/scheduler-overview/) for catch-up and firing rules.
