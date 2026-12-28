//! Scenario SCH-02: fire atomicity and database-clock due detection.
//!
//! `atomic`: the interval schedule `atomic_tick` (every 2 s) starts the task `atomic`. `daily`: the interval schedule
//! `daily_tick` (every day) starts the task `daily`. Each body applies one effect keyed by the fire time of its run.

use std::time::Duration;

use chrono_tz::UTC;
use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, InvalidConfig, NoError,
    Schedule, SchedulePattern, ScheduleSet, Scheduler, Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::back_office::{SCHEDULER_CHECK_INTERVAL, fire_key};
use crate::programs::common::{BODY_TIMEOUT, apply, start_only};
use crate::selection::{Program, Selection};

pub const ATOMIC_EVERY: Duration = Duration::from_secs(2);
pub const DAILY_EVERY: Duration = Duration::from_secs(24 * 3_600);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

macro_rules! fire_task {
    ($struct:ident, $name:literal, $effect:literal) => {
        pub struct $struct;

        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Label;
            type Output = Label;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, input: Label) -> Result<Label, AttemptStop<NoError>> {
                let key = fire_key(attempt.root_origin());
                start_only($effect, &key, &attempt).await;
                apply($effect, &key, &attempt).await;
                Ok(input)
            }
        }
    };
}

fire_task!(AtomicTask, "sch02_fire_atomic_task", "atomic_tick");
fire_task!(DailyTask, "sch02_fire_daily_task", "daily_tick");

pub type FireRef = TaskRunRef<Label, Label, NoError>;

pub fn atomic_ref(id: perennial::TaskRunId) -> FireRef {
    AtomicTask::ref_of(id)
}

pub fn daily_ref(id: perennial::TaskRunId) -> FireRef {
    DailyTask::ref_of(id)
}

pub fn definitions(program: Program) -> Definitions {
    match program {
        Program::FireAtomic => {
            Definitions::new()
                .task::<AtomicTask>()
                .schedules(ScheduleSet::new("test").schedule(Schedule::new(
                    "atomic_tick",
                    AtomicTask::call(Label {
                        label: "atomic".to_owned(),
                    }),
                    SchedulePattern::interval(ATOMIC_EVERY),
                    UTC,
                    2,
                )))
        }
        Program::FireDaily => {
            Definitions::new()
                .task::<DailyTask>()
                .schedules(ScheduleSet::new("test").schedule(Schedule::new(
                    "daily_tick",
                    DailyTask::call(Label {
                        label: "daily".to_owned(),
                    }),
                    SchedulePattern::interval(DAILY_EVERY),
                    UTC,
                    1,
                )))
        }
        other => panic!("{other:?} is not a SCH-02 program"),
    }
}

pub fn worker() -> Worker {
    mixed_worker_seats("sch02_fire", 1, 4)
}

pub fn create_worker_client(
    selection: Selection,
    database_url: &str,
) -> Result<Client, InvalidConfig> {
    Client::create(
        definitions(selection.program),
        Config::new(Database::new(database_url))
            .worker(worker())
            .scheduler(Scheduler::new().check_interval(SCHEDULER_CHECK_INTERVAL)),
    )
}
