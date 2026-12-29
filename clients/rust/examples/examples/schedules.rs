//! Schedules: the scheduler sends a task on a pattern. A code schedule is a
//! `Schedule` value in `Definitions`; its call carries the task input.
//!
//! ```text
//! cargo run -p perennial-examples --example schedules -- worker
//! cargo run -p perennial-examples --example schedules -- demo
//! ```
//!
//! `demo` runs the static check in code and prints the schedules.

use std::process::ExitCode;
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, NoError, Schedule,
    SchedulePattern, ScheduleSet, Scheduler, Task, TaskSpec,
};
use perennial_examples::{database_url, isolated_worker, main_of, DemoFuture};

pub struct RecordHeartbeat;

#[perennial::task]
impl Task for RecordHeartbeat {
    const NAME: &'static str = "record_heartbeat";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, source: String) -> Result<String, AttemptStop<NoError>> {
        Ok(format!("heartbeat from {source}"))
    }
}

pub struct CompactLogs;

#[perennial::task]
impl Task for CompactLogs {
    const NAME: &'static str = "compact_logs";
    type Input = u32;
    type Output = u32;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, keep_days: u32) -> Result<u32, AttemptStop<NoError>> {
        Ok(keep_days)
    }
}

fn heartbeat_schedule() -> Schedule {
    Schedule::new(
        "heartbeat-every-10s",
        RecordHeartbeat::call("scheduler".to_owned()),
        SchedulePattern::interval(Duration::from_secs(10)),
        Tz::UTC,
        1,
    )
}

fn compact_schedule() -> Schedule {
    Schedule::new(
        "compact-hourly",
        CompactLogs::call(7),
        SchedulePattern::hourly(5, 0),
        Tz::UTC,
        1,
    )
}

fn definitions() -> Definitions {
    Definitions::new()
        .task::<RecordHeartbeat>()
        .task::<CompactLogs>()
        .schedules(
            ScheduleSet::new("examples")
                .schedule(heartbeat_schedule())
                .schedule(compact_schedule()),
        )
}

fn build_app() -> Result<Client, String> {
    let url = database_url().map_err(|error| error.to_string())?;
    let config = Config::new(Database::new(url))
        .worker(isolated_worker())
        .scheduler(Scheduler::new().check_interval(Duration::from_secs(1)));
    Client::create(definitions(), config).map_err(|error| error.to_string())
}

fn demo(_app: &Client) -> DemoFuture<'_> {
    Box::pin(async move {
        let definitions = definitions();
        let passed = perennial::check(&definitions).map_err(|error| error.to_string())?;
        println!("{passed}");
        println!(
            "{} sends record_heartbeat with \"scheduler\"",
            heartbeat_schedule().name()
        );
        println!("{} sends compact_logs with 7", compact_schedule().name());
        Ok(())
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    match build_app() {
        Ok(app) => main_of(app, demo).await,
        Err(error) => {
            eprintln!("the app config is refused: {error}");
            ExitCode::FAILURE
        }
    }
}
