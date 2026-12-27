//! Scenario CLI-01: the program that the binary `e2e-cli` gives to `perennial::cli::create_and_run`.
//!
//! The variable [`WORKER_VARIABLE`] selects the worker ([`WorkerChoice`]). A worker starts each child process as the
//! same binary with the same variables, so a child builds the same definitions as its worker.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Config, Database, Definitions, Execution, NoError, Task, TaskSpec,
};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::deploy_check::{SHARED_SEATS, shared_async_worker};
use crate::programs::schedule_sets::{self, SetBuild};

/// The variable that selects the worker of the program.
pub const WORKER_VARIABLE: &str = "E2E_CLI_WORKER";
/// The value of [`WORKER_VARIABLE`] for [`WorkerChoice::NoWorker`].
pub const NO_WORKER: &str = "none";
/// The value of [`WORKER_VARIABLE`] for [`WorkerChoice::SharedAndIsolated`].
pub const SHARED_AND_ISOLATED: &str = "shared_and_isolated";
/// The value of [`WORKER_VARIABLE`] for [`WorkerChoice::RepeatedTaskName`].
pub const REPEATED_TASK_NAME: &str = "repeated_task_name";
/// The name of the worker of the program.
const WORKER_NAME: &str = "cli-e2e";
/// The isolated child processes of [`WorkerChoice::SharedAndIsolated`]: one is enough for one isolated task.
const ISOLATED_PROCESSES: u32 = 1;
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// A task that names only what a definition must name: `check` prints every default that it uses. It runs on a seat
/// of a shared child process.
pub struct Ping;

#[perennial::task]
impl Task for Ping {
    const NAME: &'static str = "cli_e2e_ping";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, TASK_TIMEOUT)
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// The task [`Ping`] on an isolated child process of its own.
pub struct IsolatedPing;

#[perennial::task]
impl Task for IsolatedPing {
    const NAME: &'static str = "cli_e2e_isolated_ping";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, TASK_TIMEOUT)
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

/// A second task with the name of [`Ping`]: definitions that hold both have a problem.
pub struct PingAgain;

#[perennial::task]
impl Task for PingAgain {
    const NAME: &'static str = "cli_e2e_ping";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, TASK_TIMEOUT)
    }

    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// The worker of the program, by the value of [`WORKER_VARIABLE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerChoice {
    /// [`NO_WORKER`]: the client has no worker, so the command `worker` is refused.
    NoWorker,
    /// Any other value, or no value: one shared async child process; the definitions hold [`Ping`].
    SharedAsync,
    /// [`SHARED_AND_ISOLATED`]: an isolated child process beside the shared ones; the definitions hold [`Ping`] and
    /// [`IsolatedPing`].
    SharedAndIsolated,
    /// [`REPEATED_TASK_NAME`]: the worker of [`WorkerChoice::SharedAsync`], and definitions with a problem ([`Ping`]
    /// and [`PingAgain`] have one name).
    RepeatedTaskName,
    /// The program name of a build of the scenario SCH-03: the definitions and the config of that build.
    ScheduleSets(SetBuild),
}

impl WorkerChoice {
    /// The choice that `value`, the value of [`WORKER_VARIABLE`], names (`None`: the variable has no value). Pure.
    pub fn of_value(value: Option<&str>) -> WorkerChoice {
        match value {
            Some(NO_WORKER) => WorkerChoice::NoWorker,
            Some(SHARED_AND_ISOLATED) => WorkerChoice::SharedAndIsolated,
            Some(REPEATED_TASK_NAME) => WorkerChoice::RepeatedTaskName,
            Some(other) => SetBuild::ALL
                .into_iter()
                .find(|build| build.program_name() == other)
                .map_or(WorkerChoice::SharedAsync, WorkerChoice::ScheduleSets),
            None => WorkerChoice::SharedAsync,
        }
    }
}

/// The definitions of the program for `choice`. Pure.
pub fn definitions(choice: WorkerChoice) -> Definitions {
    match choice {
        WorkerChoice::NoWorker | WorkerChoice::SharedAsync => Definitions::new().task::<Ping>(),
        WorkerChoice::SharedAndIsolated => Definitions::new().task::<Ping>().task::<IsolatedPing>(),
        WorkerChoice::RepeatedTaskName => Definitions::new().task::<Ping>().task::<PingAgain>(),
        WorkerChoice::ScheduleSets(build) => schedule_sets::definitions(build),
    }
}

/// The config of the program for `choice` on the database `database_url`. Pure.
pub fn config(choice: WorkerChoice, database_url: &str) -> Config {
    let config = Config::new(Database::new(database_url));
    match choice {
        WorkerChoice::NoWorker => config,
        WorkerChoice::SharedAsync | WorkerChoice::RepeatedTaskName => {
            config.worker(shared_async_worker(WORKER_NAME))
        }
        WorkerChoice::SharedAndIsolated => config.worker(mixed_worker_seats(
            WORKER_NAME,
            ISOLATED_PROCESSES,
            SHARED_SEATS,
        )),
        WorkerChoice::ScheduleSets(build) => schedule_sets::config(build, database_url),
    }
}
