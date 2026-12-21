//! A Rust program that gives its command line to `horsies::cli::run`: the commands `worker` and `check [--live]`.
//!
//! The database is `DATABASE_URL`. `E2E_CLI_WORKER=none` builds the client with no worker, so `worker` is refused.
//! Any other value, or none, builds the client with one shared async worker.
//!
//! The client is built before the arguments are read. A worker child process starts this binary again; the core takes
//! it inside `Client::create`, so `run` never sees it.

use std::process::ExitCode;
use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Config, Database, Definitions, Execution, NoError, Task, TaskSpec,
    WorkerExitCode,
};
use horsies_e2e::ledger::DATABASE_URL_VARIABLE;
use horsies_e2e::programs::deploy_check::shared_async_worker;

/// The variable that selects the worker: `none` for no worker.
const WORKER_VARIABLE: &str = "E2E_CLI_WORKER";
const NO_WORKER: &str = "none";
const TASK_TIMEOUT: Duration = Duration::from_secs(30);

/// A task that names only what a definition must name: `check` prints every default that it uses.
struct Ping;

#[horsies::task]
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

fn main() -> ExitCode {
    let url = match std::env::var(DATABASE_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => url,
        Ok(_) | Err(_) => {
            eprintln!("e2e-cli: {DATABASE_URL_VARIABLE} is not set");
            return ExitCode::from(WorkerExitCode::UsageInvalid.number());
        }
    };
    let config = Config::new(Database::new(url));
    let config = match std::env::var(WORKER_VARIABLE).as_deref() {
        Ok(NO_WORKER) => config,
        Ok(_) | Err(_) => config.worker(shared_async_worker("cli-e2e")),
    };
    let definitions = Definitions::new().task::<Ping>();
    match horsies::blocking::Client::create(definitions, config) {
        Ok(client) => horsies::cli::run(client),
        Err(invalid) => {
            eprintln!("e2e-cli: invalid horsies config: {:?}", invalid.problems);
            ExitCode::from(WorkerExitCode::ConfigInvalid.number())
        }
    }
}
