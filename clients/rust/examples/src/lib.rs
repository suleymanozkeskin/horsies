//! What every example binary shares: the database URL, a worker, and the
//! `main` that runs the example's demo or serves the worker.
//!
//! Each example is one binary. The same binary is the worker, its children
//! and the producer:
//!
//! ```text
//! cargo run -p horsies-examples --example basic_tasks -- worker
//! cargo run -p horsies-examples --example basic_tasks -- demo
//! ```
//!
//! `DATABASE_URL` names the database. It has no default: an example without it
//! stops at its start. Each example installs the schema at its first operation.

use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::process::ExitCode;

use horsies::{Config, Database, IsolatedProcesses, Worker};

/// The isolated children of the default worker.
const ISOLATED_CHILDREN: u32 = 2;

/// The result of an example's demo.
pub type DemoResult = Result<(), Box<dyn Error>>;

/// The future of an example's demo.
pub type DemoFuture<'a> = Pin<Box<dyn Future<Output = DemoResult> + 'a>>;

/// `DATABASE_URL`. Errors: the variable is not set, or it is blank.
pub fn database_url() -> Result<String, String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Ok(url.trim().to_owned()),
        Ok(_blank) => Err("DATABASE_URL is blank".to_owned()),
        Err(cause) => Err(format!("DATABASE_URL: {cause}")),
    }
}

/// A worker of two isolated children: each runs one task at a time in its
/// own process.
pub fn isolated_worker() -> Worker {
    Worker::new("examples-worker").isolated(IsolatedProcesses::new(ISOLATED_CHILDREN))
}

/// The config of an example with `worker` and the database URL. Errors: as
/// [`database_url`].
pub fn config_with(worker: Worker) -> Result<Config, String> {
    Ok(Config::new(Database::new(database_url()?)).worker(worker))
}

/// The `main` of an example: `<example> demo` runs `demo`; any other command
/// serves the worker of the client. The client closes before the exit.
pub async fn main_of(
    app: horsies::Client,
    demo: fn(&horsies::Client) -> DemoFuture<'_>,
) -> ExitCode {
    let is_demo = std::env::args_os()
        .nth(1)
        .is_some_and(|command| command == "demo");
    if is_demo {
        let result = demo(&app).await;
        app.close().await;
        return match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("the demo failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::FAILURE
        }
    }
}
