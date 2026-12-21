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
//! `DATABASE_URL` names the database; each example installs the schema at
//! its first operation.

use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::process::ExitCode;

use horsies::{Config, Database, IsolatedProcesses, Worker};

/// The database when `DATABASE_URL` is not set.
pub const LOCAL_DATABASE_URL: &str =
    "postgresql://postgres:postgres@localhost:5432/horsies_examples";

/// The isolated children of the default worker.
const ISOLATED_CHILDREN: u32 = 2;

/// The result of an example's demo.
pub type DemoResult = Result<(), Box<dyn Error>>;

/// The future of an example's demo.
pub type DemoFuture<'a> = Pin<Box<dyn Future<Output = DemoResult> + 'a>>;

/// `DATABASE_URL`, or [`LOCAL_DATABASE_URL`] when it is not set.
pub fn database_url() -> String {
    std::env::var("DATABASE_URL").unwrap_or_else(|_unset| LOCAL_DATABASE_URL.to_owned())
}

/// A worker of two isolated children: each runs one task at a time in its
/// own process.
pub fn isolated_worker() -> Worker {
    Worker::new("examples-worker").isolated(IsolatedProcesses::new(ISOLATED_CHILDREN))
}

/// The config of an example with `worker` and the database URL.
pub fn config_with(worker: Worker) -> Config {
    Config::new(Database::new(database_url())).worker(worker)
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
