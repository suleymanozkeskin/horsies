//! What every example binary shares: the database URL, a worker, and the
//! `main` that runs the example's demo or serves the worker.
//!
//! Each example is one binary. The same binary is the worker, its children
//! and the producer:
//!
//! ```text
//! cargo run -p perennial-examples --example basic_tasks -- worker
//! cargo run -p perennial-examples --example basic_tasks -- demo
//! ```
//!
//! `DATABASE_URL` names the database. It has no default: an example without it
//! stops at its start. Each example installs the schema at its first operation.

use std::env::VarError;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::process::ExitCode;

use perennial::{Config, Database, IsolatedProcesses, Worker};

/// The isolated children of the default worker.
const ISOLATED_CHILDREN: u32 = 2;

/// The result of an example's demo.
pub type DemoResult = Result<(), Box<dyn Error>>;

/// The future of an example's demo.
pub type DemoFuture<'a> = Pin<Box<dyn Future<Output = DemoResult> + 'a>>;

/// Why `DATABASE_URL` names no database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseUrlError {
    NotSet,
    Blank,
    NotUtf8,
}

impl fmt::Display for DatabaseUrlError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::NotSet => "DATABASE_URL is not set: set it to the URL of the example database",
            Self::Blank => "DATABASE_URL is blank",
            Self::NotUtf8 => "DATABASE_URL is not valid UTF-8",
        })
    }
}

impl Error for DatabaseUrlError {}

/// The database URL that `DATABASE_URL` gives in the environment.
pub fn database_url() -> Result<String, DatabaseUrlError> {
    database_url_of(std::env::var("DATABASE_URL"))
}

/// The database URL in the value `read` of the variable. Pure.
fn database_url_of(read: Result<String, VarError>) -> Result<String, DatabaseUrlError> {
    match read {
        Ok(url) if url.trim().is_empty() => Err(DatabaseUrlError::Blank),
        Ok(url) => Ok(url.trim().to_owned()),
        Err(VarError::NotPresent) => Err(DatabaseUrlError::NotSet),
        Err(VarError::NotUnicode(_)) => Err(DatabaseUrlError::NotUtf8),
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
    let url = database_url().map_err(|error| error.to_string())?;
    Ok(Config::new(Database::new(url)).worker(worker))
}

/// The `main` of an example: `<example> demo` runs `demo`; any other command
/// serves the worker of the client. The client closes before the exit.
pub async fn main_of(
    app: perennial::Client,
    demo: fn(&perennial::Client) -> DemoFuture<'_>,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_variable_that_is_not_set_is_refused_with_its_name() {
        let refused = database_url_of(Err(VarError::NotPresent));
        assert_eq!(refused, Err(DatabaseUrlError::NotSet));
        assert!(DatabaseUrlError::NotSet
            .to_string()
            .contains("DATABASE_URL"));
    }

    #[test]
    fn a_blank_variable_is_refused() {
        assert_eq!(
            database_url_of(Ok("  ".to_owned())),
            Err(DatabaseUrlError::Blank)
        );
    }

    #[test]
    fn a_url_is_taken_without_the_spaces_around_it() {
        let read = Ok(" postgresql://user@example:5432/shop ".to_owned());
        assert_eq!(
            database_url_of(read),
            Ok("postgresql://user@example:5432/shop".to_owned())
        );
    }
}
