//! A live app: a worker process of a program, the database that it serves, and a producer client of the test.

use std::path::Path;

use horsies::{Client, InvalidConfig};

use crate::database::ScratchDatabase;
use crate::error::SupportError;
use crate::worker::{READY_WAIT, WorkerProcess, wait_for_worker};

/// What can fail when a live app starts or stops. Each variant leaves nothing running: the worker is killed and the
/// database is dropped when the start fails.
#[derive(Debug)]
pub enum LiveAppError {
    Support(SupportError),
    /// The producer client refused its config.
    ProducerConfig(InvalidConfig),
    /// The worker exited with a status that is not success when it stopped.
    WorkerExit { status: String },
}

impl std::fmt::Display for LiveAppError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LiveAppError::Support(error) => write!(formatter, "{error}"),
            LiveAppError::ProducerConfig(invalid) => write!(formatter, "the producer client refused its config: {invalid}"),
            LiveAppError::WorkerExit { status } => write!(formatter, "the worker exited with {status}"),
        }
    }
}

impl std::error::Error for LiveAppError {}

impl From<SupportError> for LiveAppError {
    fn from(error: SupportError) -> LiveAppError {
        LiveAppError::Support(error)
    }
}

/// A worker, its database and a producer client. `stop` ends all three.
pub struct LiveApp {
    pub app: Client,
    database_url: String,
    worker: WorkerProcess,
    // The database drops after the worker has stopped (field order).
    _database: ScratchDatabase,
}

impl LiveApp {
    /// Starts `worker_binary` with `env` on a new database named after `label`, makes the producer client with
    /// `make_producer`, and waits until the worker is visible.
    pub async fn start(
        worker_binary: &Path,
        env: &[(&str, &str)],
        label: &str,
        make_producer: impl FnOnce(&str) -> Result<Client, InvalidConfig>,
    ) -> Result<LiveApp, LiveAppError> {
        let database = ScratchDatabase::create(label).await?;
        let worker = WorkerProcess::spawn(worker_binary, database.url(), env)?;
        let app = make_producer(database.url()).map_err(LiveAppError::ProducerConfig)?;
        if let Err(error) = wait_for_worker(&app, READY_WAIT).await {
            let subject = format!("{error}; the worker wrote:\n{}", worker.log_tail());
            return Err(LiveAppError::Support(SupportError::TimedOut { subject }));
        }
        let database_url = database.url().to_owned();
        Ok(LiveApp { app, database_url, worker, _database: database })
    }

    /// The URL of the database that the worker serves, for the tables of the app itself.
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Closes the producer client and stops the worker with `SIGTERM`. A worker that does not exit with code 0 is an
    /// error.
    pub async fn stop(self) -> Result<(), LiveAppError> {
        let LiveApp { app, database_url: _, worker, _database } = self;
        app.close().await;
        let status = worker.stop()?;
        if status.success() { Ok(()) } else { Err(LiveAppError::WorkerExit { status: status.to_string() }) }
    }

    /// Stops the worker with `SIGTERM` and keeps the producer client and the database, so the test reads what the
    /// stop left. A worker that does not exit with code 0 is an error. `StoppedApp::close` ends the rest.
    pub fn stop_worker(self) -> Result<StoppedApp, LiveAppError> {
        let LiveApp { app, database_url: _, worker, _database } = self;
        let status = worker.stop()?;
        match status.success() {
            true => Ok(StoppedApp { app, _database }),
            false => Err(LiveAppError::WorkerExit { status: status.to_string() }),
        }
    }
}

/// The producer client and the database of a live app whose worker stopped.
pub struct StoppedApp {
    pub app: Client,
    _database: ScratchDatabase,
}

impl StoppedApp {
    /// Closes the producer client, then drops the database.
    pub async fn close(self) {
        self.app.close().await;
    }
}
