//! Scenario OBS-02 app database identity: one task on a worker that names an app database.
//!
//! The worker reads the app database URL from `PERENNIAL_E2E_APP_DATABASE_URL`. The app database is `identity`, with
//! a poll relay every 100 ms.

use std::time::Duration;

use perennial::{
    AppDatabase, Attempt, AttemptStop, Client, Config, Database, Definitions, Execution,
    InvalidConfig, NoError, RelayWake, Task, TaskCall, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;

pub const APP_DATABASE_NAME: &str = "identity";
pub const APP_DATABASE_URL_VARIABLE: &str = "PERENNIAL_E2E_APP_DATABASE_URL";
pub const POLL_EVERY: Duration = Duration::from_millis(100);
pub const TASK_NAME: &str = "obs02_identity_ping";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdOut {
    pub label: String,
}

pub struct Ping;

#[perennial::task]
impl Task for Ping {
    const NAME: &'static str = TASK_NAME;
    type Input = IdIn;
    type Output = IdOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: IdIn) -> Result<IdOut, AttemptStop<NoError>> {
        Ok(IdOut { label: value.label })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<Ping>()
}

pub fn app_database(url: &str) -> AppDatabase {
    AppDatabase::new(APP_DATABASE_NAME, url, RelayWake::Poll(POLL_EVERY))
}

pub fn worker() -> Worker {
    mixed_worker_seats("obs02-identity", 1, 2)
}

pub fn client(
    definitions: Definitions,
    url: &str,
    app_db_url: &str,
) -> Result<Client, InvalidConfig> {
    Client::create(
        definitions,
        Config::new(Database::new(url))
            .worker(worker())
            .app_database(app_database(app_db_url)),
    )
}

pub fn ping_call(label: impl Into<String>) -> TaskCall<IdIn, IdOut, NoError> {
    Ping::call(IdIn {
        label: label.into(),
    })
}
