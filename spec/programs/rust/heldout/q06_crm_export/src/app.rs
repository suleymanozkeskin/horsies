use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec,
    Worker,
};

use super::tasks::ExportCrmData;

pub fn definitions() -> Definitions {
    Definitions::new().task::<ExportCrmData>()
}

/// The operator client: no worker.
pub fn create_operator_client(database_url: &str) -> Result<Client, InvalidConfig> {
    Client::create(definitions(), Config::new(Database::new(database_url)))
}

pub fn create_worker_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 2,
        seats_per_process: 8,
        max_drain_time: Duration::from_secs(60),
    };
    let worker = Worker::new("crm-export-worker")
        .shared_async(SharedAsyncProcesses::new(spec))
        .shutdown_wait_limit(Duration::from_secs(120));
    Client::create(
        definitions(),
        Config::new(Database::new(database_url)).worker(worker),
    )
}
