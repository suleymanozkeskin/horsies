use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, Scheduler, SharedAsyncProcesses,
    SharedProcessSpec, Worker, WorkerStopped, sets::ServeReason,
};

use super::tasks::BuildSalesReport;

pub fn definitions() -> Definitions {
    Definitions::new().task::<BuildSalesReport>()
}

/// Builds a worker + scheduler client. Two or more identical processes can run at once; Perennial fires each fire
/// time once, so only one report starts per day.
pub fn create_scheduler_worker_client(
    database_url: &str,
    worker_profile: &str,
) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 2,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(60),
    };
    let worker = Worker::new(worker_profile)
        .shared_async(SharedAsyncProcesses::new(spec))
        .shutdown_wait_limit(Duration::from_secs(120));
    let scheduler = Scheduler::new().check_interval(Duration::from_secs(1));
    let config = Config::new(Database::new(database_url))
        .worker(worker)
        .scheduler(scheduler);
    Client::create(definitions(), config)
}

pub async fn run_scheduler_worker(app: &Client) -> Result<WorkerStopped, ServeReason> {
    app.serve().await
}
