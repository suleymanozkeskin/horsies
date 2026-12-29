use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, SharedAsyncProcesses, SharedProcessSpec,
    Worker, WorkflowPolicy,
};

use crate::tasks::{BookCarrier, ClearCustoms, DispatchToHub};
use crate::workflow::{RouteShipmentV1, RouteShipmentV2};

/// Registers BOTH v1 (patched for the 800 live runs) and v2 (for new / migrated runs).
/// Dropping v1 while live runs remain would be refused by `ops().check_live()`.
pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ClearCustoms>()
        .task::<BookCarrier>()
        .task::<DispatchToHub>()
        .durable_function::<RouteShipmentV1>()
        .durable_function::<RouteShipmentV2>()
}

pub fn create_ops_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let db = Database::new(database_url);
    let config = Config::new(db);
    Client::create(definitions(), config)
}

pub fn create_worker_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(60),
    };
    let shared = SharedAsyncProcesses::new(spec);
    let wf_policy = WorkflowPolicy::new(5);
    let worker = Worker::new("logistics-routing-worker")
        .shared_async(shared)
        .workflows(wf_policy)
        .shutdown_wait_limit(Duration::from_secs(120));
    let db = Database::new(database_url);
    let config = Config::new(db).worker(worker);
    Client::create(definitions(), config)
}
