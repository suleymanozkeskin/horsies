use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, InvalidConfig, IsolatedProcesses, SharedAsyncProcesses,
    SharedProcessSpec, Worker, WorkerStopCause, WorkerStopped, sets::ServeReason,
};

use super::tasks::{CompressFirmwareDelta, SendTelemetryPing, SignFirmwareNative};

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<SendTelemetryPing>()
        .blocking_task::<SignFirmwareNative>()
        .task::<CompressFirmwareDelta>()
}

/// Fast fleet worker profile: shared async child processes with bounded graceful drain.
pub fn fast_async_worker_profile() -> Worker {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 128,
        max_drain_time: Duration::from_secs(45),
    };
    let shared = SharedAsyncProcesses::new(spec);
    Worker::new("iot-fast-async")
        .shared_async(shared)
        .shutdown_wait_limit(Duration::from_secs(120))
}

/// Native firmware worker profile: isolated child processes only.
pub fn native_isolated_worker_profile() -> Worker {
    let isolated = IsolatedProcesses::new(8);
    Worker::new("iot-native-isolated")
        .isolated(isolated)
        .shutdown_wait_limit(Duration::from_secs(240))
}

/// Combined fleet worker profile serving both shared-async and isolated routes,
/// allowing tasks sent before an execution-mode migration to finish on their original route.
pub fn combined_fleet_worker_profile() -> Worker {
    let spec = SharedProcessSpec {
        count: 4,
        seats_per_process: 64,
        max_drain_time: Duration::from_secs(45),
    };
    let shared = SharedAsyncProcesses::new(spec);
    let isolated = IsolatedProcesses::new(8);
    Worker::new("iot-fleet-combined")
        .shared_async(shared)
        .isolated(isolated)
        .shutdown_wait_limit(Duration::from_secs(240))
}

pub fn create_worker_client(database_url: &str, worker: Worker) -> Result<Client, InvalidConfig> {
    let db = Database::new(database_url);
    let config = Config::new(db).worker(worker);
    Client::create(definitions(), config)
}

/// Runs a fleet worker until daily deploy sends a stop signal or an operator requests a drain.
pub async fn serve_until_deploy_stop(
    app: &Client,
) -> Result<(&'static str, WorkerStopped), ServeReason> {
    let stopped = app.serve().await?;
    let cause_text = match stopped.cause {
        WorkerStopCause::StopSignal => "stop_signal",
        WorkerStopCause::DrainRequest => "drain_request",
    };
    Ok((cause_text, stopped))
}
