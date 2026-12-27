//! The live worker of a generated case: serves the palette of the mode in PERENNIAL_GEN_MODE on DATABASE_URL.

use std::process::ExitCode;
use std::time::Duration;

use perennial::{
    Client, Config, Database, IsolatedProcesses, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, Worker, WorkflowPolicy,
};
use perennial_e2e::generated::case_model::Mode;
use perennial_e2e::generated::palette;

const EXIT_STOPPED: u8 = 0;
const EXIT_FAILED: u8 = 1;
const EXIT_USAGE: u8 = 2;

fn live_worker(mode: Mode) -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: 4,
        max_drain_time: Duration::from_secs(5),
    };
    Worker::new(format!("gen-{}", mode.text()))
        .isolated(IsolatedProcesses::new(3))
        .shared_async(SharedAsyncProcesses::new(spec).database_step_connections(2))
        .shared_thread(SharedThreadProcesses::new(spec).database_step_connections(2))
        .workflows(
            WorkflowPolicy::new(3)
                .wake_up_time_limit(palette::body_timeout() + Duration::from_secs(60)),
        )
        .claim_lease(Duration::from_secs(3))
        .beat_interval(Duration::from_secs(1))
        .self_stop_after(Duration::from_secs(3))
        .liveness_margin(Duration::from_secs(1))
        .shutdown_wait_limit(Duration::from_secs(10))
}

#[tokio::main]
async fn main() -> ExitCode {
    let mode = match std::env::var("PERENNIAL_GEN_MODE") {
        Ok(text) => match text.as_str() {
            "isolated" => Mode::Isolated,
            "shared_async" => Mode::SharedAsync,
            "shared_thread" => Mode::SharedThread,
            "mixed" => Mode::Mixed,
            other => {
                eprintln!("generated-worker: unknown PERENNIAL_GEN_MODE {other}");
                return ExitCode::from(EXIT_USAGE);
            }
        },
        Err(_) => {
            eprintln!("generated-worker: PERENNIAL_GEN_MODE is not set");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("generated-worker: DATABASE_URL is not set");
        return ExitCode::from(EXIT_USAGE);
    };
    let ops = palette::ops(mode);
    let definitions = (ops.definitions)();
    let config = Config::new(Database::new(url)).worker(live_worker(mode));
    let client = match Client::create(definitions, config) {
        Ok(client) => client,
        Err(invalid) => {
            eprintln!("generated-worker: invalid config: {:?}", invalid);
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let served = client.serve().await;
    client.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(EXIT_STOPPED)
        }
        Err(reason) => {
            eprintln!("generated-worker: not served: {reason:?}");
            ExitCode::from(EXIT_FAILED)
        }
    }
}
