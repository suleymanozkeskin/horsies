//! The worker of the ended-span test: serves on `DATABASE_URL` and exports spans to `OTLP_TRACE_ENDPOINT`. The child
//! processes of the worker start this binary again with arguments of their own, so both settings are environment
//! variables.

use std::process::ExitCode;

use perennial::Client;
use perennial_ended_spans_tests::{definitions, worker_config};

const EXIT_STOPPED: u8 = 0;
const EXIT_FAILED: u8 = 1;
const EXIT_USAGE: u8 = 2;

#[tokio::main]
async fn main() -> ExitCode {
    let (Ok(database_url), Ok(endpoint)) = (
        std::env::var("DATABASE_URL"),
        std::env::var("OTLP_TRACE_ENDPOINT"),
    ) else {
        eprintln!("DATABASE_URL and OTLP_TRACE_ENDPOINT must be set");
        return ExitCode::from(EXIT_USAGE);
    };
    let app = match Client::create(definitions(), worker_config(&database_url, &endpoint)) {
        Ok(app) => app,
        Err(invalid) => {
            eprintln!("invalid Perennial config: {:?}", invalid.problems);
            return ExitCode::from(EXIT_FAILED);
        }
    };
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(EXIT_STOPPED)
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(EXIT_FAILED)
        }
    }
}
