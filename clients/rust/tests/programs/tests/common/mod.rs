//! Helpers of the program tests: a scratch database per test, and a live worker of one program on it.

use std::error::Error;
use std::path::Path;

use perennial::{Client, Config, Database, Definitions};
use perennial_program_test_support::live::LiveApp;

pub type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// The worker binary of the standard programs.
const WORKER_BINARY: &str = env!("CARGO_BIN_EXE_program-worker");

/// Starts the worker of `program` on a new database, and waits until it is visible. `definitions` are the definitions
/// of the producer client of the test; they equal the definitions of the program.
pub async fn start_program(
    program: &str,
    label: &str,
    definitions: Definitions,
) -> TestResult<LiveApp> {
    let live = LiveApp::start(
        Path::new(WORKER_BINARY),
        &[("PERENNIAL_PROGRAM", program)],
        label,
        |url| Client::create(definitions, Config::new(Database::new(url))),
    )
    .await?;
    Ok(live)
}
