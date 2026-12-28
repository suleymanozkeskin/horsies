//! Registry and client builder of keyed send and wait.

use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, SharedAsyncProcesses, SharedProcessSpec, Worker,
};

use crate::keyed_send::tasks::GenerateReport;

pub fn exit_with(message: String) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<GenerateReport>()
}

pub fn worker() -> Worker {
    let processes = SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process: 16,
        max_drain_time: Duration::from_secs(30),
    });
    Worker::new("reports-worker").shared_async(processes)
}

pub fn build_app() -> Client {
    let url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) => exit_with("DATABASE_URL is not set".to_string()),
    };
    let database = Database::new(url);
    let config = Config::new(database).worker(worker());
    match Client::create(definitions(), config) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!("invalid Perennial config: {:?}", invalid.problems)),
    }
}
