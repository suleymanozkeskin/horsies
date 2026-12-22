//! Scenario OBS-01 metrics: the CMP-01 shared async plan on a worker with a metrics endpoint.
//!
//! The worker reads the metrics port from `HORSIES_METRICS_PORT`. The test scrapes `/metrics` and compares the series
//! with the database history of one composed run.

use horsies::{Client, Config, Database, Definitions, InvalidConfig, Telemetry, Worker};

use crate::programs::fulfilment::{self, Plan};

pub const METRICS_PORT_VARIABLE: &str = "HORSIES_METRICS_PORT";
pub const PLAN: Plan = Plan::SharedAsync;

pub fn definitions() -> Definitions {
    fulfilment::definitions(PLAN)
}

pub fn worker() -> Worker {
    fulfilment::worker(PLAN)
}

pub fn client(url: &str, port: Option<u16>) -> Result<Client, InvalidConfig> {
    let telemetry = match port {
        Some(port) => Telemetry::new().metrics_port(port),
        None => Telemetry::new(),
    };
    Client::create(
        definitions(),
        Config::new(Database::new(url))
            .worker(worker())
            .telemetry(telemetry),
    )
}

pub fn port_from_environment() -> Option<u16> {
    match std::env::var(METRICS_PORT_VARIABLE) {
        Ok(text) if !text.is_empty() => Some(text.parse::<u16>().unwrap_or_else(|cause| {
            panic!("{METRICS_PORT_VARIABLE}={text:?} is not a port: {cause}")
        })),
        Ok(_) | Err(_) => None,
    }
}
