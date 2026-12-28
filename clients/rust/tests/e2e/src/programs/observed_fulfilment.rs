//! Scenario OBS-03: the CMP-01 programme with OTLP trace export to a local collector stand-in.
//!
//! The worker reads its collector endpoint from `PERENNIAL_OTLP_ENDPOINT` and passes it in
//! `Telemetry::new().otlp_trace_endpoint(...)`. The shared async plan of the CMP-01 programme runs on one worker.

use perennial::{Config, Definitions, Telemetry, Worker};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::fulfilment;
use crate::selection::Mode;

pub const OTLP_ENDPOINT_VARIABLE: &str = "PERENNIAL_OTLP_ENDPOINT";
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => fulfilment::definitions(fulfilment::plan_of_mode(Mode::SharedAsync)),
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-03 runs the shared async plan (shared_async only)")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker_seats(
            "cmp01-observed-shared_async",
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-03 runs the shared async plan (shared_async only)")
        }
    }
}

/// The telemetry of the worker from `PERENNIAL_OTLP_ENDPOINT` (`None`: no trace export).
pub fn telemetry_from_environment() -> Telemetry {
    match std::env::var(OTLP_ENDPOINT_VARIABLE) {
        Ok(endpoint) if !endpoint.is_empty() => Telemetry::new().otlp_trace_endpoint(endpoint),
        Ok(_) | Err(_) => Telemetry::new(),
    }
}

/// Add the OTLP trace export to a config of the OBS-03 worker.
pub fn configure(config: Config) -> Config {
    config.telemetry(telemetry_from_environment())
}
