//! Scenario OBS-01: the worker app of the CMP-01 program (the shared async plan) with two notice handlers.
//!
//! The first handler panics on every event; the second appends one line for each event it receives to the file that
//! the environment variable `PERENNIAL_E2E_OBS01_NOTICES` names: the event type and the run id when the event has one.
//! The failing handler is registered first, so that a handler that fails sits in front of the one that records.

use std::io::Write;

use perennial::{Client, Definitions, FeedEvent, Worker};

use crate::flt_helpers::mixed_worker_seats;
use crate::obs_ver_helpers::{feed_event_run_text, feed_event_type_name};
use crate::selection::Mode;

pub const NOTICES_VARIABLE: &str = "PERENNIAL_E2E_OBS01_NOTICES";
pub const RAISED_TEXT: &str = "the notice handler that raises";
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

pub fn event_type_name(event: &FeedEvent) -> &'static str {
    feed_event_type_name(event)
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => {
            crate::programs::fulfilment::definitions(crate::programs::fulfilment::Plan::SharedAsync)
        }
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-01 runs the shared async plan (shared_async only)")
        }
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => {
            mixed_worker_seats("obs01", ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS)
        }
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-01 runs the shared async plan (shared_async only)")
        }
    }
}

/// Register the two notice handlers on a worker client: the raising handler first, then the recording handler.
pub fn register_notice_handlers(client: &Client) {
    client.ops().on_notice(|_event| {
        panic!("{}", RAISED_TEXT);
    });
    client.ops().on_notice(|event| {
        let path = match std::env::var(NOTICES_VARIABLE) {
            Ok(path) if !path.is_empty() => path,
            Ok(_) | Err(_) => panic!("{} is not set in this process", NOTICES_VARIABLE),
        };
        let run = feed_event_run_text(event).unwrap_or_else(|| "-".to_owned());
        let line = format!("{} {run}\n", event_type_name(event));
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap_or_else(|error| panic!("open notices {path}: {error}"));
        file.write_all(line.as_bytes())
            .unwrap_or_else(|error| panic!("write notices {path}: {error}"));
    });
}
