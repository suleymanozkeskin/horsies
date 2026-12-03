#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod backoff;
pub mod cancel_router;
pub mod children;
pub mod claim_pass;
pub(crate) mod claim_skips;
mod class_coverage_log;
pub mod cli;
pub mod config;
pub mod connection_fit;
pub(crate) mod end_write_span;
pub mod error;
pub mod execution;
pub mod executor;
pub mod finalize_batch;
pub mod from_manifest;
pub mod heartbeat;
pub(crate) mod held_ends;
pub mod liveness;
pub mod memory_fit;
pub(crate) mod metrics_endpoint;
pub(crate) mod name_waits;
#[cfg(feature = "metrics-endpoint")]
pub(crate) mod probes;
pub mod profile_fit;
pub mod queue_cap_hold;
pub(crate) mod reconnect_flush;
pub mod recovery;
pub mod retry;
pub mod run_end;
pub mod runner_beats;
pub mod scheduler;
pub(crate) mod stop_bounds;
mod supervision;
mod thread_dispatch;
pub(crate) mod unstarted_reclaim;
#[expect(
    clippy::module_inception,
    reason = "the worker loop is the `worker` of the worker module; a rename moves the file, \
              its test folder and every `worker::worker` path that source-reading tests check"
)]
pub mod worker;
pub mod worker_state;

pub use error::WorkerError;
