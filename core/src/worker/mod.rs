#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod backoff;
pub mod cancel_router;
#[cfg(test)]
mod changed_mode_tests;
pub mod children;
#[cfg(test)]
mod claim_hold_tests;
pub mod claim_pass;
pub mod claim_release;
pub(crate) mod claim_skips;
pub mod config;
pub mod connection_fit;
pub(crate) mod death_notice;

pub mod end_write_span;
pub mod error;
pub mod executor;
pub mod finalize_batch;
pub mod from_manifest;
pub mod held_claims;
pub mod held_ends;
pub(crate) mod idle_timeout_at_start;
pub mod linger_wakes;
pub mod liveness;
mod locked_runs;
pub mod memory_fit;
pub(crate) mod metrics_endpoint;
pub mod own_stop;
pub mod probation;
#[cfg(feature = "metrics-endpoint")]
pub(crate) mod probes;
pub mod profile_fit;
pub(crate) mod reconnect_flush;
pub mod recovery;
pub mod relay;
#[cfg(test)]
mod repeat_fault_tests;
#[cfg(test)]
mod reply_fault_tests;

pub mod run_end;
pub mod runner_beats;
pub mod scheduler;

#[cfg(test)]
pub(crate) mod task_path_fault_tests;
mod thread_dispatch;
pub(crate) mod waiting_runs;
#[cfg(test)]
mod wake_up_fault_tests;
#[allow(clippy::module_inception)]
pub mod worker;

#[cfg(test)]
mod durable_tests;
#[cfg(test)]
mod operation_tests;
pub mod otlp;
pub mod start_refusals;
#[cfg(test)]
mod store_tests;
pub mod telemetry;

pub use error::WorkerError;
