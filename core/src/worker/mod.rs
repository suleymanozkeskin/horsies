#![cfg_attr(test, allow(clippy::unwrap_used))]

// Deferred to task-path phase
// pub mod backoff;
// pub mod cancel_router;
// pub mod children;
// pub mod claim_pass;
// pub(crate) mod claim_skips;
// mod class_coverage_log;
// pub mod cli;
// pub mod config;
// pub mod connection_fit;
// pub(crate) mod end_write_span;
// pub mod error;
pub mod executor;
// Deferred to task-path phase
// pub mod finalize_batch;
// pub mod from_manifest;
// pub(crate) mod held_ends;
// pub mod liveness;
// pub mod memory_fit;
// Deferred to observability phase
// pub(crate) mod metrics_endpoint;
// #[cfg(feature = "metrics-endpoint")]
// pub(crate) mod probes;
// Deferred to task-path phase
// pub mod profile_fit;
// pub(crate) mod reconnect_flush;
// pub mod recovery;
pub mod retry;
// Deferred to task-path phase
// pub mod run_end;
// pub mod runner_beats;
// pub mod scheduler;
// pub(crate) mod stop_bounds;
// mod supervision;
// mod thread_dispatch;
// pub mod worker;
// Deferred to observability phase
// pub mod worker_state;

// Deferred to task-path phase
// pub use error::WorkerError;
