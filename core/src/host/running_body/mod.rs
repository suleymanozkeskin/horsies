//! The scope of a running body, without the process that runs it.
//!
//! - [`run_work`]: the work of one run, its cancel signal and its attempt facts.
//! - [`end_path`]: the latch at the return of a body, and the work after it.
//! - [`latch_watcher`]: what an isolated run tells when its body returned.
//! - [`host_seat`]: the seat of the host that a blocking body needs.
//! - [`wake_up_body_scope`]: the code of one wake-up and the work that it starts.
//! - [`wake_up_host`]: one turn of a wake-up, from its body to its last commit.
//! - [`wake_up_report`], [`reported_work`], [`bounded_values`]: the values that
//!   these give to the process that runs the body.

pub(crate) mod bounded_values;
pub(crate) mod end_path;
pub(crate) mod host_seat;
pub(crate) mod latch_watcher;
pub(crate) mod reported_work;
pub(crate) mod run_work;
pub(crate) mod wake_up_body_scope;
pub mod wake_up_host;
pub(crate) mod wake_up_report;
