//! The metrics of Perennial, and the trace carrier of a send.
//!
//! - [`catalog`]: every metric once, as data: name, kind, unit, help text,
//!   labels.
//! - [`labels`]: the label names, and the closed value set of each label.
//! - [`declared`]: the label values that are names declared at start.
//! - [`registry`]: the series of each metric of a process, and their values.
//! - [`exposition`]: the Prometheus text of a registry.
//! - [`fleet`]: the gauges of the whole cluster, read from the database, for
//!   the web `/metrics`.
//! - [`listen`]: the `HOST:PORT` address of a metrics endpoint.
//! - [`logs`]: the `TEXT` and `JSON` log lines, their correlation fields, and
//!   the subscriber that writes them.
//! - `logged_step`: the step of a workflow run that a log record names.
//! - `endpoint` (feature `metrics-endpoint`): the HTTP server of a metrics
//!   endpoint.
//! - [`trace_carrier`]: the carrier that a client hands the core at a send,
//!   its bounds, and the text that a row stores.
//! - [`worker`]: the telemetry value of a worker parent: the metric handles
//!   of its lifecycle points, and the bounded queue of its events.
//! - [`worker_registry`]: the registry of a worker parent from the facts of
//!   its manifest.

pub mod catalog;
pub mod declared;
#[cfg(test)]
mod deploy_names_tests;
#[cfg(feature = "metrics-endpoint")]
pub mod endpoint;
pub mod exposition;
pub use crate::cluster_gauges::fleet;
pub(crate) mod hierarchy;
pub mod labels;
pub use perennial_core_model::core::listen_address as listen;

#[cfg(test)]
mod logged_step_tests;
pub mod logs;
#[cfg(test)]
mod logs_tests;
pub use crate::worker::otlp;
pub mod registry;
#[cfg(test)]
mod registry_tests;
#[cfg(test)]
mod span_tests;
pub use crate::worker::telemetry as worker;
pub use perennial_core_model::core::trace_carrier;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod log_buffer_in_tests;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod series_in_tests;
pub mod worker_registry;
