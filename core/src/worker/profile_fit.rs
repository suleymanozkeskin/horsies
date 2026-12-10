//! The fit of the worker's profile at boot: two logs that refuse nothing.
//! The worker starts in every case; a deployment can move between machine
//! sizes and servers.
//!
//! - Memory ([`crate::worker::memory_fit`]), before the database start: the
//!   sum of the per-child memory limits against the container limit or the
//!   host RAM.
//! - Connections ([`crate::worker::connection_fit`]), after the database
//!   start (the schema step) and before any child starts: the connections
//!   of one worker of the profile, for what its children serve, against the
//!   usable slots of the server. Nothing is read through a transaction
//!   pooler.
//!
//! The worker builder calls them in this order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::core::config::worker_profile::SelectedProfile;
use crate::core::config::PostgresConfig;
use crate::db::CorePool;
use crate::worker::connection_fit::{
    boot_connection_fit_on, boot_connection_log, log_boot_connection_fit, BootConnectionLog,
    WorkerWorkloadKind,
};
use crate::worker::memory_fit::{
    boot_memory_log, log_boot_memory_fit, read_boot_memory_fit, BootMemoryLog,
};

#[cfg(test)]
mod tests;

/// Reads the memory fit of `selected` and logs it. Reads two or three
/// small files; writes nothing; never refuses. Returns the records it
/// logged.
pub(crate) fn log_memory_fit_at_boot(selected: &SelectedProfile) -> Vec<BootMemoryLog> {
    let records = boot_memory_log(&selected.name, &read_boot_memory_fit(&selected.profile));
    log_boot_memory_fit(&records);
    records
}

/// Reads the server connection limit on `main`, the main pool of the
/// connected worker process ([`crate::broker::connect::ProcessConnection`]),
/// compares one worker of `selected` that serves `workload` with it, and
/// logs the result. With `config.pgbouncer_transaction_mode` nothing is
/// read. Writes nothing; never refuses: an unreadable limit is a warning.
/// Returns the record it logged.
pub(crate) async fn log_connection_fit_at_boot(
    selected: &SelectedProfile,
    workload: WorkerWorkloadKind,
    config: &PostgresConfig,
    main: &CorePool,
    log: StatementLog,
) -> BootConnectionLog {
    let fit = boot_connection_fit_on(&selected.profile, workload, config, main, log).await;
    let record = boot_connection_log(&selected.name, &fit);
    log_boot_connection_fit(&record);
    record
}
