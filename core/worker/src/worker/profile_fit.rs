//! The fit of the worker's profile at boot: three logs that refuse nothing.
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
//! - Isolated retries, before the database start: the tasks whose retry can
//!   need an isolated child, when the profile starts none. The worker starts one
//!   on demand in the place of a shared seat, and the log says so.
//!
//! The worker builder calls them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::worker::config::ServedQueues;
use crate::worker::connection_fit::{
    boot_connection_fit_on, boot_connection_log, log_boot_connection_fit, BootConnectionLog,
    WorkerWorkloadKind,
};
use crate::worker::memory_fit::{
    boot_memory_log, log_boot_memory_fit, read_boot_memory_fit, BootMemoryLog,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::config::worker_profile::{quoted_profile_name, SelectedProfile};
use perennial_core_model::core::config::PostgresConfig;
use perennial_core_model::core::declarations::TaskDeclaration;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::retry::{stored_retry_of, StoredRetry};
use perennial_core_store::broker::core_rows::StatementLog;

/// The codes of an attempt on a shared seat whose retry runs in an isolated
/// child only: the attempt, or a neighbour of it, harmed the shared child
/// ([`perennial_core_model::core::lifecycle::attempt::decide_solo_probation`]).
const ISOLATED_RETRY_CODES: [BuiltInCode; 4] = [
    BuiltInCode::TaskStuck,
    BuiltInCode::TaskStuckAfterReturn,
    BuiltInCode::TaskBlockedEventLoop,
    BuiltInCode::AttemptLostWithSharedChildProcess,
];
/// How many task names the log line lists.
const TASK_NAMES_LISTED: usize = 3;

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

/// The names of the shared tasks on a queue of `served` whose retry policy
/// names a code of [`ISOLATED_RETRY_CODES`]. Pure.
fn tasks_with_isolated_retries<'a>(
    served: &ServedQueues,
    tasks: &'a [TaskDeclaration],
) -> Vec<&'a str> {
    let is_served = |name: &str| served.queues().iter().any(|queue| queue.name() == name);
    tasks
        .iter()
        .filter(|task| match (task.queue_name(), task.execution_mode()) {
            (Some(queue), Some(ExecutionMode::SharedAsync | ExecutionMode::SharedThread)) => {
                is_served(queue)
            }
            (_, Some(ExecutionMode::Isolated) | None)
            | (None, Some(ExecutionMode::SharedAsync | ExecutionMode::SharedThread)) => false,
        })
        .filter(|task| match stored_retry_of(&task.options.encoded) {
            StoredRetry::Policy(rule) => ISOLATED_RETRY_CODES
                .iter()
                .any(|code| rule.names_code(code.as_str())),
            StoredRetry::NoPolicy | StoredRetry::Invalid { .. } => false,
        })
        .map(|task| task.name.as_str())
        .collect()
}

/// Logs a warning when `selected` starts no isolated child and a task that it
/// serves can need one for a retry: the worker then starts one isolated child on
/// demand, which takes the place of a shared seat and runs one such retry at a
/// time ([`crate::worker::executor::slots::on_demand`]). Never refuses. Returns
/// the line that it logged.
pub(crate) fn log_isolated_retries_at_boot(
    selected: &SelectedProfile,
    served: &ServedQueues,
    tasks: &[TaskDeclaration],
) -> Option<String> {
    if selected.profile.isolated.child_count() > 0 {
        return None;
    }
    let names = tasks_with_isolated_retries(served, tasks);
    if names.is_empty() {
        return None;
    }
    let listed = names[..names.len().min(TASK_NAMES_LISTED)].join(", ");
    let more = match names.len().saturating_sub(TASK_NAMES_LISTED) {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    let codes = ISOLATED_RETRY_CODES.map(BuiltInCode::as_str).join(", ");
    let line = format!(
        "Worker profile {}: no isolated child process. The retry of an attempt that ended with \
         one of {codes} runs in an isolated child process only: this worker starts one on \
         demand, in the place of a shared seat, and it runs one such retry at a time. Tasks with \
         such a retry: {listed}{more}",
        quoted_profile_name(&selected.name)
    );
    tracing::warn!("{line}");
    Some(line)
}

/// Reads the server connection limit on `main`, the main pool of the
/// connected worker process ([`perennial_core_store::broker::connect::ProcessConnection`]),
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
