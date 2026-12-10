#![cfg_attr(test, allow(clippy::unwrap_used))]

pub mod attempt_writes;
pub mod claims;
pub mod class_coverage;
#[cfg(test)]
mod class_coverage_read_tests;
pub mod class_coverage_reads;
pub mod client_family;
pub mod connect;
pub mod core_rows;
#[cfg(test)]
mod end_kind_tests;
// Deferred to task-path phase
// #[cfg(test)]
// mod enqueue_identity_ports;
pub mod enqueue_task;
pub mod error;
pub mod expiry_and_orphans;
#[cfg(test)]
mod first_send_race_tests;
// Deferred to observability phase
// pub mod health;
pub mod history_reads;
pub mod installation;
pub mod lifecycle_operations;
// Deferred to task-path phase
// #[cfg(test)]
// pub(crate) mod lifecycle_tests;
pub mod migrations;
// Deferred to observability phase
// #[cfg(test)]
// mod monitoring_schema_tests;
// #[cfg(test)]
// pub(crate) mod monitoring_test_database;
pub mod outbox;
pub mod output_chunks;
pub(crate) mod owed_notices;
pub mod partition_maintenance;
#[cfg(test)]
mod pgbouncer_contract_tests;
pub mod pools;
// Deferred to task-path phase
// pub mod postgres;
pub mod process_listener;
pub mod published_values;
pub mod queue_pauses;
pub mod registries;
pub(crate) mod release_line;
pub mod repeat;
pub mod result_types;
pub mod row;
pub mod run_limits;
pub mod schedules;
#[cfg(test)]
mod send_failure_tests;
// Deferred to task-path phase
// #[cfg(test)]
// mod send_path_tests;
#[cfg(test)]
mod session_url_tests;
// Deferred to task-path phase
// #[cfg(test)]
// mod start_deadline_tests;
#[cfg(test)]
mod task_contract_tests;
pub mod task_run_cancel;
pub mod task_waits;
pub mod terminalization;
// Deferred to task-path phase
// #[cfg(test)]
// pub(crate) mod terminalization_matrix;
pub mod wait_limit;
// Deferred to observability phase
// #[cfg(test)]
// mod worker_state_read_tests;
pub mod workflow_operations;
pub mod workflow_reads;
pub mod workflow_start;
#[cfg(test)]
mod workflow_start_bounds_tests;
pub mod workflow_waits;

pub use core_rows::RowDecodeError;
pub use error::{is_retryable_statement_failure, BrokerError, EnqueueRefusal, EnqueueRefusalCause};
pub use migrations::{expected_schema_version, MIGRATIONS_TABLE};
pub use pools::{PoolProfile, PoolSettingsError};
pub use process_listener::{
    CheckInterruption, ListenError, ListenerPlanError, SessionCheckFailure,
};
pub use result_types::{
    BrokerCheckCause, BrokerOperationSource, BrokerRefusalCause, DatabaseErrorCode,
    DatabaseOperationError, DatabaseOperationFailedCode, DatabaseResult, RawResultRecord,
    StoredEnvelopeRefused, StoredEnvelopeText, WorkerPingStep,
};
pub use row::heartbeat::HeartbeatRow;
pub use row::task::{ExpiredTaskRow, StaleTaskRow, TaskAttemptRow, TaskInfoRow};
pub use row::workflow::{WorkflowRow, WorkflowTaskRow};
