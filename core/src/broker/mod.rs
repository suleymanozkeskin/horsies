#![cfg_attr(test, allow(clippy::unwrap_used))]

// Deferred to task-path phase
// pub mod attempt_writes;
// pub mod claims;
// Deferred to observability phase
// pub mod class_coverage;
// #[cfg(test)]
// mod class_coverage_read_tests;
// pub mod class_coverage_reads;
pub mod client_family;
pub mod core_rows;
// Deferred to task-path phase
// #[cfg(test)]
// mod enqueue_identity_ports;
// pub(crate) mod enqueue_task;
pub mod error;
// Deferred to task-path phase
// pub mod expiry_and_orphans;
// Deferred to observability phase
// pub mod health;
// Deferred to task-path phase
// pub(crate) mod history_reads;
pub mod installation;
// Deferred to task-path phase
// mod lifecycle_operations;
// #[cfg(test)]
// pub(crate) mod lifecycle_tests;
pub mod listener;
// Deferred to schema-install phase; proof tokens and refusal types stay active.
pub mod migrations {
    pub(crate) mod proof;
    mod schema_refusal;
    pub use schema_refusal::SchemaRefusal;
}
// Deferred to observability phase
// #[cfg(test)]
// mod monitoring_schema_tests;
// #[cfg(test)]
// pub(crate) mod monitoring_test_database;
pub(crate) mod owed_notices;
// Deferred to schema-install phase
// pub mod partition_maintenance;
// Deferred to task-path phase
// #[cfg(test)]
// mod pgbouncer_contract_tests;
pub mod pools;
// Deferred to task-path phase
// pub mod postgres;
pub mod process_listener;
pub(crate) mod release_line;
pub mod result_types;
pub mod row;
// Deferred to task-path phase
// #[cfg(test)]
// mod send_path_tests;
// #[cfg(test)]
// mod session_url_tests;
// #[cfg(test)]
// mod start_deadline_tests;
// pub mod terminalization;
// #[cfg(test)]
// pub(crate) mod terminalization_matrix;
pub mod wait_limit;
// Deferred to observability phase
// #[cfg(test)]
// mod worker_state_read_tests;
// Deferred to workflow-engine phase
// mod workflow_operations;
// mod workflow_reads;
// pub mod workflow_start;

pub use core_rows::RowDecodeError;
pub use error::{is_retryable_statement_failure, BrokerError, EnqueueRefusal, EnqueueRefusalCause};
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
