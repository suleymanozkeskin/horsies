#![cfg_attr(test, allow(clippy::unwrap_used))]

#[cfg(test)]
pub(crate) mod attempt_end_sql_tests;
pub mod attempt_writes;
pub mod caller_transaction;
pub mod claim_plan;
pub mod claims;
pub mod class_coverage;
#[cfg(test)]
mod class_coverage_read_tests;
pub mod class_coverage_reads;
pub mod client_family;
pub mod cluster_value_limit;
pub mod connect;
pub mod connect_inputs;
pub mod connected;
pub mod contract_breach;
pub mod core_rows;
pub mod doorbells;
pub mod enqueue_task;
pub mod error;
pub mod expiry_and_orphans;
pub(crate) mod failed_rows;
#[cfg(test)]
mod first_send_race_tests;
pub mod good_reads;
pub mod history_reads;
pub mod incident_suspects;
#[cfg(test)]
mod install_lock_tests;
pub mod installation;
pub mod migrations;
pub mod ops;
pub mod outbox;
pub mod output_chunks;
pub mod owed_notices;
pub mod partition_maintenance;
pub(crate) mod pass_scan;
pub mod paused_queue_timers;
#[cfg(any(test, feature = "test-support"))]
pub mod pgbouncer_contract_tests;
pub mod pools;
pub mod process_listener;
pub mod public_state;
pub mod published_values;
pub mod queue_pauses;
pub mod range_absence;
pub mod registries;
pub mod repeat;
pub mod repeat_signal;
pub mod result_types;
#[cfg(any(test, feature = "test-support"))]
pub mod round_trip_ceilings;
pub mod row;
pub mod run_counters;
pub mod run_limits;
pub mod schedules;
pub mod schema_admission;
#[cfg(test)]
mod send_failure_tests;
pub mod send_in_one_statement;
#[cfg(test)]
mod session_url_tests;
pub mod step_value_home;
#[cfg(any(test, feature = "test-support"))]
pub mod task_contract_tests;
pub mod task_placements;
pub mod task_run_cancel;
pub mod task_waits;
pub mod terminalization;
pub mod test_clock;
pub mod value_tree_root;
pub mod wait_limit;
pub mod wait_wakes;
pub mod waiting_sends;
pub mod wire_forms;
#[cfg(test)]
mod worker_manifest_tests;
pub mod worker_state;
#[cfg(test)]
mod worker_state_read_tests;
pub mod workflow_history;
pub mod workflow_operations;
pub mod workflow_reads;
pub mod workflow_start;
pub mod workflow_waits;

pub use error::{is_retryable_statement_failure, BrokerError};
use perennial_core_db::db::row_decode::RowDecodeError;
pub use pools::{PoolProfile, PoolSettingsError};
pub use process_listener::{
    CheckInterruption, ListenError, ListenerPlanError, SessionCheckFailure,
};
pub use result_types::{StoredEnvelopeRefused, StoredEnvelopeText};
pub use row::heartbeat::HeartbeatRow;
pub use row::task::TaskInfoRow;
