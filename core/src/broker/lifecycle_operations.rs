//! Task-run lifecycle operations against the 0.9.0 PostgreSQL schema.
//!
//! Provides:
//! - the cancel of a task run ([`cancel_task_run`], `broker::task_run_cancel`):
//!   an operator's, a durable function run's (recorded) or a task body's cancel
//!   with its scope, its command id probe and its operator command row;
//! - re-exports of unified end-batch, claim release/renewal, and background
//!   maintenance passes (`run_lease_expiry_pass`, `run_deadline_pass`,
//!   `run_arrival_pass`, `run_grow_pass`).

use std::sync::Arc;

use uuid::Uuid;

use crate::broker::claims::ReleaseAttemptOutcome;
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::db::CorePool;

pub use crate::broker::claims::{release_attempt, renew_attempt_leases};
pub use crate::broker::expiry_and_orphans::{
    run_arrival_pass, run_deadline_pass, run_grow_pass, run_lease_expiry_pass, ArrivalPassReport,
    DeadlinePassReport, GrowPassReport,
};
pub use crate::broker::task_run_cancel::{
    cancel_task_run, validate_task_run_cancel, CancelScope, CancelTaskRunCause, CancelTaskRunError,
    CancelTaskRunOutcome, TaskRunCancel, TaskRunCancelValidationError,
};
pub use crate::broker::terminalization::{
    end_task_run, end_task_run_batch, EndTaskRunBatchOutcome, EndTaskRunKind, EndTaskRunRetry,
};

/// Convenience helper for releasing a claimed attempt through [`release_attempt`].
pub async fn release_claimed(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    release_attempt(
        pool,
        log,
        task_run_id,
        worker_id,
        claim_generation,
        None,
        notice_pump,
    )
    .await
}
