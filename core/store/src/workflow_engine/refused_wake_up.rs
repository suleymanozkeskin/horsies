//! The count of the wake-ups whose begin the database refuses.
//!
//! A run has one count of failed wake-ups, `wake_up_crash_count` of its row. A refused begin
//! raises it as a begun wake-up does that ends because the database refused a statement
//! ([`perennial_core_durable::durable::engine_failure`]). The wake-up never began, so it has no
//! wake-up record, and the run keeps its route. At the crash limit the run is quarantined
//! with the refusal in place of the count.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::claims::ClaimedWakeUp;
use crate::broker::core_rows::{checkout_batch, column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::quarantine::{
    quarantine_unbegun_run_in, QuarantineDetail, QuarantineWrite,
};
use crate::workflow_engine::unbegun_wake_up::give_back_unbegun_wake_up_in;
use perennial_core_db::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};
use perennial_core_model::core::wake_up_fence::WakeUpFence;

static COUNT_REFUSED_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_count_refused_begin",
    "SELECT perennial.perennial_count_refused_wake_up($1, $2, $3, $4, $5) AS crash_count",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
    ],
);

/// What the count of a refused begin did, committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CountedRefusal {
    /// The run has `failed_wake_ups` in a row with this one, fewer than the crash limit:
    /// the entry waits again.
    WaitsAgain { failed_wake_ups: i32 },
    /// The count reached the crash limit: the answer of the quarantine. The entry is gone,
    /// or it waits again.
    AtTheLimit(QuarantineWrite),
    /// The worker does not hold the claim any more, or the run is gone. Nothing was
    /// written.
    LostClaim,
}

/// Counts the refused begin of `claimed`, which `worker_id` holds, for the cause
/// `detail`, in one transaction. When it brings the crash count of the run to
/// `crash_limit`, the run is quarantined with `detail` and the count is not written. Below
/// the limit the count is written and the entry waits again, due `due_after` from now.
///
/// Errors: a statement or the commit failed. After a failed statement nothing is written,
/// and the worker still holds the claim. The cause of the refusal can refuse the
/// quarantine too.
pub async fn count_refused_wake_up(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    claimed: &ClaimedWakeUp,
    detail: &QuarantineDetail,
    crash_limit: i16,
    due_after: Duration,
) -> Result<CountedRefusal, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &COUNT_REFUSED_WAKE_UP, deadline).await?;
    // Both ways return the permits of the claim, as the last locks of the transaction.
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let count = COUNT_REFUSED_WAKE_UP
        .bind()
        .value(&claimed.workflow_run_id)
        .value(&claimed.retention_class_id)
        .value(&worker_id)
        .value(&claimed.claim_generation)
        .value(&crash_limit)
        .finish();
    let row = one_row(
        query_in(&mut tx, log, &count, deadline).await?,
        &COUNT_REFUSED_WAKE_UP,
    )?;
    let crash_count: Option<i32> = column(&row, &COUNT_REFUSED_WAKE_UP, "crash_count")?;
    let run = claimed.workflow_run_id;
    let fence = WakeUpFence {
        worker_id,
        claim_generation: claimed.claim_generation,
    };
    let settled = match crash_count {
        None => CountedRefusal::LostClaim,
        Some(failed_wake_ups) if failed_wake_ups < i32::from(crash_limit) => {
            let _released =
                give_back_unbegun_wake_up_in(&mut tx, log, run, fence, due_after, deadline).await?;
            CountedRefusal::WaitsAgain { failed_wake_ups }
        }
        Some(_at_the_limit) => {
            let location = WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: claimed.retention_class_id,
            };
            let written =
                quarantine_unbegun_run_in(&mut tx, log, location, detail, deadline).await?;
            match written {
                // The quarantine deleted the entry, or gave it back for the deadline.
                QuarantineWrite::Quarantined(_) => {}
                // It wrote nothing: the entry is still claimed, with its permits.
                QuarantineWrite::AlreadyQuarantined(_)
                | QuarantineWrite::AlreadyEnded(_)
                | QuarantineWrite::StateKept(_)
                | QuarantineWrite::LostClaim
                | QuarantineWrite::RunAbsent => {
                    let _released =
                        give_back_unbegun_wake_up_in(&mut tx, log, run, fence, due_after, deadline)
                            .await?;
                }
            }
            CountedRefusal::AtTheLimit(written)
        }
    };
    tx.commit(deadline).await?;
    Ok(settled)
}
