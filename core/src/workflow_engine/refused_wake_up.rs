//! The count of the begins of a wake-up that the database refuses.
//!
//! A refused begin writes nothing, so the run keeps no wake-up record of it. The entry of
//! the run in the wake-up queue counts it (`refused_begins`), and a begin starts the count
//! at 0 again. At the crash limit the run is quarantined with the refusal, as after as
//! many wake-ups in a row whose statements the database refused
//! ([`crate::workflow_engine::engine_failure`]).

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
use crate::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};
use crate::workflow_engine::quarantine::{
    quarantine_unbegun_run_in, QuarantineDetail, QuarantineWrite, WakeUpFence,
};
use crate::workflow_engine::wake_up::give_back_unbegun_wake_up_in;

static COUNT_REFUSED_WAKE_UP: TypedStatement = TypedStatement::new(
    "wake_up_count_refused_begin",
    "SELECT horsies.horsies_count_refused_wake_up($1, $2, $3, $4, $5) AS refused_begins",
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
pub(crate) enum CountedRefusal {
    /// `refused` begins in a row were refused, fewer than the crash limit: the entry
    /// waits again.
    WaitsAgain { refused: i16 },
    /// The count reached the crash limit: the answer of the quarantine. The entry is gone,
    /// or it waits again.
    AtTheLimit(QuarantineWrite),
    /// The worker does not hold the claim any more, or the run is gone. Nothing was
    /// written.
    LostClaim,
}

/// Counts the refused begin of `claimed`, which `worker_id` holds, for the cause
/// `detail`, in one transaction: the run is quarantined with `detail` at `crash_limit`
/// refused begins in a row; below it the entry waits again, due `due_after` from now.
///
/// Errors: a statement or the commit failed. After a failed statement nothing is written,
/// and the worker still holds the claim. The cause of the refusal can refuse the
/// quarantine too.
pub(crate) async fn count_refused_wake_up(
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
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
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
    let refused: Option<i16> = column(&row, &COUNT_REFUSED_WAKE_UP, "refused_begins")?;
    let run = claimed.workflow_run_id;
    let fence = WakeUpFence {
        worker_id,
        claim_generation: claimed.claim_generation,
    };
    let settled = match refused {
        None => CountedRefusal::LostClaim,
        Some(refused) if refused < crash_limit => {
            let _released =
                give_back_unbegun_wake_up_in(&mut tx, log, run, fence, due_after, deadline).await?;
            CountedRefusal::WaitsAgain { refused }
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
