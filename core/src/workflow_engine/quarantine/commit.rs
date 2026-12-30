//! The quarantine that is the last write of its transaction: written, committed, and
//! told to the notice pump by one function. Each engine that quarantines a run in a
//! transaction of its own ends that transaction here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::{
    quarantine_run_at_crash_limit_in, quarantine_run_in, QuarantineAtCrashLimit, QuarantineDetail,
    QuarantineRequest, QuarantineWrite,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::unbegun_wake_up::{BegunWakeUp, StepsRecorded};
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::wake_up_fence::WakeUpFence;

/// The quarantine of the run of a begun wake-up, as the last write of a transaction.
#[derive(Clone, Copy)]
pub(crate) struct LastWriteQuarantine<'a> {
    pub(crate) begun: &'a BegunWakeUp,
    pub(crate) detail: &'a QuarantineDetail,
    pub(crate) steps_recorded: StepsRecorded,
    /// The pump that sends the notices that the quarantine owes. `None`: the caller has
    /// none, and the notices wait for the next pass of a pump.
    pub(crate) notice_pump: Option<&'a Arc<OpenPools>>,
}

impl<'a> LastWriteQuarantine<'a> {
    /// The request of this quarantine, fenced by the claim of its wake-up. Pure.
    fn request(&self) -> QuarantineRequest<'a> {
        let begun = self.begun;
        QuarantineRequest {
            run: WorkflowRunLocation {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
            },
            detail: self.detail,
            fence: WakeUpFence {
                worker_id: begun.worker_id,
                claim_generation: begun.claim_generation,
            },
            steps_recorded: self.steps_recorded,
        }
    }
}

/// Writes `quarantine` in `tx` ([`quarantine_run_in`]), commits `tx`, and pokes the
/// notice pump.
///
/// Errors: a statement or the commit failed. After a failed statement nothing of `tx`
/// stays. After a failed commit the outcome can be unknown.
pub(crate) async fn commit_quarantine(
    mut tx: Transaction<'_>,
    log: StatementLog,
    quarantine: &LastWriteQuarantine<'_>,
    deadline: WorkDeadline,
) -> Result<QuarantineWrite, BrokerError> {
    let request = quarantine.request();
    let written = Box::pin(quarantine_run_in(&mut tx, log, &request, deadline)).await?;
    commit_and_tell(tx, quarantine, deadline).await?;
    Ok(written)
}

/// As [`commit_quarantine`], only when the wake-up brings the crash count of its run
/// to `crash_limit` ([`quarantine_run_at_crash_limit_in`]). Below the limit `tx` wrote
/// nothing, and it is committed to end it.
///
/// Errors: as [`commit_quarantine`].
pub(crate) async fn commit_quarantine_at_crash_limit(
    mut tx: Transaction<'_>,
    log: StatementLog,
    quarantine: &LastWriteQuarantine<'_>,
    crash_limit: i16,
    deadline: WorkDeadline,
) -> Result<QuarantineAtCrashLimit, BrokerError> {
    let request = quarantine.request();
    let decided = Box::pin(quarantine_run_at_crash_limit_in(
        &mut tx,
        log,
        &request,
        crash_limit,
        deadline,
    ))
    .await?;
    match decided {
        QuarantineAtCrashLimit::BelowTheLimit => tx.commit(deadline).await?,
        QuarantineAtCrashLimit::Reached(_) => commit_and_tell(tx, quarantine, deadline).await?,
    }
    Ok(decided)
}

/// Commits `tx`, which wrote `quarantine`, and pokes the notice pump.
///
/// Errors: the commit failed, and its outcome can be unknown.
async fn commit_and_tell(
    tx: Transaction<'_>,
    quarantine: &LastWriteQuarantine<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    tx.commit(deadline).await?;
    crash_site(CrashPoint::AfterQuarantineCommit);
    if let Some(open_pools) = quarantine.notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(())
}
