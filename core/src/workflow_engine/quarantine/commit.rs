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

use super::{quarantine_run_in, QuarantineDetail, QuarantineRequest, QuarantineWrite, WakeUpFence};
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::db::{Transaction, WorkDeadline};
use crate::test_runtime::{crash_site, CrashPoint};
use crate::workflow_engine::wake_up::{BegunWakeUp, StepsRecorded};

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
    let begun = quarantine.begun;
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        detail: quarantine.detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded: quarantine.steps_recorded,
    };
    let written = Box::pin(quarantine_run_in(&mut tx, log, &request, deadline)).await?;
    tx.commit(deadline).await?;
    crash_site(CrashPoint::AfterQuarantineCommit);
    if let Some(open_pools) = quarantine.notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(written)
}
