//! The operations `StartWorkflow` and `StartWorkflowBatch` on the client's
//! own pool.
//!
//! A value holds the prepared start (validated, value-codec encoded, with its
//! pre-assigned run id) and the record that repairs a lost reply. Neither
//! operation checks the guards of the client or the `SendsAndStarts` rule: the
//! client does, before dispatch.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::repeat::{repeat_workflow_start, repeat_workflow_start_batch};
use crate::client::Connected;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::workflow_start::answered::Answered;
use crate::operations::sends::workflow_start::lost::{batch_record, repeat_answer, start_record};
use crate::operations::{
    sealed, CallCopy, CallMode, CallName, CallSite, CoreOperation, LostCallRecord, LostReplyRepair,
    NoWaitOperation, OperationFuture, StatementAccess,
};
use crate::refusal::{Refusal, RefusalCode, RefusalOf, RunId, SubjectTarget, WorkflowRunId};
use crate::refusal_set;
use crate::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{
    start_workflow, start_workflow_batch, StartMode, StartWorkflowAnswer, StartWorkflowBatchAnswer,
};

/// A start of one root workflow run (v9: Python `app.start`, TypeScript
/// `app.start`, Rust `Client::start` and `Client::start_keyed`).
#[derive(Debug, Clone)]
pub struct StartWorkflow {
    prepared: PreparedWorkflowStart,
    record: LostCallRecord,
}

impl StartWorkflow {
    /// The start of `item`: its input validated and encoded, its run id
    /// assigned.
    ///
    /// Errors: the refusal that the call answers for an item that fails its
    /// boundary check. Pure: it reads no database.
    pub fn prepare(
        item: &WorkflowStartItem,
        config: &PrepareWorkflowStartConfig<'_>,
    ) -> Result<Self, Refusal> {
        let prepared = prepare_workflow_start(item, config).map_err(|error| {
            let site = prepare_site();
            refusal_at_prepare(
                CallName::Start,
                SubjectTarget::NoTarget,
                error.failure(&site),
                Self::REFUSALS,
            )
        })?;
        Self::of_prepared(prepared)
    }

    /// The start of a prepared start: the repeat of a lost call decodes its
    /// text into one.
    ///
    /// Errors: the invalid-call refusal for a start whose repair text is over
    /// its size bound.
    pub fn of_prepared(prepared: PreparedWorkflowStart) -> Result<Self, Refusal> {
        let target = run_target(&prepared);
        let record = start_record(&prepared).map_err(|failure| {
            refusal_at_prepare(CallName::Start, target, failure, Self::REFUSALS)
        })?;
        Ok(Self { prepared, record })
    }

    /// The prepared start.
    pub fn prepared(&self) -> &PreparedWorkflowStart {
        &self.prepared
    }
}

/// The site of a step that runs before any statement: nothing is written.
fn prepare_site() -> CallSite {
    CallSite {
        call: CallName::Start,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn run_target(prepared: &PreparedWorkflowStart) -> SubjectTarget {
    SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
        prepared.workflow_run_id,
    )))
}

impl sealed::Sealed for StartWorkflow {}

impl CoreOperation for StartWorkflow {
    const CALL: CallName = CallName::Start;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::KeyConflict,
            RefusalCode::RunLimitFull,
            RefusalCode::OutcomeUnknown,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = Answered<StartWorkflowAnswer>;

    fn target(&self) -> SubjectTarget {
        run_target(&self.prepared)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.record.clone())
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            let site = CallSite {
                call: Self::CALL,
                access: StatementAccess::Writes,
                lost_reply: LostReplyRepair::Repeat(self.record.clone()),
            };
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            let log = on.statement_log();
            let drain = NoticeDrain::Pump(&pools);
            match mode.copy {
                CallCopy::First => {
                    start_workflow(pools.main(), log, drain, &self.prepared, StartMode::Fresh)
                        .await
                        .map(Answered::first_copy)
                        .map_err(|error| error.failure(&site))
                }
                CallCopy::Repeat => {
                    let outcome = repeat_workflow_start(pools.main(), log, drain, &self.prepared)
                        .await
                        .map_err(|error| error.failure(&site))?;
                    let (answer, committed) = repeat_answer(outcome, &self.record)?;
                    Ok(Answered::repeated(answer, committed))
                }
            }
        })
    }
}

/// The start of a workflow run from an attempt or an inline step: it waits
/// for nothing.
impl NoWaitOperation for StartWorkflow {
    fn relay_form(&self) -> crate::operations::RelayForm<Self::Answer> {
        crate::operations::RelayForm::BuiltFromRequest
    }
}

/// A start of 1 to 1,000 root workflow runs, all or none (v9: `app.start_batch`).
#[derive(Debug, Clone)]
pub struct StartWorkflowBatch {
    prepared: PreparedWorkflowStartBatch,
    record: LostCallRecord,
}

impl StartWorkflowBatch {
    /// The start batch of `batch`.
    ///
    /// Errors: the refusal that the call answers for a batch that fails its
    /// boundary check. Pure: it reads no database.
    pub fn prepare(
        batch: &WorkflowStartBatch,
        config: &PrepareWorkflowStartConfig<'_>,
    ) -> Result<Self, Refusal> {
        let prepared = prepare_workflow_start_batch(batch, config).map_err(|error| {
            let site = CallSite {
                call: CallName::StartBatch,
                ..prepare_site()
            };
            refusal_at_prepare(
                CallName::StartBatch,
                SubjectTarget::NoTarget,
                error.failure(&site),
                Self::REFUSALS,
            )
        })?;
        Self::of_prepared(prepared)
    }

    /// The start batch of a prepared batch.
    ///
    /// Errors: the invalid-call refusal for a batch whose repair text is over
    /// its size bound.
    pub fn of_prepared(prepared: PreparedWorkflowStartBatch) -> Result<Self, Refusal> {
        let record = batch_record(&prepared).map_err(|failure| {
            refusal_at_prepare(
                CallName::StartBatch,
                SubjectTarget::NoTarget,
                failure,
                Self::REFUSALS,
            )
        })?;
        Ok(Self { prepared, record })
    }

    /// The prepared batch.
    pub fn prepared(&self) -> &PreparedWorkflowStartBatch {
        &self.prepared
    }
}

impl sealed::Sealed for StartWorkflowBatch {}

impl CoreOperation for StartWorkflowBatch {
    const CALL: CallName = CallName::StartBatch;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::BatchItemRefused,
            RefusalCode::BatchItemRunLimitFull,
            RefusalCode::OutcomeUnknown,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = Answered<StartWorkflowBatchAnswer>;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.record.clone())
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        Box::pin(async move {
            let site = CallSite {
                call: Self::CALL,
                access: StatementAccess::Writes,
                lost_reply: LostReplyRepair::Repeat(self.record.clone()),
            };
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            let log = on.statement_log();
            let drain = NoticeDrain::Pump(&pools);
            match mode.copy {
                CallCopy::First => {
                    start_workflow_batch(pools.main(), log, drain, &self.prepared, StartMode::Fresh)
                        .await
                        .map(Answered::first_copy)
                        .map_err(|error| error.failure(&site))
                }
                CallCopy::Repeat => {
                    let outcome =
                        repeat_workflow_start_batch(pools.main(), log, drain, &self.prepared)
                            .await
                            .map_err(|error| error.failure(&site))?;
                    let (answer, committed) = repeat_answer(outcome, &self.record)?;
                    Ok(Answered::repeated(answer, committed))
                }
            }
        })
    }
}
