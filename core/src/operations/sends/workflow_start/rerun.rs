//! The operation `RerunWorkflowRun` on the client's own pool.
//!
//! The value holds the request of the rerun: its command id (the id of the new
//! run), its source, its reason, its key and its trace. The call reads the
//! source, decodes its input and starts the new run in one transaction. Its
//! repeat finds the stored command by the command id.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::workflow_start::answered::Answered;
use crate::operations::{
    CallCopy, CallMode, CallName, CallSite, CoreOperation, LostCallKeying, LostCallRecord,
    LostCallText, LostReplyRepair, OperationFuture, StatementAccess,
};
use crate::refusal_set;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::TextFormError;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    BoundedRunIds, CallField, Failure, Refusal, RefusalCode, RefusalKind, RunId, SubjectTarget,
    WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::history::rerun::{
    rerun_workflow_run, validate_rerun, RerunKey, WorkflowRerunAnswer, WorkflowRerunError,
    WorkflowRerunRefusal, WorkflowRerunRequest,
};
use perennial_core_store::text_forms::workflow_rerun::LostWorkflowRerun;
use perennial_core_store::workflow_engine::start_statement::{StartMode, StartWorkflowError};

/// A rerun of an ended workflow run that did not complete (v9: `app.rerun`
/// and `app.rerun_keyed` of a workflow run).
#[derive(Debug, Clone)]
pub struct RerunWorkflowRun {
    request: WorkflowRerunRequest,
    record: LostCallRecord,
    ids: MadeIds,
}

impl RerunWorkflowRun {
    /// The rerun of `request`.
    ///
    /// Errors: the refusal that the call answers for a request that fails its
    /// boundary check (a reason outside its bounds, a command id that is not a
    /// client UUIDv7). Pure: it reads no database.
    pub(crate) fn new(
        request: WorkflowRerunRequest,
        definition: WorkflowDefinition,
    ) -> Result<Self, Refusal> {
        let source_run = RunId::Workflow(WorkflowRunId::new(request.source.workflow_run_id));
        let refuse = |failure: Failure| {
            refusal_at_prepare(
                CallName::Rerun,
                SubjectTarget::Run(source_run),
                failure,
                Self::REFUSALS,
            )
        };
        validate_rerun(&request).map_err(|error| refuse(error.failure(&validation_site())))?;
        let record = lost_record(&request, definition).map_err(refuse)?;
        Ok(Self {
            request,
            record,
            ids: MadeIds::now(),
        })
    }

    /// The rerun of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }
}

fn validation_site() -> CallSite {
    CallSite {
        call: CallName::Rerun,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn text_failure(error: &TextFormError) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: error.invalid_call_code(),
            field: CallField::Reason,
        },
        &error.to_string(),
    )
}

fn size_failure(detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: InvalidCallCode::TextSizeOutOfRange,
            field: CallField::Reason,
        },
        detail,
    )
}

/// The record that repairs a lost rerun: its text and the id of its new run.
pub(crate) fn lost_record(
    request: &WorkflowRerunRequest,
    definition: WorkflowDefinition,
) -> Result<LostCallRecord, Failure> {
    let text = LostWorkflowRerun {
        request: request.clone(),
        definition,
    }
    .to_text()
    .map_err(|error| text_failure(&error))?;
    let text = LostCallText::new(text).map_err(|refused| size_failure(&refused.to_string()))?;
    let new_run = RunId::Workflow(WorkflowRunId::new(request.command_id));
    let ids =
        BoundedRunIds::new(vec![new_run]).map_err(|refused| size_failure(&refused.to_string()))?;
    let keying = match &request.key {
        RerunKey::Keyed(_) => LostCallKeying::Keyed,
        RerunKey::Unkeyed => LostCallKeying::Unkeyed,
    };
    Ok(LostCallRecord::new(CallName::Rerun, ids, text, keying))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RerunWorkflowRun {}

impl CoreOperation for RerunWorkflowRun {
    const CALL: CallName = CallName::Rerun;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::RerunRefusedSourceCompleted,
            RefusalCode::RerunRefusedSourceNotEnded,
            RefusalCode::RerunSourceIsChild,
            RefusalCode::KeyConflict,
            RefusalCode::RunLimitFull,
            RefusalCode::OutcomeUnknown,
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunDroppedOutsideRetention,
            RefusalCode::RunNotFoundMayStillCommit,
            RefusalCode::RunOfAnotherDefinition,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = Answered<WorkflowRerunAnswer>;

    /// The new run of the lost copy can hold the place of the run limit: its
    /// recorded command answers before the limit refuses the call.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
            self.request.source.workflow_run_id,
        )))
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
            let rerun = |mode: StartMode| {
                rerun_workflow_run(
                    pools.main(),
                    on.statement_log(),
                    Some(&pools),
                    Some(on.codec().as_ref()),
                    &self.request,
                    mode,
                )
            };
            let start_mode = match mode.copy {
                CallCopy::First => StartMode::Fresh,
                CallCopy::Repeat => StartMode::Repeat,
            };
            let answer = match rerun(start_mode).await {
                // The id of the new run is only old, because the call retried
                // for long: the rerun goes on with no test of the clock.
                Err(WorkflowRerunError::Start(StartWorkflowError::ClientClockSkewTooLarge {
                    id_time,
                    db_now,
                    ..
                })) if self.ids.are_only_old(id_time, db_now) => rerun(StartMode::Repeat).await,
                answered => answered,
            }
            .map_err(|error| failure_of_copy(error, mode.copy, &site))?;
            Ok(match mode.copy {
                CallCopy::First => Answered::first_copy(answer),
                CallCopy::Repeat => {
                    let committed = answer_was_committed_before(&answer);
                    Answered::repeated(answer, committed)
                }
            })
        })
    }
}

/// The failure of the copy `copy` of a rerun that ended with `error`. A
/// repeat looks for the command of its first copy before and after a closed id
/// range refuses it, and no copy can commit into a closed range: the refusal
/// proves that the first call did not commit. Pure.
fn failure_of_copy(error: WorkflowRerunError, copy: CallCopy, site: &CallSite) -> Failure {
    match (copy, error) {
        (
            CallCopy::Repeat,
            WorkflowRerunError::Refused(WorkflowRerunRefusal::IdRangeClosed { .. }),
        ) => Failure::refused(
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
            "the first call did not commit and the id window of its run is closed",
        ),
        (CallCopy::First | CallCopy::Repeat, error) => error.failure(site),
    }
}

/// Whether the answer of a repeat is the answer of a first call that had
/// committed: a repeat that finds the stored command answers
/// `AlreadyApplied`. A repeat that starts the run answers `Started`, and a
/// repeat that finds the run of its key answers `KeyReplayed`: a first copy
/// writes its command row also when it finds the run of its key, so a repeat
/// that reaches the key replay proves that the first call did not commit.
fn answer_was_committed_before(answer: &WorkflowRerunAnswer) -> bool {
    match answer {
        WorkflowRerunAnswer::AlreadyApplied { .. } => true,
        WorkflowRerunAnswer::Started { .. } | WorkflowRerunAnswer::KeyReplayed { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use perennial_core_store::broker::enqueue_task::ReplayedRunEnd;
    use perennial_core_store::workflow_engine::start_statement::StartLimitDisposition;

    #[test]
    fn a_repeat_that_reaches_the_key_replay_of_a_workflow_rerun_proves_the_first_call_did_not_commit(
    ) {
        let run = Uuid::from_u128(1);
        assert!(answer_was_committed_before(
            &WorkflowRerunAnswer::AlreadyApplied {
                workflow_run_id: run,
                replayed: true,
            }
        ));
        assert!(!answer_was_committed_before(
            &WorkflowRerunAnswer::KeyReplayed {
                workflow_run_id: run,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        ));
        assert!(!answer_was_committed_before(
            &WorkflowRerunAnswer::Started {
                workflow_run_id: run,
                rerun_root_workflow_run_id: run,
                due_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                limit: StartLimitDisposition::Unlimited,
            }
        ));
    }
}
