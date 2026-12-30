//! The operation `SignalWorkflow`: v9 `signal` on the client's own pool.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::record_lost_to_retention;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::convert::SignalWorkflowError;
use crate::operations::sends::signals::refused_run::read_refused_run_facts;
use crate::operations::{
    CallCopy, CallMode, CallName, CallSite, CoreOperation, LostCallKeying, LostCallRecord,
    LostCallText, LostReplyRepair, NoWaitOperation, OperationFuture, StatementAccess,
};
use crate::refusal_set;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    BoundedRunIds, CallField, Failure, Refusal, RefusalCode, RefusalKind, RegisteredName, RunId,
    SubjectTarget, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::repeat_signal::repeat_signal;
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use perennial_core_store::text_forms::signal::OutcomeUnknownSignal;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, PreparedSignal, SignalDedupOrigin, SignalRefusal, SignalSendAnswer,
    SignalSendError, SignalSendRequest, SignalSender,
};

/// One signal to one workflow run (v9 `signal`; Python `app.signal`,
/// TypeScript `app.signal`, Rust `Client::signal`).
///
/// The value holds the prepared signal (validated, with its digests and its
/// pre-assigned request id) and the record that repairs a lost reply.
#[derive(Debug, Clone)]
pub struct SignalWorkflow {
    prepared: PreparedSignal,
    lost_call: LostCallRecord,
}

impl SignalWorkflow {
    /// Validates `request` and builds the operation. Pure: no database, no
    /// codec.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse
    /// (`InvalidCall`), or whose text form does not fit its cap.
    pub(crate) fn prepare(request: SignalSendRequest) -> Result<Self, Refusal> {
        let target = WorkflowRunLocation {
            workflow_run_id: request.target.workflow_run_id,
            retention_class_id: request.target.retention_class_id,
        };
        let prepared = prepare_signal(request, SignalSender::Caller).map_err(|error| {
            let site = prepare_site();
            refusal_at_prepare(
                CallName::Signal,
                run_target(target),
                error.failure(&site),
                Self::REFUSALS,
            )
        })?;
        let lost_call = lost_call_of(&prepared).map_err(|failure| {
            refusal_at_prepare(
                CallName::Signal,
                run_target(target),
                failure,
                Self::REFUSALS,
            )
        })?;
        Ok(Self {
            prepared,
            lost_call,
        })
    }

    /// The signal of a prepared request: the repeat of a lost call decodes its
    /// text into one.
    ///
    /// Errors: the invalid-call refusal for a signal whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(prepared: PreparedSignal) -> Result<Self, Refusal> {
        let target = SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
            prepared.target().workflow_run_id,
        )));
        let lost_call = lost_call_of(&prepared).map_err(|failure| {
            refusal_at_prepare(CallName::Signal, target, failure, Self::REFUSALS)
        })?;
        Ok(Self {
            prepared,
            lost_call,
        })
    }

    /// The prepared signal.
    pub(crate) fn prepared(&self) -> &PreparedSignal {
        &self.prepared
    }

    /// The prepared signal, by value.
    pub(crate) fn into_prepared(self) -> PreparedSignal {
        self.prepared
    }
}

fn prepare_site() -> CallSite {
    CallSite {
        call: CallName::Signal,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn run_target(location: WorkflowRunLocation) -> SubjectTarget {
    SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
        location.workflow_run_id,
    )))
}

/// The record that repairs a lost reply of `prepared`: the call, no new run,
/// and the text form of the request.
pub(crate) fn lost_call_of(prepared: &PreparedSignal) -> Result<LostCallRecord, Failure> {
    let too_large = |detail: &str| {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextSizeOutOfRange,
                field: CallField::Payload,
            },
            detail,
        )
    };
    let text = OutcomeUnknownSignal {
        signal: prepared.clone(),
    }
    .to_text()
    .map_err(|error| too_large(&error.to_string()))?;
    let text = LostCallText::new(text).map_err(|error| too_large(&error.to_string()))?;
    let no_new_runs =
        BoundedRunIds::new(Vec::new()).map_err(|error| too_large(&error.to_string()))?;
    let keying = match prepared.dedup_origin() {
        SignalDedupOrigin::CallerKey => LostCallKeying::Keyed,
        SignalDedupOrigin::RequestId => LostCallKeying::Unkeyed,
    };
    Ok(LostCallRecord::new(
        CallName::Signal,
        no_new_runs,
        text,
        keying,
    ))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for SignalWorkflow {}

impl NoWaitOperation for SignalWorkflow {}

impl CoreOperation for SignalWorkflow {
    const CALL: CallName = CallName::Signal;

    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunDroppedOutsideRetention,
            RefusalCode::RunNotFoundMayStillCommit,
            RefusalCode::RunOfAnotherDefinition,
            RefusalCode::SignalRefusedWorkflowRunEnding,
            RefusalCode::RunAlreadyEnded,
            RefusalCode::SignalBufferFull,
            RefusalCode::SignalDedupKeyConflict,
            RefusalCode::OutcomeUnknown,
            RefusalCode::AttemptLostClaim,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];

    type Answer = SignalSendAnswer;

    fn target(&self) -> SubjectTarget {
        run_target(self.prepared.target())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.lost_call.clone())
    }

    fn is_write(&self) -> bool {
        true
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, SignalSendAnswer> {
        Box::pin(async move { self.apply_ref(on, mode).await })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SignalSendAnswer> {
        Box::pin(async move {
            send(&self.prepared, on, mode.copy).await.map_err(|error| {
                let site = CallSite {
                    call: CallName::Signal,
                    access: StatementAccess::Writes,
                    lost_reply: self.lost_reply(),
                };
                failure_of_copy(error, mode.copy, self.prepared.target(), &site)
            })
        })
    }
}

/// The failure of the copy `copy` of a signal to the run at `target` that
/// ended with `error`. Retention drops the signals of a run with the run: a
/// repeat to a dropped run cannot see whether the run took its first copy, so
/// the outcome of the first copy cannot be known. Pure.
fn failure_of_copy(
    error: SignalWorkflowError,
    copy: CallCopy,
    target: WorkflowRunLocation,
    site: &CallSite,
) -> Failure {
    match (copy, &error) {
        (
            CallCopy::Repeat,
            SignalWorkflowError::Send(SignalSendError::Absent(
                WorkflowAbsenceReason::RunDroppedByRetention,
            )),
        ) => record_lost_to_retention(
            Some(RunId::Workflow(WorkflowRunId::new(target.workflow_run_id))),
            "retention dropped the run and its signals, so the first call cannot be found",
        ),
        (
            CallCopy::Repeat,
            SignalWorkflowError::Send(SignalSendError::Absent(WorkflowAbsenceReason::RunDroppedOutsideRetention)),
        ) => record_lost_to_retention(
            Some(RunId::Workflow(WorkflowRunId::new(target.workflow_run_id))),
            "the partition of the run and its signals was dropped outside retention, so the first call \
             cannot be found",
        ),
        (CallCopy::First | CallCopy::Repeat, _) => error.failure(site),
    }
}

/// Sends the signal (a repeat finds its first copy), and reads the facts that
/// a refusal of the receiving run names.
async fn send(
    prepared: &PreparedSignal,
    on: &Connected,
    copy: CallCopy,
) -> Result<SignalSendAnswer, SignalWorkflowError> {
    let pools = on.open_pools().map_err(SignalWorkflowError::Pools)?;
    let log = on.statement_log();
    let codec = Some(on.codec().as_ref());
    let sent = match copy {
        CallCopy::First => {
            perennial_core_store::workflow_engine::signals::send_signal(
                pools.main(),
                log,
                Some(&pools),
                codec,
                prepared,
            )
            .await
        }
        CallCopy::Repeat => repeat_signal(pools.main(), log, Some(&pools), codec, prepared)
            .await
            .map(|repaired| repaired.answer),
    };
    match sent {
        Ok(answer) => Ok(answer),
        Err(SignalSendError::Refused(SignalRefusal::RunEnded { .. })) => {
            let facts = read_refused_run_facts(pools.main(), log, prepared.target())
                .await
                .map_err(SignalWorkflowError::RefusedRunUnread)?;
            match facts.run_end() {
                Some((end, ended_at)) => Err(SignalWorkflowError::RunEnded { end, ended_at }),
                None => Err(SignalWorkflowError::RunEndedButStoredNotEnded { state: facts.state }),
            }
        }
        Err(SignalSendError::Refused(SignalRefusal::RunOfAnotherDefinition { .. })) => {
            let facts = read_refused_run_facts(pools.main(), log, prepared.target())
                .await
                .map_err(SignalWorkflowError::RefusedRunUnread)?;
            let found = RegisteredName::new(facts.workflow_name)
                .map_err(|_| SignalWorkflowError::RunOfAnotherDefinitionNameInvalid)?;
            Err(SignalWorkflowError::RunOfAnotherDefinition { found })
        }
        Err(other) => Err(SignalWorkflowError::Send(other)),
    }
}
