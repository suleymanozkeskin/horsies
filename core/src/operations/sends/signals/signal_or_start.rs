//! The operation `SignalOrStartWorkflow`: v9 `signal_or_start` on the client's
//! own pool.
//!
//! The call signals the open run of its key, or starts a run with the key and
//! the signal, in one transaction. v9: Python `app.signal_or_start`,
//! TypeScript `app.signalOrStart`, Rust `Client::signal_or_start`.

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
use crate::operations::sends::signals::signal_or_start_convert::SignalOrStartCallError;
use crate::operations::{
    CallCopy, CallMode, CallName, CallSite, CoreOperation, LostCallKeying, LostCallRecord,
    LostCallText, LostReplyRepair, NoWaitOperation, OperationFuture, StatementAccess,
};
use crate::refusal_set;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    BoundedRunIds, CallField, Failure, Refusal, RefusalCode, RefusalKind, RunId, SubjectTarget,
    WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::repeat_signal::repeat_signal_or_start;
use perennial_core_store::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal_or_start, signal_or_start, PreparedSignalOrStart, SignalDedupOrigin,
    SignalOrStartAnswer, SignalOrStartRequest, SignalSender,
};

/// One signal-or-start: a keyed start and a signal aimed at the new run.
///
/// The value holds the prepared call (validated, with its digests, its
/// pre-assigned new run id and its signal) and the record that repairs a lost
/// reply.
#[derive(Debug, Clone)]
pub struct SignalOrStartWorkflow {
    prepared: PreparedSignalOrStart,
    lost_call: LostCallRecord,
}

impl SignalOrStartWorkflow {
    /// Validates `request` and builds the operation. Pure: no database.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse
    /// (`InvalidCall`), or whose text form does not fit its cap.
    pub(crate) fn prepare(
        request: SignalOrStartRequest,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let target = new_run_target(request.start.workflow_run_id);
        let prepared = Self::prepared_of(request)?;
        let lost_call = lost_call_of(&prepared, form).map_err(|failure| {
            refusal_at_prepare(CallName::SignalOrStart, target, failure, Self::REFUSALS)
        })?;
        Ok(Self {
            prepared,
            lost_call,
        })
    }

    /// The prepared call of `request`: validated, with its digests and its
    /// signal. Pure: no database.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse.
    pub(crate) fn prepared_of(
        request: SignalOrStartRequest,
    ) -> Result<PreparedSignalOrStart, Refusal> {
        let target = new_run_target(request.start.workflow_run_id);
        prepare_signal_or_start(request, SignalSender::Caller).map_err(|error| {
            refusal_at_prepare(
                CallName::SignalOrStart,
                target,
                error.failure(&prepare_site()),
                Self::REFUSALS,
            )
        })
    }

    /// The call of a prepared request of a workflow of the form `form`: the
    /// repeat of a lost call decodes its text into one.
    ///
    /// Errors: the invalid-call refusal for a call whose repair text is over
    /// its size bound.
    pub(crate) fn of_prepared(
        prepared: PreparedSignalOrStart,
        form: WorkflowForm,
    ) -> Result<Self, Refusal> {
        let target = new_run_target(prepared.new_run_id());
        let lost_call = lost_call_of(&prepared, form).map_err(|failure| {
            refusal_at_prepare(CallName::SignalOrStart, target, failure, Self::REFUSALS)
        })?;
        Ok(Self {
            prepared,
            lost_call,
        })
    }

    /// The id of the run that this call starts when the key names no open
    /// run. [`SignalOrStartAnswer::started_run`] compares an answer with it.
    pub fn new_run_id(&self) -> uuid::Uuid {
        self.prepared.new_run_id()
    }

    /// The prepared call.
    pub(crate) fn prepared(&self) -> &PreparedSignalOrStart {
        &self.prepared
    }
}

fn prepare_site() -> CallSite {
    CallSite {
        call: CallName::SignalOrStart,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn new_run_target(workflow_run_id: uuid::Uuid) -> SubjectTarget {
    SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(workflow_run_id)))
}

/// The record that repairs a lost reply of `prepared`: the call, the run that
/// it may have created, and the text form of the request.
pub(crate) fn lost_call_of(
    prepared: &PreparedSignalOrStart,
    form: WorkflowForm,
) -> Result<LostCallRecord, Failure> {
    let too_large = |detail: &str| {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextSizeOutOfRange,
                field: CallField::Payload,
            },
            detail,
        )
    };
    let text = OutcomeUnknownSignalOrStart {
        start: prepared.start.clone(),
        signal: prepared.signal.clone(),
        form,
    }
    .to_text()
    .map_err(|error| too_large(&error.to_string()))?;
    let text = LostCallText::new(text).map_err(|error| too_large(&error.to_string()))?;
    let new_runs = BoundedRunIds::new(vec![RunId::Workflow(WorkflowRunId::new(
        prepared.new_run_id(),
    ))])
    .map_err(|error| too_large(&error.to_string()))?;
    // The start is keyed by the workflow key; the signal is stopped from a
    // second delivery only by the caller's dedup key.
    let keying = match prepared.signal.dedup_origin() {
        SignalDedupOrigin::CallerKey => LostCallKeying::Keyed,
        SignalDedupOrigin::RequestId => LostCallKeying::Unkeyed,
    };
    Ok(LostCallRecord::new(
        CallName::SignalOrStart,
        new_runs,
        text,
        keying,
    ))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for SignalOrStartWorkflow {}

impl NoWaitOperation for SignalOrStartWorkflow {}

impl CoreOperation for SignalOrStartWorkflow {
    const CALL: CallName = CallName::SignalOrStart;

    /// `SignalOrStartError`: `KeyRunEnding`,
    /// `KeyRunEndedInsideWindow`, `KeyRunEndedKeyKeptForever`, `RunLimitFull`, `SignalBufferFull`,
    /// `SignalDedupKeyConflict`, `OutcomeUnknown`, `InvalidCall`,
    /// `DeployError`, `TransientError`.
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::KeyRunEnding,
            RefusalCode::KeyRunEndedInsideWindow,
            RefusalCode::KeyRunEndedKeyKeptForever,
            RefusalCode::RunLimitFull,
            RefusalCode::SignalBufferFull,
            RefusalCode::SignalDedupKeyConflict,
            RefusalCode::OutcomeUnknown,
            RefusalCode::AttemptLostClaim,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];

    type Answer = SignalOrStartAnswer;

    /// The dedup row of the lost copy is in the run that the key named then:
    /// that run can have ended, and the key can name another run.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        new_run_target(self.prepared.new_run_id())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.lost_call.clone())
    }

    fn is_write(&self) -> bool {
        true
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SignalOrStartAnswer> {
        Box::pin(async move { self.apply_ref(on, mode).await })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, SignalOrStartAnswer> {
        Box::pin(async move {
            send(&self.prepared, on, mode).await.map_err(|error| {
                let site = CallSite {
                    call: CallName::SignalOrStart,
                    access: StatementAccess::Writes,
                    lost_reply: self.lost_reply(),
                };
                error.failure(&site)
            })
        })
    }
}

/// Runs the call; a repeat finds its first copy by the ids of the call, in
/// the new run or in the run of the key.
async fn send(
    prepared: &PreparedSignalOrStart,
    on: &Connected,
    mode: CallMode,
) -> Result<SignalOrStartAnswer, SignalOrStartCallError> {
    let pools = on.open_pools().map_err(SignalOrStartCallError::Pools)?;
    let log = on.statement_log();
    let codec = Some(on.codec().as_ref());
    let sender = match mode.origin {
        crate::operations::CallOrigin::App => SignalSender::Caller,
        crate::operations::CallOrigin::Attempt(attempt) => SignalSender::TaskRun {
            task_run_id: attempt.fence.task_run_id,
        },
        crate::operations::CallOrigin::InlineStep(fence) => SignalSender::TaskRun {
            task_run_id: fence.step_task_run.uuid(),
        },
    };
    let owned;
    let prepared_ref = if prepared.signal.sender == sender {
        prepared
    } else {
        owned = {
            let mut copy = prepared.clone();
            copy.signal.sender = sender;
            copy
        };
        &owned
    };
    match mode.copy {
        CallCopy::First => {
            signal_or_start(pools.main(), log, Some(&pools), codec, prepared_ref).await
        }
        CallCopy::Repeat => {
            repeat_signal_or_start(pools.main(), log, Some(&pools), codec, prepared_ref)
                .await
                .map(|repaired| repaired.answer)
        }
    }
    .map_err(SignalOrStartCallError::Call)
}
