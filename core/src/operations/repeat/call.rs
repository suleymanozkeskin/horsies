//! The call that a repeat runs again, and the answer that it gives.
//!
//! One variant for each repeatable call: the sends, the starts, the signals and
//! the reruns. [`RepeatedCall`] and [`RepeatedAnswer`] are generated from one
//! list, so a call cannot have a variant in one and not in the other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    CopyOutcome, RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::operations::{
    CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallRecord,
    LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_model::core::id_texts::{decode_text_form, TextFormError, TextFormKind};
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::repeat::{
    OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch, OutcomeUnknownWorkflowStart,
    OutcomeUnknownWorkflowStartBatch,
};
use perennial_core_store::broker::repeat_signal::signal_or_start_first_call_committed;
use perennial_core_store::history::rerun::TaskRerunAnswer;
use perennial_core_store::text_forms::signal::OutcomeUnknownSignal;
use perennial_core_store::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use perennial_core_store::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use perennial_core_store::text_forms::workflow_rerun::LostWorkflowRerun;
use perennial_core_store::text_forms::LostCallSubtag;
use perennial_core_store::workflow_engine::signals::{
    prepare_held_signal_or_start, SignalSendAnswer,
};

/// Whether the first call of a repeated call had committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstCall {
    /// The first call committed: the repeat found its stored answer.
    Committed,
    /// The first call had not committed: the repeat applied the call now.
    AppliedByRepeat,
}

impl FirstCall {
    /// The state of the first call for the flag that the broker gives. Pure.
    const fn of_committed(committed: bool) -> Self {
        match committed {
            true => Self::Committed,
            false => Self::AppliedByRepeat,
        }
    }

    /// The state for the copy of a repeated start. A repeat never answers the
    /// first copy; if it did, this call applied the request now. Pure.
    const fn of_copy(copy: CopyOutcome) -> Self {
        match copy {
            CopyOutcome::FirstCallHadCommitted => Self::Committed,
            CopyOutcome::FirstCopy | CopyOutcome::RepeatCommittedIt => Self::AppliedByRepeat,
        }
    }
}

/// Whether the answer of a repeated task rerun is the answer of a first call
/// that had committed. A first copy writes its command row also when it finds
/// the run of its key, so a repeat that reaches `KeyReplayed` proves that the
/// first call did not commit; only a repeat that finds the stored command
/// answers `AlreadyApplied`. Pure.
fn task_rerun_was_committed_before(answer: &TaskRerunAnswer) -> bool {
    match answer {
        TaskRerunAnswer::AlreadyApplied { .. } => true,
        TaskRerunAnswer::KeyReplayed { .. }
        | TaskRerunAnswer::Enqueued { .. }
        | TaskRerunAnswer::Refused(_) => false,
    }
}

/// A call that a repeat runs again as the repeat copy.
trait Repeatable: CoreOperation + Sized {
    /// Runs the call as a repeat from `origin` by borrowing `self`. Answers the
    /// stored first answer or the answer of the call applied now, with the
    /// state of the first call.
    fn repeat<'a>(
        &'a self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (Self::Answer, FirstCall)>;
}

/// The mode of a repeat from `origin`.
const fn repeat_mode(origin: CallOrigin) -> CallMode {
    CallMode {
        origin,
        copy: CallCopy::Repeat,
    }
}

/// Implements [`Repeatable`] for a call that runs by `apply_ref` and states the
/// state of its first call in its answer: `$state` maps the answer (`$answer`)
/// to a [`FirstCall`].
macro_rules! repeatable_by_answer {
    ($( $op:ty => |$answer:ident| $state:expr ),+ $(,)?) => {
        $(
            impl Repeatable for $op {
                fn repeat<'a>(
                    &'a self,
                    on: &'a Connected,
                    origin: CallOrigin,
                ) -> OperationFuture<'a, (<$op as CoreOperation>::Answer, FirstCall)> {
                    Box::pin(async move {
                        let answer = self.apply_ref(on, repeat_mode(origin)).await?;
                        let state = {
                            let $answer = &answer;
                            $state
                        };
                        Ok((answer, state))
                    })
                }
            }
        )+
    };
}

repeatable_by_answer! {
    StartWorkflowBatch => |answered| FirstCall::of_copy(answered.copy),
    RerunWorkflowRun => |answered| FirstCall::of_copy(answered.copy),
    SignalWorkflow => |answer| FirstCall::of_committed(
        matches!(answer, SignalSendAnswer::AlreadyApplied { .. })
    ),
    // A first copy writes its command row also when it finds the run of its
    // key, so a repeat that reaches `KeyReplayed` proves that the first call
    // did not commit.
    RerunTaskRun => |answer| FirstCall::of_committed(task_rerun_was_committed_before(answer)),
}

impl Repeatable for SendTask {
    fn repeat<'a>(
        &'a self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<SendTask as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let (answer, committed) = self.apply_repeat(on, origin).await?;
            Ok((answer, FirstCall::of_committed(committed)))
        })
    }
}

impl Repeatable for SendTaskBatch {
    fn repeat<'a>(
        &'a self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<SendTaskBatch as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let (answer, committed) = self.apply_repeat(on, origin).await?;
            Ok((answer, FirstCall::of_committed(committed)))
        })
    }
}

/// Not by `apply`: a repeat whose remembered class differs asks a call that can build
/// again for a new build, and this call has no request to build from.
impl Repeatable for StartWorkflow {
    fn repeat<'a>(
        &'a self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<StartWorkflow as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let answered = self.apply_repeat(on, origin).await?;
            let first_call = FirstCall::of_copy(answered.copy);
            Ok((answered, first_call))
        })
    }
}

impl Repeatable for SignalOrStartWorkflow {
    fn repeat<'a>(
        &'a self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<SignalOrStartWorkflow as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let answer = self.apply_ref(on, repeat_mode(origin)).await?;
            let committed = signal_or_start_first_call_committed(&answer);
            Ok((answer, FirstCall::of_committed(committed)))
        })
    }
}

/// Declares [`RepeatedCall`], [`RepeatedAnswer`] and their members from the
/// list of repeatable calls.
macro_rules! repeatable_calls {
    ($( $variant:ident($op:ty) ),+ $(,)?) => {
        /// The call that a repeat runs again: one variant for each repeatable
        /// call.
        #[derive(Debug, Clone)]
        pub enum RepeatedCall {
            $( $variant(Box<$op>), )+
        }

        /// The first answer of the call that a repeat ran again: one variant
        /// for each repeatable call.
        #[derive(Debug, Clone)]
        pub enum RepeatedAnswer {
            $( $variant(<$op as CoreOperation>::Answer), )+
        }

        impl RepeatedCall {
            /// The target that a refusal of the repeat names.
            pub(super) fn target(&self) -> SubjectTarget {
                match self {
                    $( Self::$variant(call) => call.target(), )+
                }
            }

            /// The runs that the first call may have created.
            pub fn new_runs(&self) -> Vec<RunId> {
                self.lost_call().new_runs().ids().to_vec()
            }

            /// The record of the first call: it repairs a lost reply of the
            /// repeat.
            pub(super) fn lost_call(&self) -> LostCallRecord {
                match self {
                    $( Self::$variant(call) => lost_call_of(call.lost_reply()), )+
                }
            }

            /// Runs the first call again as a repeat from `origin` without cloning it.
            pub(super) fn apply_ref<'a>(
                &'a self,
                on: &'a Connected,
                origin: CallOrigin,
            ) -> OperationFuture<'a, RepeatAnswer> {
                Box::pin(async move {
                    match self {
                        $( Self::$variant(call) => {
                            let (answer, first_call) = call.repeat(on, origin).await?;
                            Ok(RepeatAnswer {
                                answer: RepeatedAnswer::$variant(answer),
                                first_call,
                            })
                        } )+
                    }
                })
            }
        }
    };
}

repeatable_calls! {
    TaskSend(SendTask),
    TaskSendBatch(SendTaskBatch),
    WorkflowStart(StartWorkflow),
    WorkflowStartBatch(StartWorkflowBatch),
    Signal(SignalWorkflow),
    SignalOrStart(SignalOrStartWorkflow),
    TaskRerun(RerunTaskRun),
    WorkflowRerun(RerunWorkflowRun),
}

/// What a repeat answers when the call ran: the first answer of the call and
/// the state of the first call (v9 `Repaired`).
#[derive(Debug, Clone)]
pub struct RepeatAnswer {
    pub answer: RepeatedAnswer,
    pub first_call: FirstCall,
}

/// The record of a repeatable call. Every repeatable call is repaired by its
/// record, so the other repairs are an invariant of the list.
fn lost_call_of(repair: LostReplyRepair) -> LostCallRecord {
    match repair {
        LostReplyRepair::Repeat(record) => record,
        LostReplyRepair::ReadOnly | LostReplyRepair::CallAgain | LostReplyRepair::ReadsTheState => {
            unreachable!("a repeatable call is repaired by its record")
        }
    }
}

/// Why the text of a lost call is no call that a repeat can run.
#[derive(Debug, thiserror::Error)]
pub enum LostCallUnreadable {
    /// The text is no `OutcomeUnknown` text form, or the text form of another
    /// kind of call.
    #[error("the text is not a readable lost call text form: {0}")]
    TextForm(#[from] TextFormError),
    /// The request of the lost call cannot be built again.
    #[error("the request of the lost call cannot be built again: {detail}")]
    RequestNotBuilt { detail: String },
}

/// The site of the decode of a lost call text: it reads and writes nothing.
fn decode_site() -> CallSite {
    CallSite {
        call: CallName::Repeat,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The failure of a request that cannot be built again. A defect is raised.
fn not_built(failure: Failure) -> LostCallUnreadable {
    match failure {
        Failure::Defect(defect) => defect.raise(),
        Failure::Refused { detail, .. } => LostCallUnreadable::RequestNotBuilt {
            detail: detail.as_str().to_owned(),
        },
    }
}

fn not_built_by(refusal: &perennial_core_model::refusal::Refusal) -> LostCallUnreadable {
    LostCallUnreadable::RequestNotBuilt {
        detail: refusal.detail.as_str().to_owned(),
    }
}

impl RepeatedCall {
    /// Reads the text of a lost call, decoding the base64url envelope once for
    /// send and start records.
    ///
    /// Errors: [`LostCallUnreadable`], one variant for each cause.
    pub(super) fn of_text(text: &str) -> Result<Self, LostCallUnreadable> {
        let bytes = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        let &tag = bytes.first().ok_or(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "empty OutcomeUnknown payload",
        })?;
        let subtag = LostCallSubtag::from_byte(tag).ok_or(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "unknown OutcomeUnknown operation tag",
        })?;
        Self::of_subtag(subtag, &bytes, text)
    }

    fn of_subtag(
        subtag: LostCallSubtag,
        bytes: &[u8],
        text: &str,
    ) -> Result<Self, LostCallUnreadable> {
        match subtag {
            LostCallSubtag::TaskSend => {
                let lost = OutcomeUnknownTaskSend::parse_bytes(bytes)?;
                let call = SendTask::of_lost_call(lost.send, lost.options)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::TaskSend(Box::new(call)))
            }
            LostCallSubtag::TaskSendBatch => {
                let lost = OutcomeUnknownTaskSendBatch::parse_bytes(bytes)?;
                let call = SendTaskBatch::of_lost_call(lost.batch, lost.options)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::TaskSendBatch(Box::new(call)))
            }
            LostCallSubtag::WorkflowStart => {
                let lost = OutcomeUnknownWorkflowStart::parse_bytes(bytes)?;
                let call = StartWorkflow::of_lost_call(lost.start, lost.form, lost.class)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::WorkflowStart(Box::new(call)))
            }
            LostCallSubtag::WorkflowStartBatch => {
                let lost = OutcomeUnknownWorkflowStartBatch::parse_bytes(bytes)?;
                let call = StartWorkflowBatch::of_prepared(lost.batch, lost.form)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::WorkflowStartBatch(Box::new(call)))
            }
            LostCallSubtag::Signal => {
                let lost = OutcomeUnknownSignal::parse(text)?;
                let call = SignalWorkflow::of_prepared(lost.signal)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::Signal(Box::new(call)))
            }
            LostCallSubtag::SignalOrStart => {
                let lost = OutcomeUnknownSignalOrStart::parse(text)?;
                let form = lost.form;
                let prepared = prepare_held_signal_or_start(lost.start, lost.signal)
                    .map_err(|error| not_built(error.failure(&decode_site())))?;
                let call = SignalOrStartWorkflow::of_prepared(prepared, form)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::SignalOrStart(Box::new(call)))
            }
            LostCallSubtag::TaskRerun => {
                let lost = OutcomeUnknownTaskRerun::parse(text)?;
                let call = RerunTaskRun::prepare(lost.request, lost.task_name)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::TaskRerun(Box::new(call)))
            }
            LostCallSubtag::WorkflowRerun => {
                let lost = LostWorkflowRerun::parse(text)?;
                let call = RerunWorkflowRun::new(lost.request, lost.definition)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::WorkflowRerun(Box::new(call)))
            }
        }
    }
}

/// The refusals that a repeat may answer: the v9 union of `repeat`. The fixed
/// part is `RepeatRefusedFirstCallNotCommitted`, `OutcomeUnknowable`,
/// `OutcomeUnknown`, `DeployError` and `TransientError`; a repeat of
/// `attempt.app` adds `AttemptLostClaim`. The refusal `R` of
/// the lost call is the union of the domain refusals of every repeatable call.
pub(super) const REPEAT_REFUSALS: &[RefusalCode] = crate::refusal_set![
    &[
        RefusalCode::RepeatRefusedFirstCallNotCommitted,
        RefusalCode::OutcomeUnknowable,
        RefusalCode::OutcomeUnknown,
        RefusalCode::AttemptLostClaim,
        RefusalCode::KeyConflict,
        RefusalCode::RunLimitFull,
        RefusalCode::BatchItemRefused,
        RefusalCode::BatchItemKeyConflict,
        RefusalCode::BatchItemRunLimitFull,
        RefusalCode::RunNotFound,
        RefusalCode::RunDroppedByRetention,
        RefusalCode::RunDroppedOutsideRetention,
        RefusalCode::RunNotFoundMayStillCommit,
        RefusalCode::RunOfAnotherDefinition,
        RefusalCode::SignalRefusedWorkflowRunEnding,
        RefusalCode::SignalBufferFull,
        RefusalCode::SignalDedupKeyConflict,
        RefusalCode::KeyRunEnding,
        RefusalCode::KeyRunEndedInsideWindow,
        RefusalCode::KeyRunEndedKeyKeptForever,
        RefusalCode::RerunRefusedSourceCompleted,
        RefusalCode::RerunRefusedSourceNotEnded,
        RefusalCode::RerunSourceIsChild,
        RefusalCode::RunAlreadyEnded,
        RefusalCode::IdRangeClosed,
    ],
    // A repeat applies the first call now when the first call did not
    // commit: the call is then judged at the time of the repeat, so it can
    // answer any argument refusal of the repeated calls.
    INVALID_CALL_CODES,
    DEPLOY_CODES,
    TRANSIENT_CODES,
];

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use perennial_core_store::broker::enqueue_task::{ReplayedRunEnd, SendLimitDisposition};

    #[test]
    fn a_repeat_that_applies_the_call_now_may_answer_the_deadline_and_the_signal_name_of_the_call()
    {
        // A repeat whose first call did not commit applies the call at the
        // time of the repeat: the deadline of a send may have passed, and a
        // signal name may no longer be declared. Both are refusals of the
        // call, so the list of the repeat holds them.
        for code in [
            RefusalCode::DeadlineNotAfterDueTime,
            RefusalCode::SignalNotDeclared,
        ] {
            assert!(REPEAT_REFUSALS.contains(&code), "{code:?}");
        }
    }

    #[test]
    fn a_repeat_that_reaches_the_key_replay_of_a_task_rerun_proves_the_first_call_did_not_commit() {
        let id = Uuid::from_u128(1);
        assert!(task_rerun_was_committed_before(
            &TaskRerunAnswer::AlreadyApplied {
                command_id: id,
                new_task_run_id: id,
                source_task_run_id: id,
                rerun_root_task_run_id: id,
                replayed: false,
            }
        ));
        assert!(!task_rerun_was_committed_before(
            &TaskRerunAnswer::KeyReplayed {
                command_id: id,
                existing_task_run_id: id,
                source_task_run_id: id,
                rerun_root_task_run_id: id,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        ));
        assert!(!task_rerun_was_committed_before(
            &TaskRerunAnswer::Enqueued {
                command_id: id,
                new_task_run_id: id,
                source_task_run_id: id,
                rerun_root_task_run_id: id,
                due_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                deadline: None,
                route_id: 1,
                limit: SendLimitDisposition::Unlimited,
            }
        ));
    }
}
