//! The call that a repeat runs again, and the answer that it gives.
//!
//! One variant for each repeatable call: the 8 creating calls and the 18
//! commands. [`RepeatedCall`] and [`RepeatedAnswer`] are generated from one
//! list, so a call cannot have a variant in one and not in the other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::repeat::{
    decode_text_form, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch, TextFormError, TextFormKind,
};
use crate::broker::repeat_signal::signal_or_start_first_call_committed;
use crate::client::Connected;
use crate::core::history::rerun::TaskRerunAnswer;
use crate::operations::commands::lost::{LostCommand, LostCommandName, LostCommandRefused};
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, ChangeSchedule, CommandEffect, CreateSchedule,
    FailWorkflowRun, FireSchedule, MoveWorkflowToVersion, PauseQueue, PauseSchedule,
    PauseWorkflowRun, RemoveSchedule, RequestWorkflowEnd, ResumeQueue, ResumeSchedule,
    ResumeWorkflowRun, SetMaxOpen, UnblockWorkflowRun,
};
use crate::operations::ops::DrainWorker;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    CopyOutcome, RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::operations::{
    CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostCallKeying,
    LostCallRecord, LostCallText, LostReplyRepair, OperationFuture, StatementAccess,
};
use crate::refusal::convert::RefusalOf;
use crate::refusal::{
    BoundedRunIds, Failure, RefusalCode, RefusalKind, RunId, RunsToReconcile, SubjectTarget,
};
use crate::text_forms::signal::OutcomeUnknownSignal;
use crate::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use crate::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use crate::text_forms::workflow_rerun::LostWorkflowRerun;
use crate::text_forms::{subtag_of_text, LostCallSubtag};
use crate::workflow_engine::signals::{prepare_held_signal_or_start, SignalSendAnswer};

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

    /// The state for the effect of a repeated command: a repeat that found
    /// the stored row of its first copy answers `AlreadyApplied`. Pure.
    const fn of_effect(effect: CommandEffect) -> Self {
        match effect {
            CommandEffect::AlreadyApplied => Self::Committed,
            CommandEffect::Applied | CommandEffect::AlreadyInTargetState => Self::AppliedByRepeat,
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
    /// Runs the call as a repeat from `origin`. Answers the stored first
    /// answer or the answer of the call applied now, with the state of the
    /// first call.
    fn repeat<'a>(
        self,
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

/// Implements [`Repeatable`] for a call that runs by `apply` and states the
/// state of its first call in its answer: `$state` maps the answer (`$answer`)
/// to a [`FirstCall`].
macro_rules! repeatable_by_answer {
    ($( $op:ty => |$answer:ident| $state:expr ),+ $(,)?) => {
        $(
            impl Repeatable for $op {
                fn repeat<'a>(
                    self,
                    on: &'a Connected,
                    origin: CallOrigin,
                ) -> OperationFuture<'a, (<$op as CoreOperation>::Answer, FirstCall)> {
                    Box::pin(async move {
                        let answer = self.apply(on, repeat_mode(origin)).await?;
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
    StartWorkflow => |answered| FirstCall::of_copy(answered.copy),
    StartWorkflowBatch => |answered| FirstCall::of_copy(answered.copy),
    RerunWorkflowRun => |answered| FirstCall::of_copy(answered.copy),
    SignalWorkflow => |answer| FirstCall::of_committed(
        matches!(answer, SignalSendAnswer::AlreadyApplied { .. })
    ),
    // A first copy writes its command row also when it finds the run of its
    // key, so a repeat that reaches `KeyReplayed` proves that the first call
    // did not commit.
    RerunTaskRun => |answer| FirstCall::of_committed(task_rerun_was_committed_before(answer)),
    CancelTaskRun => |answer| FirstCall::of_effect(answer.effect()),
    CancelWorkflowRun => |answer| FirstCall::of_effect(answer.effect()),
    PauseWorkflowRun => |answer| FirstCall::of_effect(answer.effect()),
    ResumeWorkflowRun => |answer| FirstCall::of_effect(answer.effect()),
    UnblockWorkflowRun => |answer| FirstCall::of_effect(answer.effect()),
    FailWorkflowRun => |answer| FirstCall::of_effect(answer.effect()),
    RequestWorkflowEnd => |answer| FirstCall::of_effect(answer.effect),
    MoveWorkflowToVersion => |answer| FirstCall::of_effect(answer.effect),
    CreateSchedule => |answer| FirstCall::of_effect(answer.effect),
    ChangeSchedule => |answer| FirstCall::of_effect(answer.effect()),
    RemoveSchedule => |answer| FirstCall::of_effect(answer.effect()),
    PauseSchedule => |answer| FirstCall::of_effect(answer.effect()),
    ResumeSchedule => |answer| FirstCall::of_effect(answer.effect()),
    FireSchedule => |answer| FirstCall::of_effect(answer.effect),
    PauseQueue => |answer| FirstCall::of_effect(answer.effect()),
    ResumeQueue => |answer| FirstCall::of_effect(answer.effect()),
    SetMaxOpen => |answer| FirstCall::of_effect(answer.effect),
    DrainWorker => |answer| FirstCall::of_effect(answer.effect()),
}

impl Repeatable for SendTask {
    fn repeat<'a>(
        self,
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
        self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<SendTaskBatch as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let (answer, committed) = self.apply_repeat(on, origin).await?;
            Ok((answer, FirstCall::of_committed(committed)))
        })
    }
}

impl Repeatable for SignalOrStartWorkflow {
    fn repeat<'a>(
        self,
        on: &'a Connected,
        origin: CallOrigin,
    ) -> OperationFuture<'a, (<SignalOrStartWorkflow as CoreOperation>::Answer, FirstCall)> {
        Box::pin(async move {
            let answer = self.apply(on, repeat_mode(origin)).await?;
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
        /// call. A command record that names its operation only holds no
        /// request: see [`Self::CommandWithoutRequest`].
        #[derive(Debug, Clone)]
        pub enum RepeatedCall {
            $( $variant(Box<$op>), )+
            /// A command record that the writer cut down to the name of its
            /// operation (the request was above the bound of the text form).
            /// It holds no request and no command id: the call cannot be
            /// applied again, and its first copy cannot be found.
            CommandWithoutRequest {
                record: LostCallRecord,
            },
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
                    Self::CommandWithoutRequest { .. } => SubjectTarget::NoTarget,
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
                    Self::CommandWithoutRequest { record } => record.clone(),
                }
            }

            /// Runs the first call again as a repeat from `origin`.
            pub(super) fn apply<'a>(
                self,
                on: &'a Connected,
                origin: CallOrigin,
            ) -> OperationFuture<'a, RepeatAnswer> {
                Box::pin(async move {
                    match self {
                        $( Self::$variant(call) => {
                            let (answer, first_call) = (*call).repeat(on, origin).await?;
                            Ok(RepeatAnswer {
                                answer: RepeatedAnswer::$variant(answer),
                                first_call,
                            })
                        } )+
                        Self::CommandWithoutRequest { record } => {
                            Err(command_without_request(&record))
                        }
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
    CancelTaskRun(CancelTaskRun),
    CancelWorkflowRun(CancelWorkflowRun),
    PauseWorkflowRun(PauseWorkflowRun),
    ResumeWorkflowRun(ResumeWorkflowRun),
    UnblockWorkflowRun(UnblockWorkflowRun),
    FailWorkflowRun(FailWorkflowRun),
    RequestWorkflowEnd(RequestWorkflowEnd),
    MoveWorkflowToVersion(MoveWorkflowToVersion),
    CreateSchedule(CreateSchedule),
    ChangeSchedule(ChangeSchedule),
    RemoveSchedule(RemoveSchedule),
    PauseSchedule(PauseSchedule),
    ResumeSchedule(ResumeSchedule),
    FireSchedule(FireSchedule),
    PauseQueue(PauseQueue),
    ResumeQueue(ResumeQueue),
    SetMaxOpen(SetMaxOpen),
    DrainWorker(DrainWorker),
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
        LostReplyRepair::ReadOnly | LostReplyRepair::CallAgain => {
            unreachable!("a repeatable call is repaired by its record")
        }
    }
}

/// The failure of a repeat of a command record that names its operation only:
/// the record holds no command id, so the repeat can neither find the first
/// copy nor apply the call again.
fn command_without_request(record: &LostCallRecord) -> Failure {
    Failure::refused(
        RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::NoRunExists,
        },
        &format!(
            "the record of the lost {:?} names its operation only, so its first copy cannot be found",
            record.call()
        ),
    )
}

/// Why the text of a lost call is no call that a repeat can run.
#[derive(Debug, thiserror::Error)]
pub enum LostCallUnreadable {
    /// The text is no `OutcomeUnknown` text form, or the text form of another
    /// kind of call.
    #[error("the text is not a readable lost call text form: {0}")]
    TextForm(#[from] TextFormError),
    /// The text holds a command record that no command writer wrote.
    #[error("the command record is not readable: {0}")]
    CommandRecord(#[from] LostCommandRefused),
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

fn not_built_by(refusal: &crate::refusal::Refusal) -> LostCallUnreadable {
    LostCallUnreadable::RequestNotBuilt {
        detail: refusal.detail.as_str().to_owned(),
    }
}

impl RepeatedCall {
    /// Reads the text of a lost call.
    ///
    /// Errors: [`LostCallUnreadable`], one variant for each cause.
    pub(super) fn of_text(text: &str) -> Result<Self, LostCallUnreadable> {
        let payload = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
        match payload.first() {
            Some(b'{') => Self::of_command(text, &payload),
            Some(_) | None => Self::of_subtag(subtag_of_text(text)?, text),
        }
    }

    fn of_subtag(subtag: LostCallSubtag, text: &str) -> Result<Self, LostCallUnreadable> {
        match subtag {
            LostCallSubtag::TaskSend => {
                let lost = OutcomeUnknownTaskSend::parse(text)?;
                let call =
                    SendTask::of_prepared(lost.send).map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::TaskSend(Box::new(call)))
            }
            LostCallSubtag::TaskSendBatch => {
                let lost = OutcomeUnknownTaskSendBatch::parse(text)?;
                let call = SendTaskBatch::of_prepared(lost.batch)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::TaskSendBatch(Box::new(call)))
            }
            LostCallSubtag::WorkflowStart => {
                let lost = OutcomeUnknownWorkflowStart::parse(text)?;
                let call = StartWorkflow::of_prepared(lost.start, lost.form)
                    .map_err(|refusal| not_built_by(&refusal))?;
                Ok(Self::WorkflowStart(Box::new(call)))
            }
            LostCallSubtag::WorkflowStartBatch => {
                let lost = OutcomeUnknownWorkflowStartBatch::parse(text)?;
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

    /// Reads a command record. A record that names its operation only is the
    /// call [`Self::CommandWithoutRequest`]; every other unreadable record is
    /// a [`LostCallUnreadable`].
    fn of_command(text: &str, payload: &[u8]) -> Result<Self, LostCallUnreadable> {
        match LostCommand::parse(payload) {
            Ok(command) => Ok(Self::of_lost_command(command)),
            Err(LostCommandRefused::NamesTheOperationOnly { op }) => {
                Ok(Self::of_named_only(op, text)?)
            }
            Err(other) => Err(LostCallUnreadable::CommandRecord(other)),
        }
    }

    fn of_named_only(op: LostCommandName, text: &str) -> Result<Self, LostCallUnreadable> {
        let kept = LostCallText::new(text.to_owned()).map_err(|error| {
            LostCallUnreadable::RequestNotBuilt {
                detail: error.to_string(),
            }
        })?;
        let no_runs = BoundedRunIds::new(Vec::new()).map_err(|error| {
            LostCallUnreadable::RequestNotBuilt {
                detail: error.to_string(),
            }
        })?;
        Ok(Self::CommandWithoutRequest {
            record: LostCallRecord::new(
                op.call_name(),
                no_runs,
                kept,
                LostCallKeying::ReadsTheState,
            ),
        })
    }

    fn of_lost_command(command: LostCommand) -> Self {
        match command {
            LostCommand::CancelTaskRun(call) => Self::CancelTaskRun(Box::new(call)),
            LostCommand::CancelWorkflowRun(call) => Self::CancelWorkflowRun(Box::new(call)),
            LostCommand::PauseWorkflowRun(call) => Self::PauseWorkflowRun(Box::new(call)),
            LostCommand::ResumeWorkflowRun(call) => Self::ResumeWorkflowRun(Box::new(call)),
            LostCommand::UnblockWorkflowRun(call) => Self::UnblockWorkflowRun(Box::new(call)),
            LostCommand::FailWorkflowRun(call) => Self::FailWorkflowRun(Box::new(call)),
            LostCommand::RequestWorkflowEnd(call) => Self::RequestWorkflowEnd(Box::new(call)),
            LostCommand::MoveWorkflowToVersion(call) => Self::MoveWorkflowToVersion(Box::new(call)),
            LostCommand::CreateSchedule(call) => Self::CreateSchedule(call),
            LostCommand::ChangeSchedule(call) => Self::ChangeSchedule(call),
            LostCommand::RemoveSchedule(call) => Self::RemoveSchedule(Box::new(call)),
            LostCommand::PauseSchedule(call) => Self::PauseSchedule(Box::new(call)),
            LostCommand::ResumeSchedule(call) => Self::ResumeSchedule(Box::new(call)),
            LostCommand::FireSchedule(call) => Self::FireSchedule(Box::new(call)),
            LostCommand::PauseQueue(call) => Self::PauseQueue(Box::new(call)),
            LostCommand::ResumeQueue(call) => Self::ResumeQueue(Box::new(call)),
            LostCommand::SetMaxOpen(call) => Self::SetMaxOpen(Box::new(call)),
            LostCommand::DrainWorker(call) => Self::DrainWorker(Box::new(call)),
        }
    }
}

/// The refusals that a repeat may answer: the v9 union of `repeat`. The fixed
/// part is `RepeatRefusedFirstCallNotCommitted`, `OutcomeUnknowable` (its
/// `RunsToReconcile` is `NoRunExists` for a call that names no run),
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
        RefusalCode::CancelRefusedTaskRunning,
        RefusalCode::TaskRunIsStepOfWorkflowRun,
        RefusalCode::CommandNotAllowedInState,
        RefusalCode::NotQuarantined,
        RefusalCode::QuarantineNotCurrent,
        RefusalCode::VersionMoveChangesRunLimit,
        RefusalCode::VersionMoveDropsBufferedSignal,
        RefusalCode::ScheduleNameTaken,
        RefusalCode::ScheduleOwnedByCode,
        RefusalCode::ScheduleWasRemoved,
        RefusalCode::FireTimeTakenByAnotherRun,
        RefusalCode::IdRangeClosed,
        RefusalCode::WorkerNotFound,
        RefusalCode::WorkerAlreadyDeclaredDead,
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
    use crate::broker::enqueue_task::{ReplayedRunEnd, SendLimitDisposition};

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
