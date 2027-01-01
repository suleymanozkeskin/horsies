//! The conversion of a core refusal into the reason of the same code, and from it into the reason set of one call.
//!
//! The core answers one `Refusal` whose code lies in the union of its operation. [`any_refusal`] reads it into the
//! one [`AnyRefusal`] value; each reason set of a call picks the reason by code ([`FromAnyRefusal`]). A refusal that
//! the reason set of the call does not list is a defect of the core or of this client: it panics with a
//! [`PerennialDefect`](crate::PerennialDefect) that names the call and the code.
//!
//! Three kinds of core refusal are not reasons of the API model, and each keeps its own variant (no code is merged
//! with another):
//! - answers of a call: a key conflict ([`AnyRefusal::KeyConflict`]) and a taken schedule name
//!   ([`AnyRefusal::ScheduleNameTaken`]);
//! - the lost reply of a write ([`AnyRefusal::LostReplyRepeatable`] with the facts that a later `repeat` needs, and
//!   [`AnyRefusal::LostReplySameCall`] and [`AnyRefusal::LostReplyReadsTheState`]);
//! - refusals that the API model gives no reason (`CoreOnly`): the call that meets one gives no outcome, and the core
//!   records the refusal (see [`CoreOnlyRefusal`]).

use perennial_core::refusal as core_refusal;
use perennial_core::refusal::{RefusalKind, SubjectTarget, WhyUnknown as CoreWhyUnknown};

use crate::code_sets::*;
use crate::mirror;
use crate::reasons::*;
use crate::runs::*;

/// The facts of a lost reply that only a repeatable write keeps: the runs that the lost call may have made and the
/// core text of the lost call, which a later `repeat` reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostCallFacts {
    /// The runs that the lost call made if it committed, in order.
    pub(crate) run_ids: Vec<RunId>,
    /// The core text of the lost call.
    pub(crate) text: String,
}

/// A core refusal that has no reason in the API model. Each code has its own variant.
#[derive(Debug, Clone)]
pub enum CoreOnlyRefusal {
    /// The output of the attempt is past its limit. Recorded by Perennial; the write gives no outcome.
    OutputAfterLimit {
        subject: ReasonSubject,
        detail: String,
    },
    /// The task body runs as an inline step, which has no live output. Recorded by Perennial.
    InlineStepHasNoOutput {
        subject: ReasonSubject,
        detail: String,
    },
    /// A second reply to one signal. A defect of the body.
    SignalAlreadyReplied {
        replied_at: Timestamp,
        subject: ReasonSubject,
        detail: String,
    },
}

impl CoreOnlyRefusal {
    /// The name of the core code, for a defect message.
    pub(crate) fn code_name(&self) -> &'static str {
        match self {
            Self::OutputAfterLimit { .. } => "OutputAfterLimit",
            Self::InlineStepHasNoOutput { .. } => "InlineStepHasNoOutput",
            Self::SignalAlreadyReplied { .. } => "SignalAlreadyReplied",
        }
    }
}

/// Every refusal of the core, as the reason (or answer) of this API that carries its code.
#[derive(Debug, Clone)]
pub enum AnyRefusal {
    TransientError(TransientError),
    DeployError(DeployError),
    InvalidCall(InvalidCall),
    /// A keyed write found a run of another request under the key. An answer, not a reason.
    KeyConflict {
        existing: RunId,
    },
    /// A schedule of this name exists. An answer, not a reason.
    ScheduleNameTaken,
    /// The reply of a write with no key was lost: only `repeat` with the same run ids is safe.
    LostReplyRepeatable {
        reply: Box<LostReply<RepairByRepeat>>,
        lost_call: Box<LostCallFacts>,
    },
    /// The reply of a write that has a key (or a feed write) was lost: the same call again is safe.
    LostReplySameCall(Box<LostReply<RepairBySameCall>>),
    /// The reply of a command, a schedule create or a schedule fire was lost: the same call again reads the state.
    LostReplyReadsTheState(Box<LostReply<RepairByReadingTheState>>),
    CoreOnly(CoreOnlyRefusal),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    ItemLimitReached(ItemLimitReached),
    RerunSourceIsChild(RerunSourceIsChild),
    TokenOfAnotherRun(TokenOfAnotherRun),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    CommandOnOwnRun(CommandOnOwnRun),
    AttemptLostClaim(AttemptLostClaim),
    NewSegmentWithOpenSteps(NewSegmentWithOpenSteps),
    VersionMoveChangesRunLimit(VersionMoveChangesRunLimit),
    VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal),
    FireTimeTakenByAnotherRun(FireTimeTakenByAnotherRun),
    FeedPositionAheadOfReader(FeedPositionAheadOfReader),
    ScheduleOwnedByCode(ScheduleOwnedByCode),
    BatchItemRefused(BatchItemRefused),
    BatchItemKeyConflict(BatchItemKeyConflict),
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunDroppedOutsideRetention(RunDroppedOutsideRetention),
    RunAlreadyEnded(RunAlreadyEnded),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    ScheduleWasRemoved(ScheduleWasRemoved),
    RepeatRefusedFirstCallNotCommitted(RepeatRefusedFirstCallNotCommitted),
    NotQuarantined(NotQuarantined),
    QuarantineNotCurrent(QuarantineNotCurrent),
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    StepNotInGraph(StepNotInGraph),
    FeedGap(FeedGap),
    IdRangeClosed(IdRangeClosed),
    WorkerNotFound(WorkerNotFound),
    WorkerAlreadyDeclaredDead(WorkerAlreadyDeclaredDead),
    ValueErased(ValueErased),
    RunLimitFull(RunLimitFull),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    CommandNotAllowedInState(CommandNotAllowedInState),
    CancelRefusedTaskRunning(CancelRefusedTaskRunning),
    SignalBufferFull(SignalBufferFull),
    BatchItemRunLimitFull(BatchItemRunLimitFull),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    StepNotRecordedYet(StepNotRecordedYet),
    GraphNotBuiltYet(GraphNotBuiltYet),
    FeedReaderNotRegistered(FeedReaderNotRegistered),
    ApplyRefused(ApplyRefused),
    OutcomeUnknowable(OutcomeUnknowable),
    CallerTransactionFailed(CallerTransactionFailed),
}

impl AnyRefusal {
    /// The name of the variant, for a defect message. It names the core code that the refusal came from.
    pub(crate) fn variant_name(&self) -> String {
        let text = format!("{self:?}");
        match text.split(['(', ' ', '{']).next() {
            Some(name) => name.to_owned(),
            None => text,
        }
    }
}

impl AnyRefusal {
    /// The call and the code of the refusal, for the defect of a refusal that is outside the set of its call.
    fn call_and_code(&self) -> (String, String) {
        if let Self::CallerTransactionFailed(found) = self {
            // The class is in the set of each call in a caller transaction: the cause is what the set lacks.
            return (
                format!("{:?}", found.subject.call),
                format!("{} with the cause {}", found.code(), found.cause),
            );
        }
        match self.as_reason() {
            Some(reason) => (
                format!("{:?}", reason.subject().call),
                reason.code().to_string(),
            ),
            None => ("refusal_map".to_owned(), self.variant_name()),
        }
    }
}

/// What a refusal is for the call that meets it: an answer, a lost reply, or a reason. [`AnyRefusal::form`] sorts each
/// refusal once, for every call. A call that treats one form in its own way matches on all of them, so a new form does
/// not compile until each such call names it.
#[derive(Debug, Clone)]
pub(crate) enum RefusalForm {
    /// As [`AnyRefusal::KeyConflict`].
    KeyConflict { existing: RunId },
    /// As [`AnyRefusal::ScheduleNameTaken`].
    ScheduleNameTaken,
    /// As [`AnyRefusal::LostReplyRepeatable`].
    LostReplyRepeatable {
        reply: LostReply<RepairByRepeat>,
        lost_call: Box<LostCallFacts>,
    },
    /// As [`AnyRefusal::LostReplySameCall`].
    LostReplySameCall(LostReply<RepairBySameCall>),
    /// As [`AnyRefusal::LostReplyReadsTheState`].
    LostReplyReadsTheState(LostReply<RepairByReadingTheState>),
    /// As [`AnyRefusal::CoreOnly`]: the API model gives it no reason.
    CoreOnly(CoreOnlyRefusal),
    /// A refusal with a reason. The set of the call takes it, or it is a defect ([`from_any`]).
    Reason(AnyRefusal),
}

impl From<RefusalForm> for AnyRefusal {
    fn from(form: RefusalForm) -> Self {
        match form {
            RefusalForm::KeyConflict { existing } => AnyRefusal::KeyConflict { existing },
            RefusalForm::ScheduleNameTaken => AnyRefusal::ScheduleNameTaken,
            RefusalForm::LostReplyRepeatable { reply, lost_call } => {
                AnyRefusal::LostReplyRepeatable {
                    reply: Box::new(reply),
                    lost_call,
                }
            }
            RefusalForm::LostReplySameCall(reply) => AnyRefusal::LostReplySameCall(Box::new(reply)),
            RefusalForm::LostReplyReadsTheState(reply) => {
                AnyRefusal::LostReplyReadsTheState(Box::new(reply))
            }
            RefusalForm::CoreOnly(refusal) => AnyRefusal::CoreOnly(refusal),
            RefusalForm::Reason(refusal) => refusal,
        }
    }
}

/// A type that is built from one [`AnyRefusal`]: a reason struct (by its variant), or the reason set of a call (by
/// the first variant that takes it).
pub trait FromAnyRefusal: Sized {
    /// Answers the value, or gives `any` back when this type holds no such refusal.
    fn from_any(any: AnyRefusal) -> Result<Self, AnyRefusal>;
}

macro_rules! struct_from_any {
    ($($name:ident),* $(,)?) => {
        $(impl FromAnyRefusal for $name {
            fn from_any(any: AnyRefusal) -> Result<Self, AnyRefusal> {
                match any {
                    AnyRefusal::$name(found) => Ok(found),
                    other => Err(other),
                }
            }
        })*

        impl AnyRefusal {
            /// The refusal as a reason, with its call and its code. `None` for an answer of a call and for a refusal
            /// that the API model gives no reason.
            fn as_reason(&self) -> Option<&dyn Reason> {
                match self {
                    $(Self::$name(found) => Some(found),)*
                    Self::TransientError(found) => Some(found),
                    Self::DeployError(found) => Some(found),
                    Self::InvalidCall(found) => Some(found),
                    Self::LostReplyRepeatable { reply, .. } => Some(&**reply),
                    Self::LostReplySameCall(reply) => Some(&**reply),
                    Self::LostReplyReadsTheState(reply) => Some(&**reply),
                    Self::KeyConflict { .. } | Self::ScheduleNameTaken | Self::CoreOnly(_) => None,
                }
            }

            /// The form of the refusal: THE PLACE that sorts a refusal into an answer, a lost reply or a reason.
            /// Pure.
            pub(crate) fn form(self) -> RefusalForm {
                match self {
                    Self::KeyConflict { existing } => RefusalForm::KeyConflict { existing },
                    Self::ScheduleNameTaken => RefusalForm::ScheduleNameTaken,
                    Self::LostReplyRepeatable { reply, lost_call } => {
                        RefusalForm::LostReplyRepeatable { reply: *reply, lost_call }
                    }
                    Self::LostReplySameCall(reply) => RefusalForm::LostReplySameCall(*reply),
                    Self::LostReplyReadsTheState(reply) => RefusalForm::LostReplyReadsTheState(*reply),
                    Self::CoreOnly(refusal) => RefusalForm::CoreOnly(refusal),
                    refusal @ (Self::TransientError(_)
                    | Self::DeployError(_)
                    | Self::InvalidCall(_)
                    $(| Self::$name(_))*) => RefusalForm::Reason(refusal),
                }
            }
        }
    };
}

struct_from_any!(
    RunOfAnotherDefinition,
    TaskRunIsStepOfWorkflowRun,
    SignalDedupKeyConflict,
    ItemLimitReached,
    RerunSourceIsChild,
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    CommandOnOwnRun,
    AttemptLostClaim,
    NewSegmentWithOpenSteps,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    FireTimeTakenByAnotherRun,
    FeedPositionAheadOfReader,
    ScheduleOwnedByCode,
    BatchItemRefused,
    BatchItemKeyConflict,
    RunNotFound,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    ScheduleWasRemoved,
    RepeatRefusedFirstCallNotCommitted,
    NotQuarantined,
    QuarantineNotCurrent,
    RerunRefusedSourceCompleted,
    StepNotInGraph,
    FeedGap,
    IdRangeClosed,
    WorkerNotFound,
    WorkerAlreadyDeclaredDead,
    ValueErased,
    RunLimitFull,
    RunNotFoundMayStillCommit,
    CommandNotAllowedInState,
    CancelRefusedTaskRunning,
    SignalBufferFull,
    BatchItemRunLimitFull,
    RerunRefusedSourceNotEnded,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    StepNotRecordedYet,
    GraphNotBuiltYet,
    FeedReaderNotRegistered,
    ApplyRefused,
    OutcomeUnknowable,
    CallerTransactionFailed,
);

/// The reason set `E` of a call, from the core refusal. A refusal outside the set is a defect.
pub(crate) fn refusal_of<E: FromAnyRefusal>(refusal: core_refusal::Refusal) -> E {
    let call = refusal.subject.call;
    let code = refusal.code();
    match E::from_any(any_refusal(refusal)) {
        Ok(found) => found,
        Err(rest) => crate::link::defect(
            format!("{call:?}"),
            format!(
                "the core answered {code:?}, which the reasons of this call do not list ({})",
                rest.variant_name()
            ),
        ),
    }
}

/// `E` from an already-mapped [`AnyRefusal`]. A refusal outside the set is a defect that names the call and the code.
pub(crate) fn from_any<E: FromAnyRefusal>(any: AnyRefusal) -> E {
    match E::from_any(any) {
        Ok(found) => found,
        Err(rest) => {
            let (call, code) = rest.call_and_code();
            crate::link::defect(
                call,
                format!("the core answered {code}, which the reasons of this call do not list"),
            )
        }
    }
}

/// The refusal that the client itself found (a value it refuses before the core), as the reason set `E` of its call.
pub(crate) fn any_refusal_of_struct<E: FromAnyRefusal>(any: AnyRefusal) -> E {
    from_any(any)
}

impl From<InvalidCall> for AnyRefusal {
    fn from(invalid: InvalidCall) -> Self {
        AnyRefusal::InvalidCall(invalid)
    }
}

/// A batch that the client refuses before it reaches the core.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RefusedBatch {
    /// The batch as a whole: it has no item or too many, its items are calls of two definitions, or its trace is
    /// refused.
    Whole(InvalidCall),
    /// The item `item`, by its index from 0, fails the check `cause`.
    Item { item: u32, cause: InvalidCall },
}

impl From<RefusedBatch> for AnyRefusal {
    fn from(refused: RefusedBatch) -> Self {
        match refused {
            RefusedBatch::Whole(invalid) => AnyRefusal::InvalidCall(invalid),
            RefusedBatch::Item { item, cause } => AnyRefusal::BatchItemRefused(BatchItemRefused {
                item,
                subject: cause.subject.clone(),
                detail: format!("item {item}: {}", cause.detail),
                cause: Box::new(cause),
            }),
        }
    }
}

/// The reason or answer of `refusal`. Pure.
pub(crate) fn any_refusal(refusal: core_refusal::Refusal) -> AnyRefusal {
    any_refusal_parts(refusal.kind, &refusal.subject, refusal.detail.as_str())
}

/// The reason or answer of the parts of a core refusal: one arm for each kind of the closed set, so a new kind of the
/// core does not compile until it has its place here. Pure.
pub(crate) fn any_refusal_parts(
    kind: RefusalKind,
    subject: &core_refusal::RefusalSubject,
    detail: &str,
) -> AnyRefusal {
    let subject = subject_of(subject);
    let detail = detail.to_owned();
    match kind {
        RefusalKind::Transient(code) => AnyRefusal::TransientError(TransientError {
            code: crate::link::transient_code_of_core(code),
            subject,
            detail,
        }),
        RefusalKind::Deploy(code) => AnyRefusal::DeployError(DeployError {
            code: mirror::deploy_code_of_core(code),
            subject,
            detail,
        }),
        RefusalKind::InvalidCall { code, field } => {
            AnyRefusal::InvalidCall(invalid_call(code, field, subject, detail))
        }
        RefusalKind::KeyConflict { existing } => AnyRefusal::KeyConflict {
            existing: run_id_of(existing),
        },
        RefusalKind::ScheduleNameTaken => AnyRefusal::ScheduleNameTaken,
        RefusalKind::OutcomeUnknown { lost_call, why } => AnyRefusal::LostReplyRepeatable {
            // The retry follows the keying that the core recorded with the lost call.
            reply: Box::new(
                LostReply::new(
                    subject,
                    detail,
                    crate::mirror::retry_condition_of_core(lost_call.keying().retry()),
                )
                .because(why_unknown_of(&why))
                .with_lost_text(lost_call.text().as_str().to_owned()),
            ),
            lost_call: Box::new(LostCallFacts {
                run_ids: lost_call
                    .new_runs()
                    .ids()
                    .iter()
                    .copied()
                    .map(run_id_of)
                    .collect(),
                text: lost_call.text().as_str().to_owned(),
            }),
        },
        RefusalKind::OutcomeUnknownCallAgain => AnyRefusal::LostReplySameCall(Box::new(
            LostReply::new(subject, detail, RetryCondition::SameCallAgain),
        )),
        RefusalKind::OutcomeUnknownReadsTheState => AnyRefusal::LostReplyReadsTheState(Box::new(
            LostReply::new(subject, detail, RetryCondition::SameCallReadsTheState),
        )),
        RefusalKind::RunOfAnotherDefinition { found } => {
            AnyRefusal::RunOfAnotherDefinition(RunOfAnotherDefinition {
                found: named_target_of(&found),
                subject,
                detail,
            })
        }
        RefusalKind::TaskRunIsStepOfWorkflowRun { workflow_run } => {
            AnyRefusal::TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun {
                workflow_run: WorkflowRunId::of_core(workflow_run),
                subject,
                detail,
            })
        }
        RefusalKind::SignalDedupKeyConflict { first_sent_at } => {
            AnyRefusal::SignalDedupKeyConflict(SignalDedupKeyConflict {
                first_sent_at,
                subject,
                detail,
            })
        }
        RefusalKind::RunNotFound => AnyRefusal::RunNotFound(RunNotFound { subject, detail }),
        RefusalKind::RunDroppedByRetention => {
            AnyRefusal::RunDroppedByRetention(RunDroppedByRetention { subject, detail })
        }
        RefusalKind::RunDroppedOutsideRetention => {
            AnyRefusal::RunDroppedOutsideRetention(RunDroppedOutsideRetention { subject, detail })
        }
        RefusalKind::RunAlreadyEnded { end, ended_at } => {
            AnyRefusal::RunAlreadyEnded(RunAlreadyEnded {
                end: mirror::run_end_kind_of_core(end),
                ended_at,
                subject,
                detail,
            })
        }
        RefusalKind::SignalRefusedWorkflowRunEnding => {
            AnyRefusal::SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding {
                subject,
                detail,
            })
        }
        RefusalKind::AttemptLostClaim => {
            AnyRefusal::AttemptLostClaim(AttemptLostClaim { subject, detail })
        }
        RefusalKind::OutputAfterLimit => {
            AnyRefusal::CoreOnly(CoreOnlyRefusal::OutputAfterLimit { subject, detail })
        }
        RefusalKind::InlineStepHasNoOutput => {
            AnyRefusal::CoreOnly(CoreOnlyRefusal::InlineStepHasNoOutput { subject, detail })
        }
        RefusalKind::SignalAlreadyReplied { replied_at } => {
            AnyRefusal::CoreOnly(CoreOnlyRefusal::SignalAlreadyReplied {
                replied_at,
                subject,
                detail,
            })
        }
        RefusalKind::ScheduleWasRemoved => {
            AnyRefusal::ScheduleWasRemoved(ScheduleWasRemoved { subject, detail })
        }
        RefusalKind::RepeatRefusedFirstCallNotCommitted => {
            AnyRefusal::RepeatRefusedFirstCallNotCommitted(RepeatRefusedFirstCallNotCommitted {
                subject,
                detail,
            })
        }
        RefusalKind::RunLimitFull { limit, max_open } => AnyRefusal::RunLimitFull(RunLimitFull {
            limit: limit.as_str().to_owned(),
            max_open,
            subject,
            detail,
        }),
        RefusalKind::RunNotFoundMayStillCommit => {
            AnyRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit { subject, detail })
        }
        RefusalKind::CommandNotAllowedInState { state } => {
            AnyRefusal::CommandNotAllowedInState(CommandNotAllowedInState {
                state: run_state_code_of(state),
                subject,
                detail,
            })
        }
        RefusalKind::CancelRefusedTaskRunning => {
            AnyRefusal::CancelRefusedTaskRunning(CancelRefusedTaskRunning { subject, detail })
        }
        RefusalKind::SignalBufferFull { buffer_limit } => {
            AnyRefusal::SignalBufferFull(SignalBufferFull {
                buffer_limit,
                subject,
                detail,
            })
        }
        RefusalKind::ItemLimitReached { items } => AnyRefusal::ItemLimitReached(ItemLimitReached {
            items,
            subject,
            detail,
        }),
        RefusalKind::ApplyRefused { cause } => {
            AnyRefusal::ApplyRefused(apply_refused(&cause, subject, detail))
        }
        RefusalKind::OutcomeUnknowable { run_ids } => {
            AnyRefusal::OutcomeUnknowable(OutcomeUnknowable {
                run_ids: run_ids.ids().iter().copied().map(run_id_of).collect(),
                subject,
                detail,
            })
        }
        RefusalKind::CallerTransactionFailed { cause } => {
            AnyRefusal::CallerTransactionFailed(CallerTransactionFailed {
                cause: caller_cause_of(cause),
                subject,
                detail,
            })
        }
        RefusalKind::RerunSourceIsChild { root } => {
            AnyRefusal::RerunSourceIsChild(RerunSourceIsChild {
                root: WorkflowRunId::of_core(root),
                subject,
                detail,
            })
        }
        RefusalKind::TokenOfAnotherRun => {
            AnyRefusal::TokenOfAnotherRun(TokenOfAnotherRun { subject, detail })
        }
        RefusalKind::WaitTargetRunsInsideWakeUp => {
            AnyRefusal::WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp { subject, detail })
        }
        RefusalKind::CommandOnOwnRun => {
            AnyRefusal::CommandOnOwnRun(CommandOnOwnRun { subject, detail })
        }
        // The client makes a new command id for each call, so no program can cause this refusal.
        RefusalKind::CommandIdReused => crate::link::defect(
            format!("{:?}", subject.call),
            format!("the command id of the call was used for another command: {detail:?}"),
        ),
        RefusalKind::NewSegmentWithOpenSteps { open_steps } => {
            AnyRefusal::NewSegmentWithOpenSteps(NewSegmentWithOpenSteps {
                open_steps,
                subject,
                detail,
            })
        }
        RefusalKind::VersionMoveChangesRunLimit => {
            AnyRefusal::VersionMoveChangesRunLimit(VersionMoveChangesRunLimit { subject, detail })
        }
        RefusalKind::VersionMoveDropsBufferedSignal { signal } => {
            AnyRefusal::VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal {
                signal: signal.as_str().to_owned(),
                subject,
                detail,
            })
        }
        RefusalKind::FireTimeTakenByAnotherRun { run } => {
            AnyRefusal::FireTimeTakenByAnotherRun(FireTimeTakenByAnotherRun {
                run_id: run_id_of(run),
                subject,
                detail,
            })
        }
        RefusalKind::FeedPositionAheadOfReader => {
            AnyRefusal::FeedPositionAheadOfReader(FeedPositionAheadOfReader { subject, detail })
        }
        RefusalKind::ScheduleOwnedByCode => {
            AnyRefusal::ScheduleOwnedByCode(ScheduleOwnedByCode { subject, detail })
        }
        RefusalKind::BatchItemRefused { item, cause } => {
            batch_item_refusal(item.get(), &cause, subject, detail)
        }
        RefusalKind::BatchItemKeyConflict { item, existing } => {
            AnyRefusal::BatchItemKeyConflict(BatchItemKeyConflict {
                item: u32::from(item.get()),
                existing: run_id_of(existing),
                subject,
                detail,
            })
        }
        RefusalKind::BatchItemRunLimitFull { item, limit } => {
            AnyRefusal::BatchItemRunLimitFull(BatchItemRunLimitFull {
                item: u32::from(item.get()),
                limit: limit.as_str().to_owned(),
                subject,
                detail,
            })
        }
        RefusalKind::NotQuarantined => {
            AnyRefusal::NotQuarantined(NotQuarantined { subject, detail })
        }
        RefusalKind::QuarantineNotCurrent { current } => {
            let run = workflow_run_of_subject(&subject);
            AnyRefusal::QuarantineNotCurrent(QuarantineNotCurrent {
                current: current_quarantine_of(current, run.as_ref()),
                subject,
                detail,
            })
        }
        RefusalKind::RerunRefusedSourceCompleted => {
            AnyRefusal::RerunRefusedSourceCompleted(RerunRefusedSourceCompleted { subject, detail })
        }
        RefusalKind::StepNotInGraph => {
            AnyRefusal::StepNotInGraph(StepNotInGraph { subject, detail })
        }
        RefusalKind::FeedGap { lowest_position } => AnyRefusal::FeedGap(FeedGap {
            lowest_position: FeedPosition::of_core(lowest_position),
            subject,
            detail,
        }),
        RefusalKind::IdRangeClosed => AnyRefusal::IdRangeClosed(IdRangeClosed { subject, detail }),
        RefusalKind::WorkerNotFound => {
            AnyRefusal::WorkerNotFound(WorkerNotFound { subject, detail })
        }
        RefusalKind::WorkerAlreadyDeclaredDead { dead_at } => {
            AnyRefusal::WorkerAlreadyDeclaredDead(WorkerAlreadyDeclaredDead {
                dead_at,
                subject,
                detail,
            })
        }
        RefusalKind::ValueErased => AnyRefusal::ValueErased(ValueErased { subject, detail }),
        RefusalKind::RerunRefusedSourceNotEnded => {
            AnyRefusal::RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded { subject, detail })
        }
        RefusalKind::KeyRunEnding { run } => AnyRefusal::KeyRunEnding(KeyRunEnding {
            run_id: WorkflowRunId::of_core(run),
            subject,
            detail,
        }),
        RefusalKind::KeyRunEndedInsideWindow {
            ended_run,
            window_ends_at,
        } => AnyRefusal::KeyRunEndedInsideWindow(KeyRunEndedInsideWindow {
            ended_run: WorkflowRunId::of_core(ended_run),
            window_ends_at,
            subject,
            detail,
        }),
        RefusalKind::KeyRunEndedKeyKeptForever { ended_run } => {
            AnyRefusal::KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever {
                ended_run: WorkflowRunId::of_core(ended_run),
                subject,
                detail,
            })
        }
        RefusalKind::StepNotRecordedYet => {
            AnyRefusal::StepNotRecordedYet(StepNotRecordedYet { subject, detail })
        }
        RefusalKind::GraphNotBuiltYet => {
            AnyRefusal::GraphNotBuiltYet(GraphNotBuiltYet { subject, detail })
        }
        RefusalKind::FeedReaderNotRegistered => {
            AnyRefusal::FeedReaderNotRegistered(FeedReaderNotRegistered { subject, detail })
        }
        // The end of a child step (`NotCompleted`). No operation of the core lists it as the refusal of a call.
        RefusalKind::ChildStepKeptRunning {
            child,
            parent_ended_at,
        } => crate::link::defect(
            format!("{:?}", subject.call),
            format!(
                "the core refused the call with the child run {child:?} that kept running when its parent ended at {parent_ended_at}, which is the end of a child step and no refusal"
            ),
        ),
    }
}

fn subject_of(subject: &core_refusal::RefusalSubject) -> ReasonSubject {
    ReasonSubject {
        call: crate::link::call_name_of_core(subject.call),
        target: match &subject.target {
            SubjectTarget::NoTarget => None,
            SubjectTarget::Run(run) => Some(ReasonTarget::Run(run_id_of(*run))),
            SubjectTarget::Named(named) => Some(ReasonTarget::Named(named_target_of(named))),
            SubjectTarget::SchemaVersions(versions) => {
                Some(ReasonTarget::SchemaVersions(SchemaVersions {
                    found: versions.found,
                    build: versions.build,
                    oldest_served: versions.oldest_served,
                }))
            }
        },
    }
}

pub(crate) fn run_id_of(run: core_refusal::RunId) -> RunId {
    match run {
        core_refusal::RunId::Task(id) => RunId::Task(TaskRunId::of_core(id)),
        core_refusal::RunId::Workflow(id) => RunId::Workflow(WorkflowRunId::of_core(id)),
    }
}

fn named_target_of(named: &core_refusal::NamedTarget) -> NamedTarget {
    NamedTarget {
        kind: match named.kind {
            core_refusal::NameKind::Task => NameKind::Task,
            core_refusal::NameKind::Workflow => NameKind::Workflow,
            core_refusal::NameKind::Schedule => NameKind::Schedule,
            core_refusal::NameKind::Queue => NameKind::Queue,
            core_refusal::NameKind::RunLimit => NameKind::RunLimit,
        },
        name: named.name.as_str().to_owned(),
    }
}

fn run_state_code_of(state: core_refusal::RunStateCode) -> RunStateCode {
    match state {
        core_refusal::RunStateCode::Task(code) => {
            RunStateCode::Task(mirror::task_run_state_code_of_core(code))
        }
        core_refusal::RunStateCode::Workflow(code) => {
            RunStateCode::Workflow(mirror::workflow_run_state_code_of_core(code))
        }
    }
}

fn current_quarantine_of(
    current: core_refusal::CurrentQuarantine,
    run: Option<&WorkflowRunId>,
) -> Option<QuarantineId> {
    match current {
        core_refusal::CurrentQuarantine::Quarantine(id) => Some(match run {
            Some(run) => QuarantineId::of_core_in(run, id),
            None => QuarantineId::of_core(id),
        }),
        core_refusal::CurrentQuarantine::NoQuarantine => None,
    }
}

fn workflow_run_of_subject(subject: &ReasonSubject) -> Option<WorkflowRunId> {
    match &subject.target {
        Some(ReasonTarget::Run(RunId::Workflow(run))) => Some(run.clone()),
        Some(
            ReasonTarget::Run(RunId::Task(_))
            | ReasonTarget::Named(_)
            | ReasonTarget::SchemaVersions(_),
        )
        | None => None,
    }
}

/// The cause of a failed caller statement, as a member of the catalog of the causes.
fn caller_cause_of(cause: core_refusal::CallerStatementCause) -> CallerStatementCause {
    match cause {
        core_refusal::CallerStatementCause::Transient(code) => {
            CallerStatementCause::from(crate::link::transient_code_of_core(code))
        }
        core_refusal::CallerStatementCause::Deploy(code) => {
            CallerStatementCause::from(mirror::deploy_code_of_core(code))
        }
        core_refusal::CallerStatementCause::TransactionAlreadyAborted => {
            CallerStatementCause::TransactionAlreadyAborted
        }
        core_refusal::CallerStatementCause::SqlstateNotClassified => {
            CallerStatementCause::SqlstateNotClassified
        }
        core_refusal::CallerStatementCause::CallerDriverFailed => {
            CallerStatementCause::CallerDriverFailed
        }
    }
}

fn invalid_call(
    code: perennial_core::catalog::InvalidCallCode,
    field: core_refusal::CallField,
    subject: ReasonSubject,
    detail: String,
) -> InvalidCall {
    InvalidCall {
        code: crate::link::invalid_call_code_of_core(code),
        field: field.text(perennial_core::client::ClientFamily::Rust),
        subject,
        detail,
    }
}

fn apply_refused(
    cause: &core_refusal::ApplyRefusedCause,
    subject: ReasonSubject,
    detail: String,
) -> ApplyRefused {
    let cause = match cause {
        core_refusal::ApplyRefusedCause::Deploy(code) => {
            let reason = DeployError {
                code: mirror::deploy_code_of_core(*code),
                subject: subject.clone(),
                detail: detail.clone(),
            };
            ApplyRefusedCause::DeployError(narrowed_or_defect(
                reason.narrow::<ApplyRefusedDeploy>(),
            ))
        }
        core_refusal::ApplyRefusedCause::InvalidCall { code, field } => {
            let reason = invalid_call(*code, *field, subject.clone(), detail.clone());
            ApplyRefusedCause::InvalidCall(narrowed_or_defect(
                reason.narrow::<ApplyRefusedInvalid>(),
            ))
        }
    };
    ApplyRefused {
        cause: Box::new(cause),
        subject,
        detail,
    }
}

/// A reason in the exact code set of its call. A code outside the set is a defect of the core or of the model.
pub(crate) fn narrowed_or_defect<A, B: Reason>(narrowed: Result<A, B>) -> A {
    match narrowed {
        Ok(found) => found,
        Err(outside) => crate::link::defect(
            format!("{:?}", outside.subject().call),
            format!(
                "the core gave the code {}, which the code set of the call does not list",
                outside.code()
            ),
        ),
    }
}

/// A batch item that the core refused on a check of the item: `BatchItemRefused` with the check. The key conflict of
/// an item has its own core refusal.
fn batch_item_refusal(
    item: u16,
    cause: &core_refusal::BatchItemCause,
    subject: ReasonSubject,
    detail: String,
) -> AnyRefusal {
    match cause {
        core_refusal::BatchItemCause::InvalidCall { code, field } => {
            AnyRefusal::BatchItemRefused(BatchItemRefused {
                item: u32::from(item),
                cause: Box::new(invalid_call(*code, *field, subject.clone(), detail.clone())),
                subject,
                detail,
            })
        }
    }
}

/// Why the outcome of a call is unknown, as the client says it.
fn why_unknown_of(why: &CoreWhyUnknown) -> WhyUnknown {
    match why {
        CoreWhyUnknown::ReplyLost => WhyUnknown::ReplyLost,
        CoreWhyUnknown::WorkEndedWithNoAnswer => WhyUnknown::WorkEndedWithNoAnswer,
        CoreWhyUnknown::RepeatRefusedFirstMayArrive {
            refusal,
            final_from,
        } => WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal: refused_repeat_code(*refusal),
            final_from: *final_from,
        },
        CoreWhyUnknown::RepeatRefusedFirstStillRuns { refusal } => {
            WhyUnknown::RepeatRefusedFirstStillRuns {
                refusal: refused_repeat_code(*refusal),
            }
        }
    }
}

/// What refused a repeat while the first copy could still commit: a reason code, or `KeyConflict`
/// (which is an answer, not a reason). Any other code with no reason is a defect.
fn refused_repeat_code(code: core_refusal::RefusalCode) -> RepeatRefusalCode {
    if code == core_refusal::RefusalCode::KeyConflict {
        return RepeatRefusalCode::KeyConflict;
    }
    match mirror::reason_code_of_core(code) {
        Some(code) => RepeatRefusalCode::Reason(code),
        None => crate::link::defect(
            "the refusal of a repeat".to_owned(),
            format!("the core refused a repeat with {code:?}, which no reason has"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use perennial_core::operations::CallName as CoreCallName;
    use perennial_core::refusal::{RefusalSubject, SubjectTarget};

    use super::*;
    use crate::code_sets::{SendReason, SignalReason};

    /// The parts of a core refusal: the core builds a `Refusal` only inside its dispatch, so a test gives the kind and
    /// the subject to the mapping that `any_refusal` runs.
    struct Parts(RefusalKind);

    fn core_refusal(kind: RefusalKind) -> Parts {
        Parts(kind)
    }

    fn any_refusal(parts: Parts) -> AnyRefusal {
        let subject = RefusalSubject {
            call: CoreCallName::Send,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(parts.0, &subject, "detail")
    }

    fn refusal_of<E: FromAnyRefusal>(parts: Parts) -> E {
        from_any(any_refusal(parts))
    }

    #[test]
    fn a_caller_transaction_that_was_already_aborted_keeps_its_own_cause() {
        let cause = caller_cause_of(core_refusal::CallerStatementCause::TransactionAlreadyAborted);
        assert_eq!(cause, CallerStatementCause::TransactionAlreadyAborted);
        let transient = caller_cause_of(core_refusal::CallerStatementCause::Transient(
            perennial_core::catalog::TransientCode::DatabaseUnreachable,
        ));
        assert_ne!(transient, CallerStatementCause::TransactionAlreadyAborted);
    }

    #[test]
    fn a_reused_command_id_is_a_defect_because_the_client_makes_each_id() {
        let caught = std::panic::catch_unwind(|| {
            let _ = any_refusal(core_refusal(RefusalKind::CommandIdReused));
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(
            defect.cause.contains("was used for another command"),
            "{}",
            defect.cause
        );
    }

    #[test]
    fn a_quarantine_not_current_names_the_run_in_its_current_quarantine_id() {
        let id = uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0011);
        let subject = RefusalSubject {
            call: CoreCallName::UnblockWorkflowRun,
            target: SubjectTarget::Run(core_refusal::RunId::Workflow(
                core_refusal::WorkflowRunId::new(id),
            )),
        };
        let event = perennial_core::operations::reads::QuarantineId::from_event_seq(7);
        let kind = RefusalKind::QuarantineNotCurrent {
            current: core_refusal::CurrentQuarantine::Quarantine(event),
        };
        match any_refusal_parts(kind, &subject, "detail") {
            AnyRefusal::QuarantineNotCurrent(reason) => {
                let run = WorkflowRunId::of_core(core_refusal::WorkflowRunId::new(id));
                let want = QuarantineId::of_core_in(&run, event);
                assert_eq!(
                    reason.current.as_ref().map(|q| q.to_string()),
                    Some(want.to_string())
                );
            }
            other => panic!("another variant: {other:?}"),
        }
    }

    #[test]
    fn a_malformed_pattern_refusal_is_the_invalid_call_of_schedule_create_and_change() {
        use perennial_core::catalog::InvalidCallCode;
        use perennial_core::refusal::CallField;
        let kind = RefusalKind::InvalidCall {
            code: InvalidCallCode::TextFormMalformed,
            field: CallField::Pattern,
        };
        let create: crate::code_sets::ScheduleCreateReason = refusal_of(core_refusal(kind.clone()));
        assert_eq!(create.code().text(), "TEXT_FORM_MALFORMED");
        match create {
            crate::code_sets::ScheduleCreateReason::InvalidCall(invalid) => {
                assert_eq!(invalid.field, "pattern");
            }
            other => panic!("another reason: {other:?}"),
        }
        let change: crate::code_sets::ScheduleChangeReason = refusal_of(core_refusal(kind));
        assert_eq!(change.code().text(), "TEXT_FORM_MALFORMED");
        match change {
            crate::code_sets::ScheduleChangeReason::InvalidCall(invalid) => {
                assert_eq!(invalid.field, "pattern");
            }
            other => panic!("another reason: {other:?}"),
        }
    }

    #[test]
    fn a_domain_refusal_becomes_the_reason_of_its_code_in_the_set_of_the_call() {
        let reason: SignalReason = refusal_of(core_refusal(RefusalKind::RunNotFound));
        assert!(matches!(reason, SignalReason::RunNotFound(_)));
        assert_eq!(reason.code(), ReasonCode::RunNotFound);
        assert_eq!(reason.retry(), RetryCondition::Never);
    }

    #[test]
    fn a_transient_code_in_the_exact_set_keeps_its_own_code() {
        let kind =
            RefusalKind::Transient(perennial_core::catalog::TransientCode::DatabaseUnreachable);
        let reason: SendReason = refusal_of(core_refusal(kind));
        assert_eq!(reason.code(), ReasonCode::DatabaseUnreachable);
        assert!(matches!(reason, SendReason::TransientError(_)));
    }

    #[test]
    fn a_code_outside_the_exact_set_is_given_back_and_never_replaced_by_another_code() {
        let kind =
            RefusalKind::Transient(perennial_core::catalog::TransientCode::AppDatabaseUnreachable);
        let any = any_refusal(core_refusal(kind));
        let back = SendReason::from_any(any).expect_err("the code is outside the set of send");
        assert!(matches!(back, AnyRefusal::TransientError(_)));
        assert_eq!(back.variant_name(), "TransientError");
    }

    #[test]
    fn a_refusal_that_the_set_does_not_list_is_a_defect_that_names_the_call_and_the_code() {
        use perennial_core::catalog::TransientCode as CoreCode;
        let cases: [(fn() -> RefusalKind, &str); 3] = [
            (|| RefusalKind::NotQuarantined, "NOT_QUARANTINED"),
            (
                || RefusalKind::Transient(CoreCode::AppDatabaseUnreachable),
                "APP_DATABASE_UNREACHABLE",
            ),
            (|| RefusalKind::ScheduleNameTaken, "ScheduleNameTaken"),
        ];
        for (kind, code) in cases {
            let caught = std::panic::catch_unwind(|| {
                let _: SignalReason = refusal_of(core_refusal(kind()));
            });
            let defect = caught
                .expect_err("a defect")
                .downcast::<crate::PerennialDefect>()
                .expect("the payload is a PerennialDefect");
            assert!(defect.cause.contains(code), "{code}: {}", defect.cause);
            assert!(
                defect.subject == "Send" || code == "ScheduleNameTaken",
                "{code}: {}",
                defect.subject
            );
        }
    }

    #[test]
    fn each_reason_of_an_unknown_outcome_keeps_its_refusal_and_its_time() {
        let final_from = chrono::DateTime::from_timestamp_micros(1_000_001).expect("a time");
        let cases = [
            (CoreWhyUnknown::ReplyLost, WhyUnknown::ReplyLost),
            (
                CoreWhyUnknown::WorkEndedWithNoAnswer,
                WhyUnknown::WorkEndedWithNoAnswer,
            ),
            (
                CoreWhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: core_refusal::RefusalCode::TaskNotRegistered,
                    final_from,
                },
                WhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: RepeatRefusalCode::Reason(ReasonCode::TaskNotRegistered),
                    final_from,
                },
            ),
            (
                CoreWhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: core_refusal::RefusalCode::KeyConflict,
                    final_from,
                },
                WhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: RepeatRefusalCode::KeyConflict,
                    final_from,
                },
            ),
            (
                CoreWhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: core_refusal::RefusalCode::RunLimitFull,
                },
                WhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: RepeatRefusalCode::Reason(ReasonCode::RunLimitFull),
                },
            ),
            (
                CoreWhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: core_refusal::RefusalCode::OptionsOfDefinitionDiffer,
                },
                WhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: RepeatRefusalCode::Reason(ReasonCode::OptionsOfDefinitionDiffer),
                },
            ),
            (
                CoreWhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: core_refusal::RefusalCode::KeyConflict,
                },
                WhyUnknown::RepeatRefusedFirstStillRuns {
                    refusal: RepeatRefusalCode::KeyConflict,
                },
            ),
        ];
        for (of_the_core, of_the_client) in cases {
            assert_eq!(why_unknown_of(&of_the_core), of_the_client);
        }
    }

    #[test]
    fn a_refusal_has_one_form_and_the_form_gives_the_same_refusal_back() {
        let run = core_refusal::RunId::Task(core_refusal::TaskRunId::new(uuid::Uuid::from_u128(9)));
        let lost_call = lost_call_of(perennial_core::operations::LostCallKeying::Unkeyed);
        let cases: [(RefusalKind, fn(&RefusalForm) -> bool); 7] = [
            (RefusalKind::KeyConflict { existing: run }, |form| {
                matches!(form, RefusalForm::KeyConflict { .. })
            }),
            (RefusalKind::ScheduleNameTaken, |form| {
                matches!(form, RefusalForm::ScheduleNameTaken)
            }),
            (
                RefusalKind::OutcomeUnknown {
                    lost_call,
                    why: CoreWhyUnknown::ReplyLost,
                },
                |form| matches!(form, RefusalForm::LostReplyRepeatable { .. }),
            ),
            (RefusalKind::OutcomeUnknownCallAgain, |form| {
                matches!(form, RefusalForm::LostReplySameCall(_))
            }),
            (RefusalKind::OutcomeUnknownReadsTheState, |form| {
                matches!(form, RefusalForm::LostReplyReadsTheState(_))
            }),
            (RefusalKind::OutputAfterLimit, |form| {
                matches!(form, RefusalForm::CoreOnly(_))
            }),
            (RefusalKind::RunNotFound, |form| {
                matches!(form, RefusalForm::Reason(AnyRefusal::RunNotFound(_)))
            }),
        ];
        for (kind, has_its_form) in cases {
            let any = any_refusal(core_refusal(kind));
            let before = format!("{any:?}");
            let form = any.form();
            assert!(has_its_form(&form), "{form:?}");
            assert_eq!(format!("{:?}", AnyRefusal::from(form)), before);
        }
    }

    #[test]
    fn the_end_of_a_child_step_that_comes_as_a_refusal_is_a_defect_that_names_the_call() {
        let caught = std::panic::catch_unwind(|| {
            any_refusal(core_refusal(RefusalKind::ChildStepKeptRunning {
                child: core_refusal::WorkflowRunId::new(uuid::Uuid::from_u128(7)),
                parent_ended_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            }))
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert_eq!(defect.subject, "Send");
        assert!(
            defect.cause.contains("kept running when its parent ended"),
            "{}",
            defect.cause
        );
    }

    #[test]
    fn a_key_conflict_and_a_taken_schedule_name_are_answers_with_their_own_variants() {
        let schedule = any_refusal(core_refusal(RefusalKind::ScheduleNameTaken));
        assert!(matches!(schedule, AnyRefusal::ScheduleNameTaken));
        let run = perennial_core::refusal::RunId::Task(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::nil(),
        ));
        match any_refusal(core_refusal(RefusalKind::KeyConflict { existing: run })) {
            AnyRefusal::KeyConflict {
                existing: RunId::Task(_),
            } => {}
            other => panic!("another variant: {other:?}"),
        }
    }

    fn lost_call_of(
        keying: perennial_core::operations::LostCallKeying,
    ) -> perennial_core::operations::LostCallRecord {
        perennial_core::operations::LostCallRecord::new(
            perennial_core::operations::CallName::Send,
            perennial_core::refusal::BoundedRunIds::new(vec![
                perennial_core::refusal::RunId::Task(perennial_core::refusal::TaskRunId::new(
                    uuid::Uuid::from_u128(9),
                )),
            ])
            .expect("one id"),
            perennial_core::operations::LostCallText::new("text".to_owned()).expect("a short text"),
            keying,
        )
    }

    #[test]
    fn the_retry_of_a_lost_reply_follows_the_keying_that_the_core_recorded() {
        use perennial_core::operations::LostCallKeying;
        let expected = [
            (LostCallKeying::Keyed, RetryCondition::SameCallAgain),
            (LostCallKeying::Unkeyed, RetryCondition::OnlyAsRepeat),
        ];
        for (keying, retry) in expected {
            match any_refusal(core_refusal(RefusalKind::OutcomeUnknown {
                lost_call: lost_call_of(keying),
                why: CoreWhyUnknown::ReplyLost,
            })) {
                AnyRefusal::LostReplyRepeatable { reply, lost_call } => {
                    assert_eq!(reply.retry(), retry, "{keying:?}");
                    assert_eq!(lost_call.run_ids.len(), 1);
                }
                other => panic!("another variant: {other:?}"),
            }
        }
    }

    #[test]
    fn a_keyed_call_that_gets_an_unkeyed_lost_reply_is_a_defect() {
        use perennial_core::operations::LostCallKeying;
        let caught = std::panic::catch_unwind(|| {
            let AnyRefusal::LostReplyRepeatable { reply, .. } =
                any_refusal(core_refusal(RefusalKind::OutcomeUnknown {
                    why: CoreWhyUnknown::ReplyLost,
                    lost_call: lost_call_of(LostCallKeying::Unkeyed),
                }))
            else {
                panic!("a lost reply of the repeat form");
            };
            let _ = reply.into_same_call();
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(defect.cause.contains("OnlyAsRepeat"), "{}", defect.cause);
    }

    #[test]
    fn a_lost_reply_with_a_call_again_repair_keeps_that_retry_value() {
        match any_refusal(core_refusal(RefusalKind::OutcomeUnknownCallAgain)) {
            AnyRefusal::LostReplySameCall(reply) => {
                assert_eq!(reply.retry(), RetryCondition::SameCallAgain);
                assert_eq!(reply.code(), ReasonCode::LostReply);
            }
            other => panic!("another variant: {other:?}"),
        }
    }

    #[test]
    fn each_refusal_without_a_reason_in_the_model_keeps_its_own_core_only_variant() {
        let cases = [
            (RefusalKind::OutputAfterLimit, "OutputAfterLimit"),
            (RefusalKind::InlineStepHasNoOutput, "InlineStepHasNoOutput"),
        ];
        for (kind, name) in cases {
            match any_refusal(core_refusal(kind)) {
                AnyRefusal::CoreOnly(found) => assert_eq!(found.code_name(), name),
                other => panic!("{name}: another variant: {other:?}"),
            }
        }
    }

    #[test]
    fn a_run_that_ended_keeps_its_end_and_time() {
        let at = chrono::Utc::now();
        let kind = RefusalKind::RunAlreadyEnded {
            end: perennial_core::catalog::RunEndKind::Cancelled,
            ended_at: at,
        };
        let reason: SignalReason = refusal_of(core_refusal(kind));
        match reason {
            SignalReason::RunAlreadyEnded(ended) => {
                assert_eq!(ended.end, RunEndKind::Cancelled);
                assert_eq!(ended.ended_at, at);
            }
            other => panic!("another reason: {other:?}"),
        }
    }
}
