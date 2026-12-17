//! The conversion of a core refusal into the v9 refusal struct of the same code, and from it into the refusal enum of
//! one call.
//!
//! The core answers one `Refusal` whose code lies in the union of its operation (`REFUSALS`). Each v9 call enum picks
//! the struct by code. A refusal that no variant of the enum holds is a defect of the core or of this client: it
//! panics with a [`HorsiesDefect`].

use horsies_core::refusal as core_refusal;
use horsies_core::refusal::{RefusalKind, SubjectTarget};

use crate::mirror;
use crate::results::*;
use crate::runs::*;

/// Every refusal struct of v9, by its name.
#[derive(Debug, Clone)]
pub(crate) enum AnyRefusal {
    TransientError(TransientError),
    DeployError(DeployError),
    InvalidCall(InvalidCall),
    OutcomeUnknown(OutcomeUnknown<EncodedValue>),
    KeyConflict(KeyConflict),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun),
    GraphRunRefusesEndRequest(GraphRunRefusesEndRequest),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    ScheduleNameTaken(ScheduleNameTaken),
    StepLimitReached(StepLimitReached),
    RerunSourceIsChild(RerunSourceIsChild),
    TokenOfAnotherRun(TokenOfAnotherRun),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    CommandOnOwnRun(CommandOnOwnRun),
    NewSegmentWithOpenSteps(NewSegmentWithOpenSteps),
    VersionMoveOfGraphRun(VersionMoveOfGraphRun),
    VersionMoveChangesRunLimit(VersionMoveChangesRunLimit),
    VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal),
    FireTimeTakenByAnotherRun(FireTimeTakenByAnotherRun),
    FeedPositionAheadOfReader(FeedPositionAheadOfReader),
    ScheduleOwnedByCode(ScheduleOwnedByCode),
    BatchItemRefused(BatchItemRefused),
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunAlreadyEnded(RunAlreadyEnded),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    AttemptLostClaim(AttemptLostClaim),
    OutputAfterLimit(OutputAfterLimit),
    InlineStepHasNoOutput(InlineStepHasNoOutput),
    SignalAlreadyReplied(SignalAlreadyReplied),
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
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
    OutcomeUnknowable(OutcomeUnknowable),
    CallerTransactionFailed(CallerTransactionFailed),
}

/// A refusal type that is built from one `AnyRefusal`: a struct (by its variant), or an enum of structs (by the first
/// variant that takes it).
pub(crate) trait FromAnyRefusal: Sized {
    /// Answers the value, or gives `any` back when this type holds no such refusal.
    fn from_any(any: AnyRefusal, repairs: &Repairs<'_>) -> Result<Self, AnyRefusal>;
}

macro_rules! struct_from_any {
    ($($name:ident),* $(,)?) => {$(
        impl FromAnyRefusal for $name {
            fn from_any(any: AnyRefusal, _repairs: &Repairs<'_>) -> Result<Self, AnyRefusal> {
                match any {
                    AnyRefusal::$name(found) => Ok(found),
                    other => Err(other),
                }
            }
        }
    )*};
}

struct_from_any!(
    TransientError,
    DeployError,
    InvalidCall,
    KeyConflict,
    RunOfAnotherDefinition,
    TaskRunIsStepOfWorkflowRun,
    GraphRunRefusesEndRequest,
    SignalDedupKeyConflict,
    ScheduleNameTaken,
    StepLimitReached,
    RerunSourceIsChild,
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    CommandOnOwnRun,
    NewSegmentWithOpenSteps,
    VersionMoveOfGraphRun,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    FireTimeTakenByAnotherRun,
    FeedPositionAheadOfReader,
    ScheduleOwnedByCode,
    BatchItemRefused,
    RunNotFound,
    RunDroppedByRetention,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    AttemptLostClaim,
    OutputAfterLimit,
    InlineStepHasNoOutput,
    SignalAlreadyReplied,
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
    OutcomeUnknownCallAgain,
    OutcomeUnknowable,
    CallerTransactionFailed
);

impl<S: 'static> FromAnyRefusal for OutcomeUnknown<S> {
    fn from_any(any: AnyRefusal, repairs: &Repairs<'_>) -> Result<Self, AnyRefusal> {
        match any {
            AnyRefusal::OutcomeUnknown(found) => Ok(found.repairable_by(repairs.of_type::<S>())),
            other => Err(other),
        }
    }
}

/// The repair that the call of a refusal attaches to an `OutcomeUnknown` that it may answer: how the answer of the
/// repeat of its lost call becomes the success value `S` of the call.
pub(crate) struct Repairs<'a> {
    erased: Option<&'a dyn std::any::Any>,
}

impl<'a> Repairs<'a> {
    /// A call that answers no `OutcomeUnknown`.
    pub(crate) fn none() -> Repairs<'static> {
        Repairs { erased: None }
    }

    pub(crate) fn of<S: 'static>(repair: &'a crate::repair::Repair<S>) -> Repairs<'a> {
        Repairs {
            erased: Some(repair),
        }
    }

    fn of_type<S: 'static>(&self) -> Option<crate::repair::Repair<S>> {
        self.erased
            .and_then(|erased| erased.downcast_ref::<crate::repair::Repair<S>>())
            .cloned()
    }
}

/// The v9 refusal of `refusal`. Pure.
pub(crate) fn any_refusal(refusal: core_refusal::Refusal) -> AnyRefusal {
    let subject = subject_of(&refusal.subject);
    let detail = refusal.detail.as_str().to_owned();
    match refusal.kind {
        RefusalKind::Transient(code) => AnyRefusal::TransientError(TransientError {
            code: mirror::transient_code_of_core(code),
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
        RefusalKind::KeyConflict { existing } => AnyRefusal::KeyConflict(KeyConflict {
            existing: run_id_of(existing),
            subject,
            detail,
        }),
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
        RefusalKind::GraphRunRefusesEndRequest => {
            AnyRefusal::GraphRunRefusesEndRequest(GraphRunRefusesEndRequest { subject, detail })
        }
        RefusalKind::SignalDedupKeyConflict { first_sent_at } => {
            AnyRefusal::SignalDedupKeyConflict(SignalDedupKeyConflict {
                first_sent_at,
                subject,
                detail,
            })
        }
        RefusalKind::ScheduleNameTaken => {
            AnyRefusal::ScheduleNameTaken(ScheduleNameTaken { subject, detail })
        }
        RefusalKind::RunNotFound => AnyRefusal::RunNotFound(RunNotFound { subject, detail }),
        RefusalKind::RunDroppedByRetention => {
            AnyRefusal::RunDroppedByRetention(RunDroppedByRetention { subject, detail })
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
            AnyRefusal::OutputAfterLimit(OutputAfterLimit { subject, detail })
        }
        RefusalKind::InlineStepHasNoOutput => {
            AnyRefusal::InlineStepHasNoOutput(InlineStepHasNoOutput { subject, detail })
        }
        RefusalKind::SignalAlreadyReplied { replied_at } => {
            AnyRefusal::SignalAlreadyReplied(SignalAlreadyReplied {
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
        RefusalKind::StepLimitReached { steps } => AnyRefusal::StepLimitReached(StepLimitReached {
            steps,
            subject,
            detail,
        }),
        RefusalKind::ApplyRefused { cause } => {
            AnyRefusal::ApplyRefused(apply_refused(&cause, subject, detail))
        }
        RefusalKind::OutcomeUnknown { lost_call } => {
            AnyRefusal::OutcomeUnknown(outcome_unknown(&lost_call, subject, detail))
        }
        RefusalKind::OutcomeUnknownCallAgain => {
            AnyRefusal::OutcomeUnknownCallAgain(OutcomeUnknownCallAgain { subject, detail })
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
        RefusalKind::NewSegmentWithOpenSteps { open_steps } => {
            AnyRefusal::NewSegmentWithOpenSteps(NewSegmentWithOpenSteps {
                open_steps,
                subject,
                detail,
            })
        }
        RefusalKind::VersionMoveOfGraphRun => {
            AnyRefusal::VersionMoveOfGraphRun(VersionMoveOfGraphRun { subject, detail })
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
                run: run_id_of(run),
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
            AnyRefusal::BatchItemRefused(batch_item_refused(item.get(), &cause, subject, detail))
        }
        RefusalKind::BatchItemKeyConflict { item, existing } => {
            // The v9 client reports the key conflict of an item inside
            // `BatchItemRefused`; its own surface follows the model later.
            AnyRefusal::BatchItemRefused(BatchItemRefused {
                item: u32::from(item.get()),
                cause: BatchItemCause::KeyConflict(KeyConflict {
                    existing: run_id_of(existing),
                    subject: subject.clone(),
                    detail: detail.clone(),
                }),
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
            AnyRefusal::QuarantineNotCurrent(QuarantineNotCurrent {
                current: current_quarantine_of(current),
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
            run: WorkflowRunId::of_core(run),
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
        // No call answers this reason: a released child step reaches the client as a step
        // outcome, never as a refusal.
        RefusalKind::ChildStepReleased { .. } => crate::link::defect(
            format!("{:?}", subject.call),
            format!("the core answered ChildStepReleased as a refusal: {detail}"),
        ),
    }
}

/// The refusal that a call answers: the enum `E` of the call, from the core refusal. A refusal outside the enum is a
/// defect.
pub(crate) fn refusal_of<E: FromAnyRefusal>(refusal: core_refusal::Refusal) -> E {
    refusal_of_with(refusal, &Repairs::none())
}

/// Converts an already-mapped [`AnyRefusal`] into `E` with no attached repair.
pub(crate) fn from_any<E: FromAnyRefusal>(any: AnyRefusal) -> E {
    match E::from_any(any, &Repairs::none()) {
        Ok(found) => found,
        Err(rest) => crate::link::defect(
            "refusal_map".to_owned(),
            format!("the core answered a refusal that this call does not list ({rest:?})"),
        ),
    }
}

/// The refusal that a call answers when it may answer an `OutcomeUnknown` whose success value is `S`: the lost call is
/// repaired by `repair`.
pub(crate) fn refusal_of_repairable<E: FromAnyRefusal, S: 'static>(
    refusal: core_refusal::Refusal,
    repair: &crate::repair::Repair<S>,
) -> E {
    refusal_of_with(refusal, &Repairs::of(repair))
}

fn refusal_of_with<E: FromAnyRefusal>(refusal: core_refusal::Refusal, repairs: &Repairs<'_>) -> E {
    let call = refusal.subject.call;
    let code = refusal.code();
    match E::from_any(any_refusal(refusal), repairs) {
        Ok(found) => found,
        Err(rest) => crate::link::defect(
            format!("{call:?}"),
            format!("the core answered {code:?}, which the refusals of this call do not list ({rest:?})"),
        ),
    }
}

fn subject_of(subject: &core_refusal::RefusalSubject) -> RefusalSubject {
    RefusalSubject {
        call: mirror::call_name_of_core(subject.call),
        target: match &subject.target {
            SubjectTarget::NoTarget => None,
            SubjectTarget::Run(run) => Some(RefusalTarget::Run(run_id_of(*run))),
            SubjectTarget::Named(named) => Some(RefusalTarget::Named(named_target_of(named))),
            SubjectTarget::SchemaVersions(versions) => {
                Some(RefusalTarget::SchemaVersions(SchemaVersions {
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

fn current_quarantine_of(current: core_refusal::CurrentQuarantine) -> Option<QuarantineId> {
    match current {
        core_refusal::CurrentQuarantine::Quarantine(id) => Some(QuarantineId::of_core(id)),
        core_refusal::CurrentQuarantine::NoQuarantine => None,
    }
}

fn caller_cause_of(cause: core_refusal::CallerStatementCause) -> CallerStatementCause {
    match cause {
        core_refusal::CallerStatementCause::Transient(code) => {
            CallerStatementCause::Transient(mirror::transient_code_of_core(code))
        }
        core_refusal::CallerStatementCause::Deploy(code) => {
            CallerStatementCause::Deploy(mirror::deploy_code_of_core(code))
        }
        core_refusal::CallerStatementCause::TransactionAlreadyAborted => {
            CallerStatementCause::TransactionAlreadyAborted
        }
    }
}

fn invalid_call(
    code: horsies_core::catalog::InvalidCallCode,
    field: core_refusal::CallField,
    subject: RefusalSubject,
    detail: String,
) -> InvalidCall {
    InvalidCall {
        code: mirror::invalid_call_code_of_core(code),
        field: field.text(horsies_core::client::ClientFamily::Rust),
        subject,
        detail,
    }
}

fn apply_refused(
    cause: &core_refusal::ApplyRefusedCause,
    subject: RefusalSubject,
    detail: String,
) -> ApplyRefused {
    let cause = match cause {
        core_refusal::ApplyRefusedCause::Deploy(code) => {
            ApplyRefusedCause::DeployError(DeployError {
                code: mirror::deploy_code_of_core(*code),
                subject: subject.clone(),
                detail: detail.clone(),
            })
        }
        core_refusal::ApplyRefusedCause::InvalidCall { code, field } => {
            ApplyRefusedCause::InvalidCall(invalid_call(
                *code,
                *field,
                subject.clone(),
                detail.clone(),
            ))
        }
    };
    ApplyRefused {
        cause,
        subject,
        detail,
    }
}

fn batch_item_refused(
    item: u16,
    cause: &core_refusal::BatchItemCause,
    subject: RefusalSubject,
    detail: String,
) -> BatchItemRefused {
    let cause = match cause {
        core_refusal::BatchItemCause::InvalidCall { code, field } => BatchItemCause::InvalidCall(
            invalid_call(*code, *field, subject.clone(), detail.clone()),
        ),
    };
    BatchItemRefused {
        item: u32::from(item),
        cause,
        subject,
        detail,
    }
}

fn outcome_unknown(
    lost: &horsies_core::operations::LostCallRecord,
    subject: RefusalSubject,
    detail: String,
) -> OutcomeUnknown<EncodedValue> {
    OutcomeUnknown::of_lost_call(
        lost.new_runs()
            .ids()
            .iter()
            .copied()
            .map(run_id_of)
            .collect(),
        subject,
        detail,
        lost.text().as_str().to_owned(),
    )
}

/// The refusal `E` of a call from a refusal that the client itself found (a value it refuses before the core).
pub(crate) fn any_refusal_of_struct<E: FromAnyRefusal>(any: AnyRefusal) -> E {
    match E::from_any(any, &Repairs::none()) {
        Ok(found) => found,
        Err(rest) => crate::link::defect(
            "call".to_owned(),
            format!("the refusal {rest:?} is outside the refusals of its call"),
        ),
    }
}
