//! The shared steps of every call.
//!
//! [`dispatch`] runs an operation under the fault seam of its client, maps its
//! failure to a [`Refusal`] with the subject of the call, and checks that the
//! refusal is one that the call may answer. A defect is raised. The guards of
//! a client and its lazy connect run before `dispatch`, in the client.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::call_in_place::{AppCall, CallOf};
use crate::operations::operation::Tried;
use crate::operations::repair::beside_earlier_call;
use crate::operations::{
    CallCopy, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_model::catalog::{CodeEnum, DeployCode, TransientCode};
use perennial_core_model::core::crash_points::CrashPoint;
use perennial_core_model::core::fault_seam::{CrashOr, FaultSeam, LostReplyArm};
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure,
    PerennialDefect, Refusal, RefusalCode, RefusalDetail, RefusalKind, RefusalSubject,
};
use perennial_core_store::broker::connected::Connected;

/// How the apply of an operation ended, before the shared steps judge it.
#[derive(Debug)]
pub(crate) enum Applied<A> {
    Answered(A),
    Crashed(CrashPoint),
    Failed(Failure),
}

/// How one try of an operation ended under the fault seam.
#[derive(Debug)]
pub(crate) enum TryEnd<A> {
    /// The apply ended; the shared steps judge it.
    Applied(Applied<A>),
    /// The try wrote nothing, and the call builds its operation again
    /// ([`Tried::BuildAgain`]).
    BuildAgain,
}

/// How a dispatched call ended.
#[derive(Debug)]
pub(crate) enum Dispatched<A> {
    /// The call ended with its answer or its refusal.
    Ended(Result<A, Refusal>),
    /// Nothing is written, and no try is left open. The call builds its
    /// operation again, with a read of the registry, and dispatches that value
    /// as a new first copy ([`Tried::BuildAgain`]).
    BuildAgain,
}

/// The detail of the answer that a lost reply gives.
const LOST_REPLY_DETAIL: &str = "the reply of the call was lost";

/// The refusal codes that one copy of a call may answer: the call's slice,
/// plus `OutcomeUnknowable` when the caller ran a repeat copy. `Copy` so
/// checking never allocates a `Vec<RefusalCode>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AllowedRefusals<'a> {
    listed: &'a [RefusalCode],
    extra_outcome_unknowable: bool,
}

impl<'a> AllowedRefusals<'a> {
    /// Allows only the `listed` refusal codes.
    pub(crate) const fn of_slice(listed: &'a [RefusalCode]) -> Self {
        Self {
            listed,
            extra_outcome_unknowable: false,
        }
    }

    /// Allows `listed`, plus `OutcomeUnknowable` for [`CallCopy::Repeat`].
    pub(crate) const fn of_copy(copy: CallCopy, listed: &'a [RefusalCode]) -> Self {
        Self {
            listed,
            extra_outcome_unknowable: matches!(copy, CallCopy::Repeat),
        }
    }

    /// Whether `code` is permitted for this call copy.
    pub(crate) fn contains(self, code: RefusalCode) -> bool {
        (self.extra_outcome_unknowable && code == RefusalCode::OutcomeUnknowable)
            || self.listed.contains(&code)
    }
}

impl<'a> From<&'a [RefusalCode]> for AllowedRefusals<'a> {
    fn from(listed: &'a [RefusalCode]) -> Self {
        Self::of_slice(listed)
    }
}

/// Lazy refusal metadata passed into [`settle`] so an unarmed happy-path answer
/// never allocates `RefusalSubject` or `LostReplyRepair`. Owned and `Send` so
/// futures stay `Send` without requiring `Sync`.
pub(crate) trait SettleMeta: Send {
    fn subject(&self) -> RefusalSubject;
    fn into_lost_kind(self) -> RefusalKind;
}

/// Lazy [`SettleMeta`] of a call that still has its operation.
pub(crate) struct CallSettleMeta<'a>(pub(crate) &'a mut dyn AppCall);

impl SettleMeta for CallSettleMeta<'_> {
    fn subject(&self) -> RefusalSubject {
        RefusalSubject {
            call: self.0.facts().call,
            target: self.0.target(),
        }
    }

    fn into_lost_kind(self) -> RefusalKind {
        lost_reply_kind(self.0.lost_reply())
    }
}

/// Eager [`SettleMeta`] for callers that consumed the operation before calling
/// [`settle`].
pub(crate) struct ReadySettleMeta {
    pub(crate) subject: RefusalSubject,
    pub(crate) lost_kind: RefusalKind,
}

impl SettleMeta for ReadySettleMeta {
    fn subject(&self) -> RefusalSubject {
        self.subject.clone()
    }

    fn into_lost_kind(self) -> RefusalKind {
        self.lost_kind
    }
}

/// The class that a lost reply of an operation answers. Takes `repair` by value
/// so a repeat record moves without cloning its run-id vector.
pub(crate) fn lost_reply_kind(repair: LostReplyRepair) -> RefusalKind {
    match repair {
        LostReplyRepair::ReadOnly => RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        LostReplyRepair::CallAgain => RefusalKind::OutcomeUnknownCallAgain,
        LostReplyRepair::ReadsTheState => RefusalKind::OutcomeUnknownReadsTheState,
        LostReplyRepair::Repeat(record) => RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record,
        },
    }
}

/// The class that a lost reply of a call in the caller's transaction
/// answers: the caller's connection is lost, and its transaction with it.
pub(crate) fn lost_caller_reply_kind() -> RefusalKind {
    RefusalKind::CallerTransactionFailed {
        cause: CallerStatementCause::Transient(TransientCode::DatabaseConnectionLost),
    }
}

/// The defect of a failure of the shared steps themselves.
fn dispatch_defect(cause: DefectCause) -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause,
    }
    .raise()
}

/// The end of a try that gave `tried`. A crash point that the plan of `faults`
/// arms after the commit of the call takes the place of an answer. A try that
/// asks for a new build committed nothing, so no such point follows it.
fn end_of_try(tried: Tried<()>, call: CallName, faults: &FaultSeam) -> TryEnd<()> {
    match (tried, faults) {
        (Tried::BuildAgain, _) => TryEnd::BuildAgain,
        (Tried::Answered(answer), FaultSeam::Production) => {
            TryEnd::Applied(Applied::Answered(answer))
        }
        (Tried::Answered(answer), FaultSeam::TestRuntime(hooks)) => {
            match hooks.crash_after_commit(call) {
                Some(point) => TryEnd::Applied(Applied::Crashed(point)),
                None => TryEnd::Applied(Applied::Answered(answer)),
            }
        }
    }
}

/// Runs the try `future` of `call` ([`AppCall::run_try`], [`AppCall::run_once`]) under the fault
/// seam. A crash is caught by the seam and reported as [`Applied::Crashed`].
pub(crate) async fn apply_future_under_seam(
    future: OperationFuture<'_, Tried<()>>,
    call: CallName,
    faults: &FaultSeam,
) -> TryEnd<()> {
    match faults {
        FaultSeam::Production => match future.await {
            Ok(tried) => end_of_try(tried, call, faults),
            Err(failure) => TryEnd::Applied(Applied::Failed(failure)),
        },
        FaultSeam::TestRuntime(hooks) => {
            let mut tried = None;
            let run = Box::pin(async {
                tried = Some(future.await?);
                Ok(())
            });
            let ran = hooks.guard_crash(run).await;
            match (ran, tried) {
                (Ok(CrashOr::Completed(())), Some(tried)) => end_of_try(tried, call, faults),
                (Ok(CrashOr::Completed(())), None) => raise_try_not_run(),
                (Ok(CrashOr::Crashed(point)), _) => TryEnd::Applied(Applied::Crashed(point)),
                (Err(failure), _) => TryEnd::Applied(Applied::Failed(failure)),
            }
        }
    }
}

/// The defect of a hook that reports a completed call and did not run it.
pub(crate) fn raise_try_not_run() -> ! {
    dispatch_defect(DefectCause::ContractBroken {
        what: ContractDefect::FaultSeamRanNoCall,
    })
}

/// Applies an armed test-runtime lost reply to the outcome of a try.
/// `lost_kind` is evaluated only when a lost reply is actually armed.
pub(crate) fn lose_armed_reply<A>(
    try_end: TryEnd<A>,
    call: CallName,
    faults: &FaultSeam,
    lost_kind: impl FnOnce() -> RefusalKind,
) -> TryEnd<A> {
    match try_end {
        TryEnd::Applied(Applied::Answered(answer)) => match faults.take_lost_reply(call) {
            LostReplyArm::NotArmed => TryEnd::Applied(Applied::Answered(answer)),
            LostReplyArm::ArmedForNextTry | LostReplyArm::ArmedUntilGiveUp => {
                drop(answer);
                TryEnd::Applied(Applied::Failed(Failure::refused(
                    lost_kind(),
                    LOST_REPLY_DETAIL,
                )))
            }
        },
        other
        @ (TryEnd::Applied(Applied::Crashed(_) | Applied::Failed(_)) | TryEnd::BuildAgain) => other,
    }
}

/// Records the failure `cause` of the progress write at `subject`: a log
/// record with the call, the target and the cause. It changes nothing else:
/// the call answers success.
fn record_progress_write_failure(subject: &RefusalSubject, cause: &RefusalKind, detail: &str) {
    tracing::warn!(
        call = subject.call.wire_value(),
        target_run = ?subject.target,
        cause = cause.code().wire_value(),
        "a progress write failed and was not kept: {detail}",
    );
}

/// Whether the refusal `kind` is a defect of the code that a progress write
/// still raises: an argument the call refuses (`InvalidCall`), or a value over
/// its registered size limit.
fn is_size_limit_defect(kind: &RefusalKind) -> bool {
    matches!(
        kind,
        RefusalKind::InvalidCall { .. } | RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit)
    )
}

/// Why a call has no answer of its try to give, with what its judgement needs. It names
/// neither the answer type nor the operation, so its judgement is compiled once, not for
/// each operation.
enum Unanswered {
    /// The reply is lost: `kind` is the class that a lost reply of the call answers.
    ReplyLost {
        subject: RefusalSubject,
        kind: RefusalKind,
    },
    Failed {
        subject: RefusalSubject,
        failure: Failure,
    },
}

impl Unanswered {
    fn reply_lost(meta: impl SettleMeta) -> Self {
        Self::ReplyLost {
            subject: meta.subject(),
            kind: meta.into_lost_kind(),
        }
    }
}

/// The refusal of a call that is no progress write. A defect is raised; a refusal outside
/// `allowed` is the defect [`DefectCause::RefusalOutsideCallContract`].
#[inline(never)]
fn refusal_of_call(unanswered: Unanswered, allowed: AllowedRefusals<'_>) -> Refusal {
    match unanswered {
        Unanswered::ReplyLost { subject, kind } => {
            Refusal::new(kind, subject, RefusalDetail::new(LOST_REPLY_DETAIL))
        }
        Unanswered::Failed { subject, failure } => refusal_of_failure(failure, subject, allowed),
    }
}

/// Records why a progress write was not kept. Its call then answers success.
///
/// Errors: the refusal of a value over its registered size limit, or of an argument that the
/// call refuses. A defect is raised.
#[inline(never)]
fn record_unkept_progress_write(
    unanswered: Unanswered,
    allowed: AllowedRefusals<'_>,
) -> Result<(), Refusal> {
    match unanswered {
        Unanswered::ReplyLost { subject, kind } => {
            record_progress_write_failure(&subject, &kind, LOST_REPLY_DETAIL);
            Ok(())
        }
        Unanswered::Failed {
            subject,
            failure: Failure::Refused { kind, detail, .. },
        } if !is_size_limit_defect(&kind) => {
            record_progress_write_failure(&subject, &kind, detail.as_str());
            Ok(())
        }
        Unanswered::Failed { subject, failure } => {
            Err(refusal_of_failure(failure, subject, allowed))
        }
    }
}

/// Recovers the test runtime of `faults` after the crash at `point`. A production client has
/// no crash point. A recovery that fails is the defect
/// [`DefectCause::TestRuntimeRecoveryFailed`], raised.
async fn recover_after_crash(point: CrashPoint, faults: &FaultSeam) {
    if let FaultSeam::TestRuntime(hooks) = faults {
        if hooks.recover_after_crash(point).await.is_err() {
            dispatch_defect(DefectCause::TestRuntimeRecoveryFailed);
        }
    }
}

/// The judgement of an applied operation: the success, the lost reply form,
/// or the refusal of the call. A defect is raised; a refusal outside
/// `allowed` is the defect [`DefectCause::RefusalOutsideCallContract`].
///
/// `meta` is evaluated only when a reply is lost, a crash occurs, or the
/// operation fails — never on an unarmed happy-path answer.
///
/// Every call keeps its answer itself, so the shared steps judge an `Applied<()>`, and no
/// operation has a copy of this function. The judgement of a call with no answer is in
/// [`refusal_of_call`] and [`record_unkept_progress_write`].
pub(crate) async fn settle<A, M: SettleMeta>(
    applied: Applied<A>,
    call: CallName,
    meta: M,
    allowed: AllowedRefusals<'_>,
    faults: &FaultSeam,
    progress: Option<fn() -> A>,
) -> Result<A, Refusal> {
    let (answer, unanswered) = match applied {
        Applied::Answered(answer) => match faults.take_lost_reply(call) {
            LostReplyArm::NotArmed => return Ok(answer),
            LostReplyArm::ArmedForNextTry | LostReplyArm::ArmedUntilGiveUp => {
                (Some(answer), Unanswered::reply_lost(meta))
            }
        },
        Applied::Crashed(point) => {
            recover_after_crash(point, faults).await;
            (None, Unanswered::reply_lost(meta))
        }
        Applied::Failed(failure) => {
            let subject = meta.subject();
            (None, Unanswered::Failed { subject, failure })
        }
    };
    match progress {
        None => Err(refusal_of_call(unanswered, allowed)),
        Some(answered) => {
            record_unkept_progress_write(unanswered, allowed)?;
            Ok(answer.unwrap_or_else(answered))
        }
    }
}

/// The refusal of a failure of a call: the failure with the subject of the
/// call. A defect is raised; a refusal outside `allowed` is the defect
/// [`DefectCause::RefusalOutsideCallContract`].
pub(crate) fn refusal_of_failure<'a>(
    failure: Failure,
    subject: RefusalSubject,
    allowed: impl Into<AllowedRefusals<'a>>,
) -> Refusal {
    let allowed = allowed.into();
    match failure {
        Failure::Defect(defect) => defect.raise(),
        Failure::Refused {
            kind,
            detail,
            target,
        } => match allowed.contains(kind.code()) {
            true => {
                let subject = RefusalSubject {
                    call: subject.call,
                    target: target.unwrap_or(subject.target),
                };
                Refusal::new(kind, subject, detail)
            }
            false => dispatch_defect(DefectCause::RefusalOutsideCallContract { code: kind.code() }),
        },
    }
}

/// The judgement of a first copy of a call that has an id of its own, when the
/// record of its id is already swept: the clock of the client is behind the
/// sweep mark of the request records. The first copy cannot be a repeat of a
/// lost call, so `OutcomeUnknowable` is not its answer: it answers
/// `CLIENT_CLOCK_SKEW_TOO_LARGE`, as a send does. A repeat keeps
/// `OutcomeUnknowable`, and so does the call `repeat` itself: it runs the
/// repeat copy of the lost call. Every other outcome is unchanged. Pure.
///
/// `repair` is evaluated only when `applied` is `OutcomeUnknowable` on a first
/// copy of a non-repeat call.
pub(crate) fn first_copy_of_a_clock_behind<A>(
    applied: Applied<A>,
    call: CallName,
    mode: CallMode,
    repair: impl FnOnce() -> LostReplyRepair,
) -> Applied<A> {
    match (mode.copy, applied) {
        (
            CallCopy::First,
            Applied::Failed(Failure::Refused {
                kind: kind @ RefusalKind::OutcomeUnknowable { .. },
                detail,
                target,
            }),
        ) if call != CallName::Repeat => match repair() {
            LostReplyRepair::Repeat(_) | LostReplyRepair::ReadsTheState => {
                Applied::Failed(Failure::Refused {
                    kind: RefusalKind::Deploy(DeployCode::ClientClockSkewTooLarge),
                    detail,
                    target,
                })
            }
            LostReplyRepair::ReadOnly | LostReplyRepair::CallAgain => {
                Applied::Failed(Failure::Refused {
                    kind,
                    detail,
                    target,
                })
            }
        },
        (_, applied) => applied,
    }
}

/// Runs `op` on `on` as `mode` says and answers its success or its refusal.
///
/// Steps, in order: the crash plan wraps the apply (a test runtime only); the
/// apply runs; a crash recovers the runtime and answers the lost reply form of
/// the operation; a success with a lost reply armed for the call answers the
/// lost reply form; a refusal gets the subject of the call and must be one of
/// `O::REFUSALS`; a fault of the database that stopped a repeat before it
/// looked for its lost call answers that the outcome of that call is unknown
/// ([`beside_earlier_call`]). Writes nothing itself. A defect panics with a
/// [`PerennialDefect`] payload; the process never returns it.
///
/// This is the one try of a call that cannot build its operation again (a call
/// of an attempt). Its caller builds `op` with a read of the registry, so a try
/// that asks for a new build is the defect `NewBuildAskedWhereNoneFollows`.
pub(crate) async fn dispatch<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
) -> Result<O::Answer, Refusal> {
    let mut call = CallOf::built(op);
    let answered = dispatch_once(on, &mut call, mode, faults)
        .await
        .map(|()| call.into_answer());
    #[cfg(any(test, feature = "test-support"))]
    crate::operations_test_support::code_sets::refusal_of_type_must_be_in_the_model::<O, _>(
        &answered,
    );
    answered
}

/// The steps of [`dispatch`]. They name no type of an operation, so they are compiled once.
/// After `Ok(())` the call has its answer ([`CallOf::into_answer`]).
async fn dispatch_once(
    on: &Connected,
    call: &mut dyn AppCall,
    mode: CallMode,
    faults: &FaultSeam,
) -> Result<(), Refusal> {
    let facts = call.facts();
    // The one try takes the operation, so these are read before it.
    let subject = RefusalSubject {
        call: facts.call,
        target: call.target(),
    };
    let repair = call.lost_reply();
    let earlier = call.earlier_call();
    let applied = match apply_future_under_seam(call.run_once(on, mode), facts.call, faults).await {
        TryEnd::BuildAgain => new_build_asked_where_none_follows(),
        TryEnd::Applied(applied) => {
            first_copy_of_a_clock_behind(applied, facts.call, mode, || repair.clone())
        }
    };
    if !matches!(applied, Applied::Answered(())) {
        // The process crashed after the commit.
        call.drop_answer();
    }
    settle(
        applied,
        facts.call,
        ReadySettleMeta {
            subject,
            lost_kind: lost_reply_kind(repair),
        },
        AllowedRefusals::of_slice(facts.refusals),
        faults,
        facts.on_failure.progress(),
    )
    .await
    .map_err(|refusal| beside_earlier_call(refusal, &earlier))
}

/// The defect of a new build that an operation asked for in a call that builds
/// none.
pub(crate) fn new_build_asked_where_none_follows() -> ! {
    dispatch_defect(DefectCause::ContractBroken {
        what: ContractDefect::NewBuildAskedWhereNoneFollows,
    })
}
