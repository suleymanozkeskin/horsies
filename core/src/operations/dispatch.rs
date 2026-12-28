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

use crate::catalog::{CodeEnum, DeployCode, TransientCode};
use crate::client::{AnyAnswer, Connected, CrashOr, FaultSeam, LostReplyArm};
use crate::operations::operation::Tried;
use crate::operations::repair::beside_earlier_call;
use crate::operations::{CallCopy, CallMode, CallName, CoreOperation, LostReplyRepair};
use crate::refusal::WhyUnknown;
use crate::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure,
    PerennialDefect, Refusal, RefusalCode, RefusalDetail, RefusalKind, RefusalSubject,
};
use crate::test_runtime::CrashPoint;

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

/// The class that a lost reply of an operation answers.
pub(crate) fn lost_reply_kind(repair: &LostReplyRepair) -> RefusalKind {
    match repair {
        LostReplyRepair::ReadOnly => RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        LostReplyRepair::CallAgain => RefusalKind::OutcomeUnknownCallAgain,
        LostReplyRepair::ReadsTheState => RefusalKind::OutcomeUnknownReadsTheState,
        LostReplyRepair::Repeat(record) => RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record.clone(),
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
fn end_of_try<O: CoreOperation>(tried: Tried<O::Answer>, faults: &FaultSeam) -> TryEnd<O::Answer> {
    match (tried, faults) {
        (Tried::BuildAgain, _) => TryEnd::BuildAgain,
        (Tried::Answered(answer), FaultSeam::Production) => {
            TryEnd::Applied(Applied::Answered(answer))
        }
        (Tried::Answered(answer), FaultSeam::TestRuntime(hooks)) => {
            match hooks.crash_after_commit(O::CALL) {
                Some(point) => TryEnd::Applied(Applied::Crashed(point)),
                None => TryEnd::Applied(Applied::Answered(answer)),
            }
        }
    }
}

/// Runs `op` once, under the fault seam. A crash is caught by the seam and
/// reported as [`Applied::Crashed`].
pub(crate) async fn apply_under_seam<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
) -> TryEnd<O::Answer> {
    match faults {
        FaultSeam::Production => match op.apply_or_build_again(on, mode).await {
            Ok(tried) => end_of_try::<O>(tried, faults),
            Err(failure) => TryEnd::Applied(Applied::Failed(failure)),
        },
        FaultSeam::TestRuntime(hooks) => {
            let erased =
                Box::pin(
                    async move { op.apply_or_build_again(on, mode).await.map(AnyAnswer::new) },
                );
            match hooks.guard_crash(erased).await {
                Ok(CrashOr::Completed(erased)) => match erased.downcast::<Tried<O::Answer>>() {
                    Ok(tried) => end_of_try::<O>(tried, faults),
                    Err(_) => dispatch_defect(DefectCause::ContractBroken {
                        what: ContractDefect::FaultSeamChangedAnswer,
                    }),
                },
                Ok(CrashOr::Crashed(point)) => TryEnd::Applied(Applied::Crashed(point)),
                Err(failure) => TryEnd::Applied(Applied::Failed(failure)),
            }
        }
    }
}

/// Runs `op` once, under the fault seam, for the in-call repair: a reply that
/// the test runtime armed as lost is lost here, so the repair judges it as it
/// judges a real one. The commit of the call stays. A try that asks for a new
/// build has no reply to lose: the arm stays for the try that answers.
pub(crate) async fn apply_losing_armed_reply<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
) -> TryEnd<O::Answer> {
    let lost_kind = lost_reply_kind(&op.lost_reply());
    match apply_under_seam(on, op, mode, faults).await {
        TryEnd::Applied(Applied::Answered(answer)) => match faults.take_lost_reply(O::CALL) {
            LostReplyArm::NotArmed => TryEnd::Applied(Applied::Answered(answer)),
            LostReplyArm::ArmedForNextTry | LostReplyArm::ArmedUntilGiveUp => {
                drop(answer);
                TryEnd::Applied(Applied::Failed(Failure::refused(
                    lost_kind,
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

/// The judgement of an applied operation: the success, the lost reply form,
/// or the refusal of the call. A defect is raised; a refusal outside
/// `allowed` is the defect [`DefectCause::RefusalOutsideCallContract`].
///
/// A progress write (`progress` is `Some`) answers success after a lost
/// reply and after a failure that is a refusal other than `InvalidCall`: the
/// failure is recorded ([`record_progress_write_failure`]).
pub(crate) async fn settle<A>(
    applied: Applied<A>,
    call: CallName,
    subject: RefusalSubject,
    lost_kind: RefusalKind,
    allowed: &[RefusalCode],
    faults: &FaultSeam,
    progress: Option<fn() -> A>,
) -> Result<A, Refusal> {
    let lost = |subject: RefusalSubject, answer: Option<A>| match (progress, answer) {
        (Some(_), Some(answer)) => {
            record_progress_write_failure(&subject, &lost_kind, LOST_REPLY_DETAIL);
            Ok(answer)
        }
        (Some(answered), None) => {
            record_progress_write_failure(&subject, &lost_kind, LOST_REPLY_DETAIL);
            Ok(answered())
        }
        (None, _) => Err(Refusal::new(
            lost_kind.clone(),
            subject,
            RefusalDetail::new(LOST_REPLY_DETAIL),
        )),
    };
    match applied {
        Applied::Answered(answer) => match faults.take_lost_reply(call) {
            LostReplyArm::NotArmed => Ok(answer),
            LostReplyArm::ArmedForNextTry | LostReplyArm::ArmedUntilGiveUp => {
                lost(subject, Some(answer))
            }
        },
        Applied::Crashed(point) => {
            if let FaultSeam::TestRuntime(hooks) = faults {
                if hooks.recover_after_crash(point).await.is_err() {
                    dispatch_defect(DefectCause::TestRuntimeRecoveryFailed);
                }
            }
            lost(subject, None)
        }
        Applied::Failed(failure) => match (progress, failure) {
            (Some(answered), Failure::Refused { kind, detail, .. })
                if !is_size_limit_defect(&kind) =>
            {
                record_progress_write_failure(&subject, &kind, detail.as_str());
                Ok(answered())
            }
            (_, failure) => Err(refusal_of_failure(failure, subject, allowed)),
        },
    }
}

/// The refusal of a failure of a call: the failure with the subject of the
/// call. A defect is raised; a refusal outside `allowed` is the defect
/// [`DefectCause::RefusalOutsideCallContract`].
pub(crate) fn refusal_of_failure(
    failure: Failure,
    subject: RefusalSubject,
    allowed: &[RefusalCode],
) -> Refusal {
    match failure {
        Failure::Defect(defect) => defect.raise(),
        Failure::Refused {
            kind,
            detail,
            target,
        } => match allowed.contains(&kind.code()) {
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
pub(crate) fn first_copy_of_a_clock_behind<A>(
    applied: Applied<A>,
    call: CallName,
    mode: CallMode,
    repair: &LostReplyRepair,
) -> Applied<A> {
    match (mode.copy, repair, applied) {
        (
            CallCopy::First,
            LostReplyRepair::Repeat(_) | LostReplyRepair::ReadsTheState,
            Applied::Failed(Failure::Refused {
                kind: RefusalKind::OutcomeUnknowable { .. },
                detail,
                target,
            }),
        ) if call != CallName::Repeat => Applied::Failed(Failure::Refused {
            kind: RefusalKind::Deploy(DeployCode::ClientClockSkewTooLarge),
            detail,
            target,
        }),
        (_, _, applied) => applied,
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
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let repair = op.lost_reply();
    let earlier = op.earlier_call();
    let lost_kind = lost_reply_kind(&repair);
    let applied = match apply_under_seam(on, op, mode, faults).await {
        TryEnd::BuildAgain => new_build_asked_where_none_follows(),
        TryEnd::Applied(applied) => first_copy_of_a_clock_behind(applied, O::CALL, mode, &repair),
    };
    let answered = settle(
        applied,
        O::CALL,
        subject,
        lost_kind,
        O::REFUSALS,
        faults,
        O::PROGRESS_WRITE_ANSWER,
    )
    .await
    .map_err(|refusal| beside_earlier_call(refusal, &earlier));
    #[cfg(test)]
    crate::operations::code_set_pins::refusal_of_type_must_be_in_the_model::<O, _>(&answered);
    answered
}

/// The defect of a new build that an operation asked for in a call that builds
/// none.
pub(crate) fn new_build_asked_where_none_follows() -> ! {
    dispatch_defect(DefectCause::ContractBroken {
        what: ContractDefect::NewBuildAskedWhereNoneFollows,
    })
}
