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

use crate::catalog::TransientCode;
use crate::client::{AnyAnswer, Connected, CrashOr, FaultSeam, LostReplyArm};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair};
use crate::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure,
    HorsiesDefect, Refusal, RefusalCode, RefusalDetail, RefusalKind, RefusalSubject,
};
use crate::test_runtime::CrashPoint;

/// How the apply of an operation ended, before the shared steps judge it.
#[derive(Debug)]
pub(crate) enum Applied<A> {
    Answered(A),
    Crashed(CrashPoint),
    Failed(Failure),
}

/// The detail of the answer that a lost reply gives.
const LOST_REPLY_DETAIL: &str = "the reply of the call was lost";

/// The class that a lost reply of an operation answers.
pub(crate) fn lost_reply_kind(repair: &LostReplyRepair) -> RefusalKind {
    match repair {
        LostReplyRepair::ReadOnly => RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
        LostReplyRepair::CallAgain => RefusalKind::OutcomeUnknownCallAgain,
        LostReplyRepair::Repeat(record) => RefusalKind::OutcomeUnknown {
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
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause,
    }
    .raise()
}

/// Runs `op` once, under the fault seam. A crash is caught by the seam and
/// reported as [`Applied::Crashed`].
pub(crate) async fn apply_under_seam<O: CoreOperation>(
    on: &Connected,
    op: O,
    mode: CallMode,
    faults: &FaultSeam,
) -> Applied<O::Answer> {
    match faults {
        FaultSeam::Production => match op.apply(on, mode).await {
            Ok(answer) => Applied::Answered(answer),
            Err(failure) => Applied::Failed(failure),
        },
        FaultSeam::TestRuntime(hooks) => {
            let erased = Box::pin(async move { op.apply(on, mode).await.map(AnyAnswer::new) });
            match hooks.guard_crash(erased).await {
                Ok(CrashOr::Completed(erased)) => match erased.downcast::<O::Answer>() {
                    Ok(answer) => match hooks.crash_after_commit(O::CALL) {
                        Some(point) => Applied::Crashed(point),
                        None => Applied::Answered(answer),
                    },
                    Err(_) => dispatch_defect(DefectCause::ContractBroken {
                        what: ContractDefect::FaultSeamChangedAnswer,
                    }),
                },
                Ok(CrashOr::Crashed(point)) => Applied::Crashed(point),
                Err(failure) => Applied::Failed(failure),
            }
        }
    }
}

/// The judgement of an applied operation: the success, the lost reply form,
/// or the refusal of the call. A defect is raised; a refusal outside
/// `allowed` is the defect [`DefectCause::RefusalOutsideCallContract`].
pub(crate) async fn settle<A>(
    applied: Applied<A>,
    call: CallName,
    subject: RefusalSubject,
    lost_kind: RefusalKind,
    allowed: &[RefusalCode],
    faults: &FaultSeam,
) -> Result<A, Refusal> {
    let lost = |subject: RefusalSubject| {
        Err(Refusal::new(
            lost_kind.clone(),
            subject,
            RefusalDetail::new(LOST_REPLY_DETAIL),
        ))
    };
    match applied {
        Applied::Answered(answer) => match faults.take_lost_reply(call) {
            LostReplyArm::NotArmed => Ok(answer),
            LostReplyArm::Armed => lost(subject),
        },
        Applied::Crashed(point) => {
            if let FaultSeam::TestRuntime(hooks) = faults {
                if hooks.recover_after_crash(point).await.is_err() {
                    dispatch_defect(DefectCause::TestRuntimeRecoveryFailed);
                }
            }
            lost(subject)
        }
        Applied::Failed(failure) => Err(refusal_of_failure(failure, subject, allowed)),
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

/// Runs `op` on `on` as `mode` says and answers its success or its refusal.
///
/// Steps, in order: the crash plan wraps the apply (a test runtime only); the
/// apply runs; a crash recovers the runtime and answers the lost reply form of
/// the operation; a success with a lost reply armed for the call answers the
/// lost reply form; a refusal gets the subject of the call and must be one of
/// `O::REFUSALS`. Writes nothing itself. A defect panics with a
/// [`HorsiesDefect`] payload; the process never returns it.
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
    let lost_kind = lost_reply_kind(&op.lost_reply());
    let applied = apply_under_seam(on, op, mode, faults).await;
    settle(applied, O::CALL, subject, lost_kind, O::REFUSALS, faults).await
}
