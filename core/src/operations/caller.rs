//! Calls in the caller's transaction.
//!
//! A [`CallerOperation`] runs its autocommit steps on the client's own pool
//! first, then its statements on the caller's transaction
//! ([`CallerTransaction`]). It never commits and never rolls back the caller's
//! transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call_error;
pub mod database;
pub mod failure;
pub mod rollback_only;
pub mod runner;
pub mod signals;
pub mod task_send;
#[cfg(test)]
pub(crate) mod test_adapter;
pub mod values;
pub mod workflow_start;

// The answers and statement contract of the calls in a caller's transaction.
pub use crate::broker::outbox::{CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord};
pub use crate::core::history::rerun::{
    BoundedRows, CallerColumn, CallerRerunOutcome, CallerResult, CallerRow, CallerStatement,
    CallerTransaction, CallerType, CallerWorkflowRerunOutcome, RowBound, RowShape, SqlStateCode,
    SqlStateOf, StatementValue,
};

use crate::client::{AnyAnswer, Connected, CrashOr, FaultSeam};
use crate::operations::caller::failure::lift_horsies_database_fault;
use crate::operations::dispatch::{lost_caller_reply_kind, settle, Applied};
use crate::operations::{sealed, CallName, OperationFuture};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect, Refusal, RefusalCode,
    RefusalSubject, SubjectTarget,
};

/// A call inside the caller's transaction. Sealed: only the core implements
/// it.
pub trait CallerOperation: sealed::Sealed + Send + Sized + 'static {
    /// The call name.
    const CALL: CallName;

    /// The refusal codes that this operation can answer: its v9 union.
    const REFUSALS: &'static [RefusalCode];

    /// The success answer.
    type Answer: Send + 'static;

    /// The run or the registered name that a refusal names.
    fn target(&self) -> SubjectTarget;

    /// Runs the call: its autocommit steps on the client's own pool, then its
    /// statements on `caller`. It never commits and never rolls back
    /// `caller`.
    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, Self::Answer>;
}

/// Runs `op` on `caller` with the shared steps of
/// [`dispatch`](crate::operations::dispatch): the crash plan, the lost reply
/// (answered as `CallerTransactionFailed` with a lost connection: the
/// caller's connection is gone), the subject and the check of the allowed
/// refusals. A defect panics with a [`HorsiesDefect`] payload.
pub(crate) async fn dispatch_caller<'a, O: CallerOperation, T: CallerTransaction>(
    on: &'a Connected,
    op: O,
    caller: &'a mut T,
    faults: &'a FaultSeam,
) -> Result<O::Answer, Refusal> {
    let subject = RefusalSubject {
        call: O::CALL,
        target: op.target(),
    };
    let applied = match faults {
        FaultSeam::Production => match op.apply(on, caller).await {
            Ok(answer) => Applied::Answered(answer),
            Err(failure) => Applied::Failed(lift_horsies_database_fault(failure)),
        },
        FaultSeam::TestRuntime(hooks) => {
            let erased = Box::pin(async move { op.apply(on, caller).await.map(AnyAnswer::new) });
            match hooks.guard_crash(erased).await {
                Ok(CrashOr::Completed(erased)) => match erased.downcast::<O::Answer>() {
                    Ok(answer) => match hooks.crash_after_commit(O::CALL) {
                        Some(point) => Applied::Crashed(point),
                        None => Applied::Answered(answer),
                    },
                    Err(_) => HorsiesDefect {
                        subject: DefectSubject::Component(CoreComponent::Dispatch),
                        cause: DefectCause::ContractBroken {
                            what: ContractDefect::FaultSeamChangedAnswer,
                        },
                    }
                    .raise(),
                },
                Ok(CrashOr::Crashed(point)) => Applied::Crashed(point),
                Err(failure) => Applied::Failed(lift_horsies_database_fault(failure)),
            }
        }
    };
    settle(
        applied,
        O::CALL,
        subject,
        lost_caller_reply_kind(),
        O::REFUSALS,
        faults,
        None,
    )
    .await
}
