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
#[cfg(test)]
mod clock;
pub mod failure;
pub use crate::broker::caller_transaction::rollback_only;
pub mod signals;
pub(crate) mod step_call;
pub mod task_send;
#[cfg(test)]
pub(crate) mod test_adapter;
pub mod workflow_start;

// The run of a call on the caller's transaction and its values.
pub use crate::broker::caller_transaction::{database, runner, values};
// The answers and statement contract of the calls in a caller's transaction.
pub use crate::broker::outbox::{
    CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord, DeferredCallStorage,
    DeferredRunEntry, DeferredVerb, RunDefinition,
};
pub use crate::history::rerun::{
    BoundedRows, CallerColumn, CallerCommit, CallerRerunOutcome, CallerResult, CallerRow,
    CallerStatement, CallerTransaction, CallerType, CallerWorkflowRerunOutcome, RowBound, RowShape,
    StatementValue,
};
pub use perennial_core_model::core::sql_state::{SqlStateCode, SqlStateOf};

use crate::broker::connected::Connected;
use crate::broker::owed_notices::WatchStart;
use crate::history::rerun::caller::OwedAtCommit;
use crate::operations::caller::failure::lift_perennial_database_fault;
use crate::operations::dispatch::{
    lost_caller_reply_kind, settle, AllowedRefusals, Applied, ReadySettleMeta,
};
use crate::operations::{CallName, OperationFuture};
use perennial_core_model::core::fault_seam::{AnyAnswer, CrashOr, FaultSeam};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
    RefusalCode, RefusalSubject, SubjectTarget,
};

/// A call inside the caller's transaction. Sealed: only the core implements
/// it.
pub trait CallerOperation:
    perennial_core_model::core::operation_form::sealed::Sealed + Send + Sized + 'static
{
    /// The call name.
    const CALL: CallName;

    /// The refusal codes that this operation can answer: its v9 union.
    const REFUSALS: &'static [RefusalCode];

    /// The success answer.
    type Answer: Send + 'static;

    /// The run or the registered name that a refusal names.
    fn target(&self) -> SubjectTarget;

    /// Whether the call writes an outbox row of a separate app database and
    /// never connects to the Perennial database.
    fn is_outbox_call(&self) -> bool;

    /// Runs the call: its autocommit steps on the client's own pool, then its
    /// statements on `caller`. It never commits and never rolls back
    /// `caller`. The answer comes with what `caller` owes at its commit:
    /// the notices that its statements owe in `perennial_notice_outbox`, which
    /// [`dispatch_caller`] watches the commit of.
    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>>;
}

/// Runs `op` on `caller` with the shared steps of
/// [`dispatch`](crate::operations::dispatch): the crash plan, the lost reply
/// (answered as `CallerTransactionFailed` with a lost connection: the
/// caller's connection is gone), the subject and the check of the allowed
/// refusals. A defect panics with a [`PerennialDefect`] payload.
///
/// An answered call whose statements owe notices in `caller` starts the
/// watch of the caller's commit ([`watch_caller_commit`]): the commit pokes a
/// drain, so the doorbells of what the call wrote or held ring a few round
/// trips after the commit, not at the next write of any process.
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
            Ok(commit) => Applied::Answered(watch_caller_commit(on, commit)),
            Err(failure) => Applied::Failed(lift_perennial_database_fault(failure)),
        },
        FaultSeam::TestRuntime(hooks) => {
            let erased = Box::pin(async move { op.apply(on, caller).await.map(AnyAnswer::new) });
            match hooks.guard_crash(erased).await {
                Ok(CrashOr::Completed(erased)) => {
                    match erased.downcast::<CallerCommit<O::Answer>>() {
                        Ok(commit) => match hooks.crash_after_commit(O::CALL) {
                            Some(point) => Applied::Crashed(point),
                            None => Applied::Answered(watch_caller_commit(on, commit)),
                        },
                        Err(_) => PerennialDefect {
                            subject: DefectSubject::Component(CoreComponent::Dispatch),
                            cause: DefectCause::ContractBroken {
                                what: ContractDefect::FaultSeamChangedAnswer,
                            },
                        }
                        .raise(),
                    }
                }
                Ok(CrashOr::Crashed(point)) => Applied::Crashed(point),
                Err(failure) => Applied::Failed(lift_perennial_database_fault(failure)),
            }
        }
    };
    let answered = settle(
        applied,
        O::CALL,
        ReadySettleMeta {
            subject,
            lost_kind: lost_caller_reply_kind(),
        },
        AllowedRefusals::of_slice(O::REFUSALS),
        faults,
        None,
    )
    .await;
    #[cfg(test)]
    crate::operations::code_set_pins::refusal_of_type_must_be_in_the_model::<O, _>(&answered);
    answered
}

/// Starts the watch of what the caller's transaction of `commit` owes at its
/// commit on the pump of `on`, and gives the answer out. Never waits, and
/// opens no pool. When no watch starts (the client is closed, or it watches
/// [`MAX_WATCHED_COMMITS`] transactions, or the runtime refused the watch
/// task), the notices go out with the next drain of any process: the claim
/// turn of a worker drains at least every claim poll.
///
/// [`MAX_WATCHED_COMMITS`]: crate::broker::owed_notices::MAX_WATCHED_COMMITS
fn watch_caller_commit<A>(on: &Connected, commit: CallerCommit<A>) -> A {
    let (answer, owed) = commit.into_parts();
    let started = match owed {
        OwedAtCommit::Nothing => WatchStart::NothingOwed,
        OwedAtCommit::Notices(transaction) => on.watch_caller_commit(transaction),
    };
    match started {
        WatchStart::Watching | WatchStart::NothingOwed => {}
        WatchStart::HandleIdle | WatchStart::ListFull | WatchStart::RuntimeRefused => {
            tracing::debug!(
                watch = ?started,
                "the commit of the caller's transaction is not watched; its notices go out with \
                 the next drain of any process"
            );
        }
    }
    answer
}
