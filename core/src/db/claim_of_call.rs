//! The claim that the writes of one call of an attempt stand on.
//!
//! A body calls the app through its attempt (a send, a start, a signal, a
//! command). Such a call can still run when its attempt has ended: the timeout
//! passed, the claim was lost, or a thread outlived its body. Each transaction
//! of the call holds the claim just before its `COMMIT`, so the end, the retry
//! and the release of the attempt come wholly before the call or wholly after
//! it. A claim that is gone rolls the transaction back.
//!
//! - The call sets the claim for its own task ([`with_claim_of_call`]). A
//!   connection that the task checks out carries it, as it carries the feed
//!   tap of its pool, and [`super::Transaction::commit`] holds it. So every
//!   commit of the call is fenced, and no statement of a call names the claim.
//! - A task with no claim (a call of the app, the worker, an engine
//!   transaction) pays one task-local read at each checkout, and no statement.
//! - The claim is the last lock before the commit command of its transaction,
//!   and the lock is tried: a call that holds other locks never waits for its
//!   claim, so it closes no circle of waiters. When another transaction holds the
//!   claim, the call rolls back first and waits with no lock held. The commit
//!   command can wait for a permit stripe ([`super::Transaction::commit`]); the
//!   holder of a stripe waits for no claim.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use uuid::Uuid;

use super::deadline::WorkDeadline;
use super::failure::{RefusalCause, StatementFailure};
use super::pool::PooledConnection;
use super::statement::{ParameterType, TypedStatement};
use perennial_core_model::core::lifecycle::AttemptFence;

/// The SQLSTATE of a claim that is gone: the attempt ended, was released or
/// was retried. Nothing of the transaction is written.
pub(crate) const CLAIM_OF_CALL_LOST_SQLSTATE: &str = "22H03";

/// The SQLSTATE of a claim that another transaction holds: most often the end
/// of the attempt, which is not committed. Nothing of the transaction is
/// written.
pub(crate) const CLAIM_OF_CALL_LOCKED_SQLSTATE: &str = "22H04";

static HOLD_CLAIM_OF_ATTEMPT: TypedStatement = TypedStatement::new(
    "hold_claim_of_attempt",
    "SELECT perennial.perennial_hold_claim_of_attempt($1, $2, $3, $4, $5)",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int2,
        ParameterType::Bool,
    ],
);

static HOLD_CLAIM_OF_INLINE_STEP: TypedStatement = TypedStatement::new(
    "hold_claim_of_inline_step",
    "SELECT perennial.perennial_hold_claim_of_inline_step($1, $2, $3, $4, $5)",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Uuid,
        ParameterType::Bool,
    ],
);

tokio::task_local! {
    static CLAIM_OF_CALL: ClaimOfCall;
}

/// The claim that a call of an attempt stands on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimOfCall {
    /// The queue entry of a queued attempt.
    Attempt(AttemptFence),
    /// The wake-up that runs an inline step, and the attempt of the step in it.
    InlineStep(ClaimOfInlineStep),
}

/// The claim of an inline step: the wake-up of `workflow_run_id` that the
/// worker claimed, and the step whose attempt that wake-up runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClaimOfInlineStep {
    pub(crate) workflow_run_id: Uuid,
    pub(crate) worker_id: i32,
    pub(crate) claim_generation: i64,
    pub(crate) step_task_run_id: Uuid,
}

/// What a hold does when another transaction holds the claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeldByAnother {
    /// It fails at once with [`CLAIM_OF_CALL_LOCKED_SQLSTATE`].
    Fail,
    /// It waits for the end of that transaction, within the deadline.
    Wait,
}

impl ClaimOfCall {
    /// The name of the statement that holds the claim.
    pub(super) const fn statement_name(&self) -> &'static str {
        match self {
            Self::Attempt(_) => HOLD_CLAIM_OF_ATTEMPT.name(),
            Self::InlineStep(_) => HOLD_CLAIM_OF_INLINE_STEP.name(),
        }
    }

    /// Holds the claim on `connection` up to the end of its transaction.
    ///
    /// Errors: a refused statement with [`CLAIM_OF_CALL_LOST_SQLSTATE`] when
    /// the claim is gone, or with [`CLAIM_OF_CALL_LOCKED_SQLSTATE`]
    /// ([`HeldByAnother::Fail`]); any other failure of the statement.
    pub(super) async fn hold_on(
        &self,
        connection: &mut PooledConnection,
        held_by_another: HeldByAnother,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let waits = match held_by_another {
            HeldByAnother::Fail => false,
            HeldByAnother::Wait => true,
        };
        let statement = match self {
            Self::Attempt(fence) => HOLD_CLAIM_OF_ATTEMPT
                .bind()
                .value(&fence.task_run_id)
                .value(&fence.worker_id)
                .value(&fence.claim_generation)
                .value(&fence.attempt)
                .value(&waits)
                .finish(),
            Self::InlineStep(step) => HOLD_CLAIM_OF_INLINE_STEP
                .bind()
                .value(&step.workflow_run_id)
                .value(&step.worker_id)
                .value(&step.claim_generation)
                .value(&step.step_task_run_id)
                .value(&waits)
                .finish(),
        };
        let _one_row = connection
            .execute_in_transaction(&statement, deadline)
            .await?;
        Ok(())
    }
}

/// Runs `call` with `claim` as the claim of its writes: no transaction on a
/// connection that `call` checks out commits after the claim is gone. A task
/// that `call` spawns has no claim.
pub(crate) async fn with_claim_of_call<F: Future>(claim: ClaimOfCall, call: F) -> F::Output {
    CLAIM_OF_CALL.scope(claim, call).await
}

/// The claim of the call that the running task makes; `None` for any other
/// work.
pub(super) fn claim_of_running_call() -> Option<ClaimOfCall> {
    CLAIM_OF_CALL.try_with(|claim| *claim).ok()
}

/// Whether `failure` says that the claim of the call is gone. Pure.
pub(crate) fn is_claim_of_call_lost(failure: &StatementFailure) -> bool {
    is_refused_with(failure, CLAIM_OF_CALL_LOST_SQLSTATE)
}

/// Whether `failure` says that another transaction holds the claim of the
/// call. Pure.
pub(super) fn is_claim_of_call_locked(failure: &StatementFailure) -> bool {
    is_refused_with(failure, CLAIM_OF_CALL_LOCKED_SQLSTATE)
}

fn is_refused_with(failure: &StatementFailure, sqlstate: &str) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(server),
            ..
        } if server.code().code() == sqlstate
    )
}
