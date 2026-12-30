//! The steps that the operations of this family share: the call site of a
//! conversion, the open pools, the refusals of an argument and the time of a
//! no-op answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{CallName, CallOrigin, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, NonEmptyRunIds,
    PerennialDefect, RefusalKind, RunId, RunsToReconcile,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer;

/// The site of a command: its statements may write, and the same call again
/// repairs a lost reply, because it acts on the state that it finds.
pub(crate) fn command_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadsTheState,
    }
}

/// The site of a read: nothing is written, and a lost reply is a lost
/// connection.
pub(crate) fn read_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The site of a write that a repeat of the same call repairs.
pub(crate) fn call_again_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::CallAgain,
    }
}

/// The pools that a call runs on.
///
/// Errors: the failure of closed pools that cannot open again.
pub(crate) fn open_pools(on: &Connected, site: &CallSite) -> Result<Arc<OpenPools>, Failure> {
    on.open_pools().map_err(|error| error.failure(site))
}

/// The refusal of an argument that failed its boundary check.
pub(crate) fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// Who issues a command that arrives from `origin`: an operator for the app,
/// a task run for the body of an attempt and for an inline step.
pub(crate) fn issuer_of(origin: CallOrigin) -> CommandIssuer {
    match origin {
        CallOrigin::App => CommandIssuer::Operator,
        CallOrigin::Attempt(attempt) => CommandIssuer::TaskRun {
            task_run_id: attempt.fence.task_run_id,
        },
        CallOrigin::InlineStep(fence) => CommandIssuer::TaskRun {
            task_run_id: fence.step_task_run.uuid(),
        },
    }
}

/// The defect of a constant of the core that is outside its own bound.
fn constant_outside_bound() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Conversion),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::ConstantOutsideItsBound,
        },
    }
    .raise()
}

/// The failure of a call whose record retention may have deleted: the run to
/// reconcile by, or no run when the call names none (a queue, limit, schedule
/// or worker command; the subject names its target).
pub(crate) fn record_lost_to_retention(run: Option<RunId>, detail: &str) -> Failure {
    let run_ids = match run {
        Some(id) => match NonEmptyRunIds::new(vec![id]) {
            Ok(ids) => RunsToReconcile::Runs(ids),
            Err(_) => constant_outside_bound(),
        },
        None => RunsToReconcile::NoRunExists,
    };
    Failure::refused(RefusalKind::OutcomeUnknowable { run_ids }, detail)
}

/// The time of an answer of "already in the target state" that has no stored
/// time: the database time.
///
/// Errors: the failure of the read at `site`.
pub(crate) async fn no_op_time(
    on: &Connected,
    pools: &OpenPools,
    site: &CallSite,
) -> Result<DateTime<Utc>, Failure> {
    perennial_core_store::broker::ops::database_time::read_database_time(
        pools.main(),
        on.statement_log(),
    )
    .await
    .map_err(|error| error.failure(site))
}

/// The argument that a page refusal names: the size, or the cursor. Pure.
pub(crate) fn page_field(
    error: &perennial_core_store::history::reads::pages::PageRequestError,
) -> CallField {
    use perennial_core_store::history::reads::pages::PageRequestError;
    match error {
        PageRequestError::SizeOutOfRange { .. } => CallField::PageSize,
        PageRequestError::InvalidCursor(_) | PageRequestError::CursorOfAnotherList => {
            CallField::After
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_command_of_a_run_issues_as_a_task_run_from_an_attempt_and_as_an_operator_from_the_app() {
        use perennial_core_model::core::lifecycle::AttemptFence;
        let id = uuid::Uuid::from_u128(7);
        let fence = AttemptFence::new(id, 1, 1, 1).expect("a fence");
        assert!(matches!(
            issuer_of(CallOrigin::App),
            CommandIssuer::Operator
        ));
        assert!(matches!(
            issuer_of(CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(fence))),
            CommandIssuer::TaskRun { task_run_id } if task_run_id == id
        ));
    }

    #[test]
    fn a_record_that_retention_swept_names_no_run_for_a_command_that_has_none() {
        let failure = record_lost_to_retention(None, "swept");
        let Failure::Refused { kind, .. } = failure else {
            panic!("a swept record without a run is a refusal");
        };
        assert_eq!(
            kind,
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::NoRunExists
            }
        );
    }
}
