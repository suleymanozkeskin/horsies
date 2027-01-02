//! Tests of the end of a failed call in the caller's transaction: the
//! transaction can only roll back, a savepoint set before the call still
//! works, and each state of the abort statement.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use crate::history::rerun::CallerResult;

use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::sql_state::SqlStateCode;
use perennial_core_model::refusal::SubjectTarget;

fn subject() -> RefusalSubject {
    RefusalSubject {
        call: CallName::Send,
        target: SubjectTarget::NoTarget,
    }
}

fn state(code: &str) -> SqlStateOf {
    SqlStateOf::Database(SqlStateCode::parse(code).expect("a SQLSTATE"))
}

#[test]
fn each_driver_state_maps_to_one_outcome() {
    assert_eq!(
        rollback_only_of(state("22012"), &Never),
        Ok(RollbackOnly::AbortedByStatement)
    );
    assert_eq!(
        rollback_only_of(state("25P02"), &Never),
        Ok(RollbackOnly::AbortedBefore)
    );
    assert_eq!(
        rollback_only_of(SqlStateOf::ConnectionLost, &Never),
        Ok(RollbackOnly::ConnectionGone)
    );
}

#[test]
fn any_error_answer_of_the_server_confirms_the_abort() {
    for answered in [
        state("57014"),
        state("42P01"),
        SqlStateOf::DatabaseCodeAbsent,
        SqlStateOf::DatabaseCodeMalformed,
    ] {
        assert_eq!(
            rollback_only_of(answered, &Never),
            Ok(RollbackOnly::AbortedByServerError(answered))
        );
    }
}

#[test]
fn a_driver_failure_without_a_server_answer_is_not_confirmed() {
    assert_eq!(
        rollback_only_of(SqlStateOf::NotADatabaseError, &Never),
        Err(NotConfirmed::NoServerAnswer {
            driver: "never".to_owned()
        })
    );
}

/// A caller transaction whose driver runs the statement and answers a result.
struct AnswersEverything;

#[derive(Debug, thiserror::Error)]
#[error("never")]
struct Never;

impl CallerTransaction for AnswersEverything {
    type Error = Never;

    async fn run(&mut self, _statement: &CallerStatement) -> Result<CallerResult, Never> {
        Ok(CallerResult::Affected(0))
    }

    fn sql_state(_error: &Never) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

#[tokio::test]
async fn a_driver_that_runs_the_abort_statement_to_its_end_is_not_confirmed() {
    let outcome = make_rollback_only(&mut AnswersEverything).await;
    assert_eq!(outcome, Err(NotConfirmed::StatementSucceeded));
}

/// A caller transaction whose driver fails the statement with no answer of
/// the server.
struct FailsOutsideTheServer;

impl CallerTransaction for FailsOutsideTheServer {
    type Error = Never;

    async fn run(&mut self, _statement: &CallerStatement) -> Result<CallerResult, Never> {
        Err(Never)
    }

    fn sql_state(_error: &Never) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

fn defect_of_unconfirmed_end<T: CallerTransaction + Send + 'static>(
    mut caller: T,
) -> PerennialDefect {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let raised = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(end_failed_call(&mut caller, &subject()))
    }))
    .expect_err("an unconfirmed abort raises a defect");
    *raised
        .downcast::<PerennialDefect>()
        .expect("the payload is a Perennial defect")
}

#[test]
fn a_statement_that_ran_to_its_end_raises_the_defect_with_the_call_as_subject() {
    let defect = defect_of_unconfirmed_end(AnswersEverything);
    assert_eq!(defect.subject, DefectSubject::Call(CallName::Send));
    assert_eq!(
        defect.cause,
        DefectCause::CallerTransactionNotAborted {
            cause: AbortNotConfirmed::StatementSucceeded
        }
    );
}

#[test]
fn a_driver_failure_without_a_server_answer_raises_the_defect() {
    let defect = defect_of_unconfirmed_end(FailsOutsideTheServer);
    assert_eq!(
        defect.cause,
        DefectCause::CallerTransactionNotAborted {
            cause: AbortNotConfirmed::NoServerAnswer {
                driver: BoundedText::new("never")
            }
        }
    );
}
