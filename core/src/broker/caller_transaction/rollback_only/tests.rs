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
use crate::operations::caller::test_adapter::TestCallerTransaction;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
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

pub(crate) async fn fixture_with_rows_table() -> TaskSendFixture {
    let fixture = TaskSendFixture::new().await;
    sql::query("CREATE TABLE caller_rows (id int PRIMARY KEY)")
        .execute(&fixture.pool)
        .await
        .expect("create the table of the caller");
    fixture
}

pub(crate) async fn insert(caller: &TestCallerTransaction, id: i32) {
    caller
        .client()
        .execute("INSERT INTO caller_rows (id) VALUES ($1)", &[&id])
        .await
        .expect("insert a row in the caller's transaction");
}

pub(crate) async fn rows(fixture: &TaskSendFixture) -> Vec<i32> {
    sql::query_scalar::<i32>("SELECT id FROM caller_rows ORDER BY id")
        .fetch_all(&fixture.pool)
        .await
        .expect("read the rows of the caller")
}

#[test]
fn each_driver_state_maps_to_one_outcome() {
    assert_eq!(
        rollback_only_of(state("22012")),
        Ok(RollbackOnly::AbortedByStatement)
    );
    assert_eq!(
        rollback_only_of(state("25P02")),
        Ok(RollbackOnly::AbortedBefore)
    );
    assert_eq!(
        rollback_only_of(SqlStateOf::ConnectionLost),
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
            rollback_only_of(answered),
            Ok(RollbackOnly::AbortedByServerError(answered))
        );
    }
}

#[test]
fn a_driver_failure_without_a_server_answer_is_not_confirmed() {
    assert_eq!(
        rollback_only_of(SqlStateOf::NotADatabaseError),
        Err(NotConfirmed::NoServerAnswer(SqlStateOf::NotADatabaseError))
    );
}

#[tokio::test]
async fn a_failed_call_leaves_a_transaction_that_commits_nothing() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedByStatement));
    let later = caller.client().batch_execute("SELECT 1").await;
    let error = later.expect_err("a later statement fails in the aborted transaction");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
}

#[tokio::test]
async fn a_savepoint_set_before_the_call_still_lets_the_caller_go_on() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    caller
        .client()
        .batch_execute("SAVEPOINT before_call")
        .await
        .expect("set the savepoint");
    insert(&caller, 2).await;
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedByStatement));
    caller
        .client()
        .batch_execute("ROLLBACK TO SAVEPOINT before_call")
        .await
        .expect("roll back to the savepoint");
    insert(&caller, 3).await;
    caller.commit().await;
    assert_eq!(rows(&fixture).await, vec![1, 3]);
}

#[tokio::test]
async fn a_transaction_that_an_earlier_statement_aborted_is_already_rollback_only() {
    let fixture = fixture_with_rows_table().await;
    let mut caller = TestCallerTransaction::begin(fixture.pool.url()).await;
    insert(&caller, 1).await;
    let _duplicate = caller
        .client()
        .execute("INSERT INTO caller_rows (id) VALUES (1)", &[])
        .await
        .expect_err("the duplicate key aborts the transaction");
    let outcome = make_rollback_only(&mut caller).await;
    assert_eq!(outcome, Ok(RollbackOnly::AbortedBefore));
    caller.commit().await;
    assert_eq!(rows(&fixture).await, Vec::<i32>::new());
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
            cause: AbortNotConfirmed::NoServerAnswer
        }
    );
}
