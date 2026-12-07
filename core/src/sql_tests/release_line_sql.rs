//! Release-line SQL tests: the single-session cases
//! (`cases/release_line_cases.sql`), and two-session cases of the write fence
//! and `horsies_begin_line_migration`:
//! - a transaction whose snapshot and prepared statement are older than a
//!   transition reads the answer and stage of that transition;
//! - a transition waits until every transaction that called the fence ended;
//! - `horsies_begin_line_migration` refuses a transaction that is not
//!   `READ COMMITTED`.

use tokio_postgres::error::SqlState;

use super::harness::{describe, BaselineDatabase, Session};
use crate::broker::release_line::RELEASE_LINE;

const CASES_SQL: &str = include_str!("cases/release_line_cases.sql");

/// The lock wait of a transition, as the operator command bounds it: long
/// enough for a test that waits for another session, short enough to fail a
/// test that never releases it.
const TRANSITION_LOCK_WAIT_SQL: &str = "SET lock_timeout = '10s'";

/// The lock wait of a transition that must give up while a fence caller is
/// open: long enough to reach the lock queue, short enough for a test.
const SHORT_LOCK_WAIT_SQL: &str = "SET lock_timeout = '200ms'";

/// The executions of the prepared fence call before the transition, so the
/// session holds a cached plan and a compiled function of the old answer.
const WARM_CALLS: usize = 6;

/// The state of the stored line.
const STATE_SQL: &str = "SELECT state FROM horsies_release_line_state()";

/// The stored row as the snapshot of the reading transaction holds it:
/// `state:settled_line`.
const ROW_SQL: &str =
    "SELECT r.state || ':' || r.settled_line FROM horsies_release_line r WHERE r.only_row";

/// The catalog-backed stage of the fence: `state:settled_line:target_line`.
const FENCE_STAGE_SQL: &str = "SELECT concat_ws(':', s.state, s.settled_line, \
     COALESCE(s.target_line::text, '-')) FROM horsies_release_line_fence_stage() s";

/// The line that the database settles: the line of this build (the harness
/// writes it as the install does).
fn own_line() -> i32 {
    RELEASE_LINE.as_sql()
}

/// The fence answer of this build's line.
fn fence_sql() -> String {
    format!("SELECT horsies_release_line_fence({})", own_line())
}

/// Requests the advance from this build's line to the next; answers its
/// outcome.
fn request_sql() -> String {
    format!(
        "SELECT outcome FROM horsies_request_line_advance({}, {}, 'release line sql test')",
        own_line(),
        own_line() + 1
    )
}

/// Starts the advance migrations to the next line; answers its outcome.
fn begin_sql() -> String {
    format!("SELECT horsies_begin_line_migration({})", own_line() + 1)
}

/// Settles the advance to the next line; answers its outcome.
fn settle_sql() -> String {
    format!("SELECT horsies_settle_line_advance({})", own_line() + 1)
}

/// The one text of the first row of `statement` on `session`.
async fn text_of(session: &Session, statement: &str) -> String {
    session
        .client()
        .query_one(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {}", describe(&error)))
        .get(0)
}

/// A failed case raises with its label, which fails this test with the case
/// in the error. The case file records its own first line.
#[tokio::test]
async fn single_session_cases() {
    let database = BaselineDatabase::create_with_no_line(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("release_line_cases.sql", CASES_SQL)
        .await;
}

/// A REPEATABLE READ transaction whose snapshot was taken before the advance
/// migrations started, on a session with a prepared and warm fence call,
/// reads LINE_ADVANCED at its first fence call after the transition
/// committed: the fence takes its relation lock before it reads the answer
/// function, so the session reads the catalog change.
#[tokio::test]
async fn a_snapshot_older_than_the_transition_reads_the_new_fence_answer() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, operator) = (database.session().await, database.session().await);
    let fence = writer
        .client()
        .prepare(&fence_sql())
        .await
        .unwrap_or_else(|error| panic!("prepare the fence call: {}", describe(&error)));
    for _ in 0..WARM_CALLS {
        let answer: String = writer
            .client()
            .query_one(&fence, &[])
            .await
            .unwrap_or_else(|error| panic!("warm the fence call: {}", describe(&error)))
            .get(0);
        assert_eq!(answer, "ADMITTED");
    }
    writer
        .run_script(
            "an old snapshot",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;

    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    assert_eq!(text_of(&operator, &begin_sql()).await, "MIGRATING");

    let answer: String = writer
        .client()
        .query_one(&fence, &[])
        .await
        .unwrap_or_else(|error| panic!("the fence call after the transition: {}", describe(&error)))
        .get(0);
    assert_eq!(answer, "LINE_ADVANCED");
    writer.run_script("ROLLBACK", "ROLLBACK").await;
}

/// A REPEATABLE READ transaction whose snapshot is older than a transition
/// reads the new stage from `horsies_release_line_fence_stage()` after calling
/// the fence, even though its snapshot of `horsies_release_line` still holds
/// the pre-transition row.
#[tokio::test]
async fn a_snapshot_older_than_a_transition_reads_the_fence_stage() {
    let database = BaselineDatabase::create(&[]).await;
    let (caller, operator) = (database.session().await, database.session().await);
    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    let own = own_line();
    let next = own + 1;

    caller
        .run_script(
            "old snapshot before begin",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;
    assert_eq!(text_of(&operator, &begin_sql()).await, "MIGRATING");
    assert_eq!(text_of(&caller, &fence_sql()).await, "LINE_ADVANCED");
    assert_eq!(
        text_of(&caller, FENCE_STAGE_SQL).await,
        format!("MIGRATING:{own}:{next}")
    );
    assert_eq!(
        text_of(&caller, ROW_SQL).await,
        format!("ADVANCE_REQUESTED:{own}")
    );
    caller.run_script("ROLLBACK", "ROLLBACK").await;

    caller
        .run_script(
            "old snapshot before settle",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;
    assert_eq!(text_of(&operator, &settle_sql()).await, "SETTLED");
    assert_eq!(text_of(&caller, &fence_sql()).await, "LINE_ADVANCED");
    assert_eq!(
        text_of(&caller, FENCE_STAGE_SQL).await,
        format!("SETTLED:{next}:-")
    );
    assert_eq!(text_of(&caller, ROW_SQL).await, format!("MIGRATING:{own}"));
    caller.run_script("ROLLBACK", "ROLLBACK").await;
}

/// A transition waits for every open transaction that called the fence: with
/// a short lock wait it gives up with 55P03 and changes nothing; once that
/// transaction ended, it commits.
#[tokio::test]
async fn a_transition_waits_until_every_fence_caller_ended() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, operator) = (database.session().await, database.session().await);
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    writer.run_script("BEGIN", "BEGIN").await;
    assert_eq!(text_of(&writer, &fence_sql()).await, "ADMITTED");

    operator
        .run_script("a short lock wait", SHORT_LOCK_WAIT_SQL)
        .await;
    let waited = operator
        .client()
        .query_one(&begin_sql(), &[])
        .await
        .expect_err("the transition waits for the open fence caller");
    assert_eq!(
        waited.code(),
        Some(&SqlState::LOCK_NOT_AVAILABLE),
        "{waited}"
    );
    assert_eq!(text_of(&writer, &fence_sql()).await, "ADMITTED");

    writer.run_script("COMMIT", "COMMIT").await;
    assert_eq!(text_of(&operator, &begin_sql()).await, "MIGRATING");
    assert_eq!(text_of(&writer, &fence_sql()).await, "LINE_ADVANCED");
}

/// The start of the migrations refuses a transaction that is not READ
/// COMMITTED (its check of live workers would read a snapshot older than its
/// lock), with 25000, and changes nothing.
#[tokio::test]
async fn the_start_of_the_migrations_refuses_a_repeatable_read_transaction() {
    let database = BaselineDatabase::create(&[]).await;
    let operator = database.session().await;
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    operator
        .run_script(
            "a repeatable read transaction with a bounded lock wait",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL lock_timeout = '10s';",
        )
        .await;

    let refused = operator
        .client()
        .query_one(&begin_sql(), &[])
        .await
        .expect_err("the start refuses the isolation level");

    assert_eq!(
        refused.code(),
        Some(&SqlState::INVALID_TRANSACTION_STATE),
        "{refused}"
    );
    operator.run_script("ROLLBACK", "ROLLBACK").await;
    assert_eq!(text_of(&operator, STATE_SQL).await, "ADVANCE_REQUESTED");
}
