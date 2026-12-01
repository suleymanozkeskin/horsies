//! The release line of migration 1012: the single-session cases
//! (`cases/release_line_cases.sql`), and the two-session cases of the write
//! fence: a transaction whose snapshot and prepared statement are older than
//! a transition reads the answer of that transition, and a transition waits
//! until every transaction that called the fence ended.

use tokio_postgres::error::SqlState;

use super::harness::{describe, BaselineDatabase, Session};

const CASES_SQL: &str = include_str!("cases/release_line_cases.sql");

/// The fence answer of release line 2 (the line that migration 1012
/// settles).
const FENCE_OF_LINE_2_SQL: &str = "SELECT horsies_release_line_fence(2)";

/// Requests the advance from line 2 to line 3; answers its outcome.
const REQUEST_SQL: &str =
    "SELECT outcome FROM horsies_request_line_advance(2, 3, 'release line sql test')";

/// Starts the advance migrations to line 3; answers its outcome.
const BEGIN_SQL: &str = "SELECT horsies_begin_line_migration(3)";

/// The lock wait of a transition that must give up while a fence caller is
/// open: long enough to reach the lock queue, short enough for a test.
const SHORT_LOCK_WAIT_SQL: &str = "SET lock_timeout = '200ms'";

/// The executions of the prepared fence call before the transition, so the
/// session holds a cached plan and a compiled function of the old answer.
const WARM_CALLS: usize = 6;

/// A failed case raises with its label, which fails this test with the case
/// in the error.
#[tokio::test]
async fn single_session_cases() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("release_line_cases.sql", CASES_SQL)
        .await;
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
        .prepare(FENCE_OF_LINE_2_SQL)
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

    assert_eq!(text_of(&operator, REQUEST_SQL).await, "REQUESTED");
    assert_eq!(text_of(&operator, BEGIN_SQL).await, "MIGRATING");

    let answer: String = writer
        .client()
        .query_one(&fence, &[])
        .await
        .unwrap_or_else(|error| panic!("the fence call after the transition: {}", describe(&error)))
        .get(0);
    assert_eq!(answer, "LINE_ADVANCED");
    writer.run_script("ROLLBACK", "ROLLBACK").await;
}

/// A transition waits for every open transaction that called the fence: with
/// a short lock wait it gives up with 55P03 and changes nothing; once that
/// transaction ended, it commits.
#[tokio::test]
async fn a_transition_waits_until_every_fence_caller_ended() {
    let database = BaselineDatabase::create(&[]).await;
    let (writer, operator) = (database.session().await, database.session().await);
    assert_eq!(text_of(&operator, REQUEST_SQL).await, "REQUESTED");
    writer.run_script("BEGIN", "BEGIN").await;
    assert_eq!(text_of(&writer, FENCE_OF_LINE_2_SQL).await, "ADMITTED");

    operator
        .run_script("a short lock wait", SHORT_LOCK_WAIT_SQL)
        .await;
    let waited = operator
        .client()
        .query_one(BEGIN_SQL, &[])
        .await
        .expect_err("the transition waits for the open fence caller");
    assert_eq!(
        waited.code(),
        Some(&SqlState::LOCK_NOT_AVAILABLE),
        "{waited}"
    );
    assert_eq!(text_of(&writer, FENCE_OF_LINE_2_SQL).await, "ADMITTED");

    writer.run_script("COMMIT", "COMMIT").await;
    assert_eq!(text_of(&operator, BEGIN_SQL).await, "MIGRATING");
    assert_eq!(text_of(&writer, FENCE_OF_LINE_2_SQL).await, "LINE_ADVANCED");
}
