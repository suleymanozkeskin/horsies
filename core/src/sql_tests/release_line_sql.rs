//! The release line of migration 1012: the single-session cases
//! (`cases/release_line_cases.sql`), and the two-session cases of the write
//! fence and of the start of the advance migrations: a transaction whose
//! snapshot and prepared statement are older than a transition reads the
//! answer of that transition; a transition waits until every transaction
//! that called the fence ended; a take that read the settled line before a
//! request committed stops the start of the migrations; the start refuses a
//! transaction that is not READ COMMITTED; a function of the caller's
//! transaction whose snapshot is older than a transition answers the line
//! stage of the fence, not the row of its snapshot.

use tokio_postgres::error::SqlState;

use super::baseline_lifecycle_functions::wait_for_lock;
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

/// The most rows that the drain read of a test reads.
const DRAIN_BATCH: i32 = 10_000;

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

/// The take of `worker_id` at this build's line; answers its outcome.
fn take_sql(worker_id: &str) -> String {
    format!(
        "SELECT outcome FROM horsies_take_worker_liveness('{worker_id}', {}, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])",
        own_line()
    )
}

/// The count of workers below the next line whose liveness lock is held, as
/// the drain read of the operator command sees them.
fn held_below_next_line_sql() -> String {
    format!(
        "SELECT count(*)::text FROM horsies_live_workers_below_line({}, {DRAIN_BATCH}) \
         WHERE liveness_lock = 'HELD'",
        own_line() + 1
    )
}

/// The state of the stored line.
const STATE_SQL: &str = "SELECT state FROM horsies_release_line_state()";

/// Settles the advance to the next line; answers its outcome.
fn settle_sql() -> String {
    format!("SELECT horsies_settle_line_advance({})", own_line() + 1)
}

/// The stored row as the snapshot of the reading transaction holds it:
/// `state:settled_line`.
const ROW_SQL: &str =
    "SELECT r.state || ':' || r.settled_line FROM horsies_release_line r WHERE r.only_row";

/// A function of the caller's transaction that calls the write fence first:
/// its name and the count of its arguments after the release line.
struct CallerTransactionFunction {
    name: &'static str,
    arguments_after_the_line: usize,
}

/// The line answer of `function` called with this build's line and every
/// other argument NULL (the fence answers before any other check):
/// `outcome:state:settled_line:target_line`, each `-` when NULL.
fn line_answer_sql(function: &CallerTransactionFunction) -> String {
    let nulls = vec!["NULL"; function.arguments_after_the_line].join(", ");
    format!(
        "SELECT concat_ws(':', a.outcome, COALESCE(a.stored_state, '-'), \
         COALESCE(a.stored_settled_line::text, '-'), COALESCE(a.stored_target_line::text, '-')) \
         FROM {}({}, {nulls}) a",
        function.name,
        own_line()
    )
}

/// One REPEATABLE READ transaction on `caller` whose snapshot is older than
/// the transition `transition` that `operator` commits; it calls `function`
/// and answers its line answer and the row of its snapshot. The transaction
/// is rolled back.
async fn line_answer_after(
    caller: &Session,
    operator: &Session,
    function: &CallerTransactionFunction,
    transition: &str,
    transition_outcome: &str,
) -> (String, String) {
    caller
        .run_script(
            "an old snapshot",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;
    assert_eq!(text_of(operator, transition).await, transition_outcome);
    let answer = text_of(caller, &line_answer_sql(function)).await;
    let row = text_of(caller, ROW_SQL).await;
    caller.run_script("ROLLBACK", "ROLLBACK").await;
    (answer, row)
}

/// A REPEATABLE READ transaction whose snapshot is older than a transition
/// calls `function`: its outcome and its stage come from the fence, not from
/// the row of its snapshot.
///
/// - The snapshot holds SETTLED at this build's line, and the advance away
///   from it started its migrations: RELEASE_LINE_SUPERSEDED with the
///   migrating stage (the row of the snapshot would give
///   RELEASE_LINE_NEWER with this build's own line).
/// - The snapshot holds MIGRATING from this build's line, and the advance
///   settled: RELEASE_LINE_NEWER with the settled next line.
async fn a_snapshot_older_than_a_transition_answers_the_stage_of_the_fence(
    function: CallerTransactionFunction,
) {
    let database = BaselineDatabase::create(&[]).await;
    let (caller, operator) = (database.session().await, database.session().await);
    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    let own = own_line();
    let next = own + 1;

    let (answer, row) =
        line_answer_after(&caller, &operator, &function, &begin_sql(), "MIGRATING").await;
    assert_eq!(row, format!("ADVANCE_REQUESTED:{own}"), "{}", function.name);
    assert_eq!(
        answer,
        format!("RELEASE_LINE_SUPERSEDED:MIGRATING:{own}:{next}"),
        "{}",
        function.name
    );

    let (answer, row) =
        line_answer_after(&caller, &operator, &function, &settle_sql(), "SETTLED").await;
    assert_eq!(row, format!("MIGRATING:{own}"), "{}", function.name);
    assert_eq!(
        answer,
        format!("RELEASE_LINE_NEWER:SETTLED:{next}:-"),
        "{}",
        function.name
    );
}

#[tokio::test]
async fn a_send_in_whose_snapshot_is_older_than_a_transition_answers_the_stage_of_the_fence() {
    a_snapshot_older_than_a_transition_answers_the_stage_of_the_fence(CallerTransactionFunction {
        name: "horsies_send_in",
        arguments_after_the_line: 25,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_read_whose_snapshot_is_older_than_a_transition_answers_the_stage_of_the_fence()
{
    a_snapshot_older_than_a_transition_answers_the_stage_of_the_fence(CallerTransactionFunction {
        name: "horsies_rerun_in_read",
        arguments_after_the_line: 3,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_whose_snapshot_is_older_than_a_transition_answers_the_stage_of_the_fence() {
    a_snapshot_older_than_a_transition_answers_the_stage_of_the_fence(CallerTransactionFunction {
        name: "horsies_rerun_in",
        arguments_after_the_line: 24,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_refusal_whose_snapshot_is_older_than_a_transition_answers_the_stage_of_the_fence(
) {
    a_snapshot_older_than_a_transition_answers_the_stage_of_the_fence(CallerTransactionFunction {
        name: "horsies_rerun_in_refusal",
        arguments_after_the_line: 6,
    })
    .await;
}

/// The line answer of `function` called with the release line `line` and
/// every other argument NULL: `outcome:failure`, where `failure` is `-` when
/// the four failure columns are NULL, else
/// `version:sqlstate:text` of the recorded failure.
fn failure_answer_sql(function: &CallerTransactionFunction, line: i32) -> String {
    let nulls = vec!["NULL"; function.arguments_after_the_line].join(", ");
    format!(
        "SELECT a.outcome || ':' || CASE WHEN num_nonnulls(a.migration_failed_at, \
         a.migration_failed_version, a.migration_failed_sqlstate, a.migration_failure) = 4 \
         THEN a.migration_failed_version || ':' || a.migration_failed_sqlstate || ':' || \
         a.migration_failure \
         WHEN num_nonnulls(a.migration_failed_at, a.migration_failed_version, \
         a.migration_failed_sqlstate, a.migration_failure) = 0 THEN '-' ELSE 'PARTIAL' END \
         FROM {}({line}, {nulls}) a",
        function.name,
    )
}

/// Records a refused migration of the advance to `to_line`.
fn record_failure_to_sql(to_line: i32) -> String {
    format!(
        "SELECT horsies_record_line_migration_failure({to_line}, 1024, '23505', 'a test refusal')"
    )
}

/// Records a refused migration of the advance to the next line.
fn record_failure_sql() -> String {
    record_failure_to_sql(own_line() + 1)
}

/// Requests the advance from `from_line` to `to_line`; answers its outcome.
fn request_between_sql(from_line: i32, to_line: i32) -> String {
    format!(
        "SELECT outcome FROM horsies_request_line_advance({from_line}, {to_line}, \
         'release line sql test')"
    )
}

/// A function of the caller's transaction that the fence refuses as not yet
/// advanced answers the failure columns of the release line in the same
/// statement as the stage, from the snapshot of that statement.
///
/// - While the advance away from this build's line migrates, a caller of
///   the next line is refused as not yet advanced: no record, no failure
///   columns.
/// - A REPEATABLE READ transaction whose snapshot is older than the record
///   reads no failure (the row of its snapshot holds none): the refusal
///   stands.
/// - A READ COMMITTED call after the record reads the four failure columns.
/// - A caller of this build's line (the advance runs away from it) is
///   refused as superseded: no failure columns, although the record exists.
async fn a_refusal_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot(
    function: CallerTransactionFunction,
) {
    let database = BaselineDatabase::create(&[]).await;
    let (caller, operator) = (database.session().await, database.session().await);
    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    assert_eq!(text_of(&operator, &begin_sql()).await, "MIGRATING");
    let next = own_line() + 1;
    let not_yet = failure_answer_sql(&function, next);
    let superseded = failure_answer_sql(&function, own_line());
    let name = function.name;

    assert_eq!(
        text_of(&caller, &not_yet).await,
        "RELEASE_LINE_NOT_YET_ADVANCED:-",
        "{name}: no record"
    );

    caller
        .run_script(
            "an old snapshot",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;
    assert_eq!(text_of(&operator, &record_failure_sql()).await, "RECORDED");
    assert_eq!(
        text_of(&caller, &not_yet).await,
        "RELEASE_LINE_NOT_YET_ADVANCED:-",
        "{name}: a snapshot older than the record"
    );
    caller.run_script("ROLLBACK", "ROLLBACK").await;

    assert_eq!(
        text_of(&caller, &not_yet).await,
        "RELEASE_LINE_NOT_YET_ADVANCED:1024:23505:a test refusal",
        "{name}: a new statement after the record"
    );
    assert_eq!(
        text_of(&caller, &superseded).await,
        "RELEASE_LINE_SUPERSEDED:-",
        "{name}: a caller of the line that the advance leaves"
    );
}

#[tokio::test]
async fn a_send_in_refused_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot() {
    a_refusal_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot(
        CallerTransactionFunction {
            name: "horsies_send_in",
            arguments_after_the_line: 25,
        },
    )
    .await;
}

#[tokio::test]
async fn a_rerun_in_read_refused_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot() {
    a_refusal_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot(
        CallerTransactionFunction {
            name: "horsies_rerun_in_read",
            arguments_after_the_line: 3,
        },
    )
    .await;
}

#[tokio::test]
async fn a_rerun_in_refused_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot() {
    a_refusal_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot(
        CallerTransactionFunction {
            name: "horsies_rerun_in",
            arguments_after_the_line: 24,
        },
    )
    .await;
}

#[tokio::test]
async fn a_rerun_in_refusal_refused_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot()
{
    a_refusal_as_not_yet_advanced_carries_the_failure_record_of_its_snapshot(
        CallerTransactionFunction {
            name: "horsies_rerun_in_refusal",
            arguments_after_the_line: 6,
        },
    )
    .await;
}

/// A REPEATABLE READ transaction whose snapshot holds the failure of the
/// advance from this build's line to the next line (MIGRATING, recorded)
/// calls `function` after that advance settled and the advance from the
/// next line to the one after it began its migrations: the refusal stands
/// as not yet advanced with no failure columns. The failure of the older
/// advance is not the failure of the advance that migrates.
async fn a_refusal_names_no_failure_of_an_older_advance_in_its_snapshot(
    function: CallerTransactionFunction,
) {
    let database = BaselineDatabase::create(&[]).await;
    let (caller, operator) = (database.session().await, database.session().await);
    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;
    let (own, next, after_next) = (own_line(), own_line() + 1, own_line() + 2);
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    assert_eq!(text_of(&operator, &begin_sql()).await, "MIGRATING");
    assert_eq!(text_of(&operator, &record_failure_sql()).await, "RECORDED");
    let name = function.name;

    caller
        .run_script(
            "an old snapshot",
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;",
        )
        .await;
    assert_eq!(text_of(&operator, &settle_sql()).await, "SETTLED");
    assert_eq!(
        text_of(&operator, &request_between_sql(next, after_next)).await,
        "REQUESTED"
    );
    assert_eq!(
        text_of(
            &operator,
            &format!("SELECT horsies_begin_line_migration({after_next})")
        )
        .await,
        "MIGRATING"
    );

    assert_eq!(
        text_of(&caller, ROW_SQL).await,
        format!("MIGRATING:{own}"),
        "{name}: the snapshot holds the older advance"
    );
    assert_eq!(
        text_of(&caller, &failure_answer_sql(&function, after_next)).await,
        "RELEASE_LINE_NOT_YET_ADVANCED:-",
        "{name}: the failure of the older advance"
    );
    caller.run_script("ROLLBACK", "ROLLBACK").await;

    assert_eq!(
        text_of(&operator, &record_failure_to_sql(after_next)).await,
        "RECORDED"
    );
    assert_eq!(
        text_of(&caller, &failure_answer_sql(&function, after_next)).await,
        "RELEASE_LINE_NOT_YET_ADVANCED:1024:23505:a test refusal",
        "{name}: a new statement after the record of the advance that migrates"
    );
}

#[tokio::test]
async fn a_send_in_refused_with_an_older_snapshot_names_no_failure_of_an_older_advance() {
    a_refusal_names_no_failure_of_an_older_advance_in_its_snapshot(CallerTransactionFunction {
        name: "horsies_send_in",
        arguments_after_the_line: 25,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_read_refused_with_an_older_snapshot_names_no_failure_of_an_older_advance() {
    a_refusal_names_no_failure_of_an_older_advance_in_its_snapshot(CallerTransactionFunction {
        name: "horsies_rerun_in_read",
        arguments_after_the_line: 3,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_refused_with_an_older_snapshot_names_no_failure_of_an_older_advance() {
    a_refusal_names_no_failure_of_an_older_advance_in_its_snapshot(CallerTransactionFunction {
        name: "horsies_rerun_in",
        arguments_after_the_line: 24,
    })
    .await;
}

#[tokio::test]
async fn a_rerun_in_refusal_refused_with_an_older_snapshot_names_no_failure_of_an_older_advance() {
    a_refusal_names_no_failure_of_an_older_advance_in_its_snapshot(CallerTransactionFunction {
        name: "horsies_rerun_in_refusal",
        arguments_after_the_line: 6,
    })
    .await;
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

/// A worker's take reads the settled line, takes its lock and writes its
/// row; before its transaction commits, the request commits and the drain
/// read finds no held lock below the target (the take's row is not visible
/// yet). The start of the migrations waits for the take's transaction (the
/// take holds ACCESS SHARE on the line table), then sees the committed row
/// with its held lock and answers WORKERS_LIVE: the migrations do not start
/// while a worker of the drained line holds its lock.
#[tokio::test]
async fn a_take_that_read_the_line_before_the_request_stops_the_start_of_the_migrations() {
    let database = BaselineDatabase::create(&[]).await;
    let (worker, operator, observer) = (
        database.session().await,
        database.session().await,
        database.session().await,
    );
    worker.run_script("BEGIN", "BEGIN").await;
    assert_eq!(text_of(&worker, &take_sql("R-race")).await, "TAKEN");
    assert_eq!(text_of(&operator, &request_sql()).await, "REQUESTED");
    assert_eq!(
        text_of(&operator, &held_below_next_line_sql()).await,
        "0",
        "the drain read does not see the take that has not committed"
    );
    operator
        .run_script("a bounded lock wait", TRANSITION_LOCK_WAIT_SQL)
        .await;

    let begin = begin_sql();
    let (began, ()) = tokio::join!(text_of(&operator, &begin), async {
        wait_for_lock(
            &observer,
            operator.backend_pid(),
            "relation",
            "the start of the migrations waits for the take",
        )
        .await;
        worker.run_script("COMMIT", "COMMIT").await;
    });

    assert_eq!(began, "WORKERS_LIVE");
    assert_eq!(text_of(&observer, STATE_SQL).await, "ADVANCE_REQUESTED");
    assert_eq!(text_of(&observer, &held_below_next_line_sql()).await, "1");
}

/// The start of the migrations refuses a transaction that is not READ
/// COMMITTED (its check of the held locks would read a snapshot older than
/// its lock), with 25000, and changes nothing.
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
