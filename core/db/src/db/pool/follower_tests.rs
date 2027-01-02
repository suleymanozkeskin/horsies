//! A statement with its follower on a real pool
//! ([`PooledConnection::query_with_follower`]).
//!
//! - The first pair of a connection runs in sequence; each later pair goes in
//!   one round trip, and both of its statements are written before an answer
//!   is read. A pool for a transaction pooler runs each pair in sequence.
//! - The server runs the follower in a transaction of its own after the
//!   commit of the statement.
//! - A follower never changes the answer of its statement: not when the
//!   server refuses it, when it cannot be prepared, when its session ends,
//!   when it hangs, or when it gives no answer at all.
//! - A statement that fails has its own failure, also when its follower then
//!   gives no answer.
//! - Under a watch the pair stops at two sites, and the watch can cut the
//!   follower.

use super::leaf_statement_tests::{checkout, command, pool_on, pool_on_url};
use super::*;
use crate::db::statement_sites::{SiteWatch, WatchWork};
use crate::db::TypedStatement;
use crate::db_test_support::databases::TestDatabase;
use crate::db_test_support::reply_relay::{Passing, ReplyRelay};

/// Writes the row `$1` and gives its id.
static WRITE_THE_ROW: TypedStatement = TypedStatement::new(
    "test_write_the_row",
    "INSERT INTO public.pair_rows (id) VALUES ($1::int8) RETURNING id",
    &[ParameterType::Int8],
);

/// Copies the row `$1` when its transaction sees that row.
static COPY_THE_ROW: TypedStatement = TypedStatement::new(
    "test_copy_the_row",
    "INSERT INTO public.pair_copies (id) \
     SELECT r.id FROM public.pair_rows r WHERE r.id = $1::int8 RETURNING id",
    &[ParameterType::Int8],
);

/// One divided by `$1`: the server refuses a zero when the statement runs.
static DIVIDE_ONE_BY: TypedStatement = TypedStatement::new(
    "test_divide_one_by",
    "SELECT 1 / $1::int8",
    &[ParameterType::Int8],
);

/// A statement that the server cannot prepare: its column does not exist.
static READ_NO_SUCH_COLUMN: TypedStatement = TypedStatement::new(
    "test_read_no_such_column",
    "SELECT r.no_such_column FROM public.pair_rows r WHERE r.id = $1::int8",
    &[ParameterType::Int8],
);

/// Ends the session that runs it when `$1` is above zero: the sleep meets the
/// end that the first call asked for.
static END_THE_SESSION_WHEN: TypedStatement = TypedStatement::new(
    "test_end_the_session_when",
    "SELECT CASE WHEN $1::int8 > 0 THEN pg_terminate_backend(pg_backend_pid()) END, pg_sleep(0)",
    &[ParameterType::Int8],
);

/// Sleeps for `$1` seconds.
static SLEEP_FOR: TypedStatement = TypedStatement::new(
    "test_sleep_for",
    "SELECT pg_sleep($1::int8)",
    &[ParameterType::Int8],
);

/// The bound of the outcomes that the tests of [`split_pair`] build.
const BOUND: Duration = Duration::from_secs(3);

/// The bound of a pair whose follower gives no answer in time. Test tuning:
/// the answer of the statement comes in milliseconds, and a shorter bound
/// makes the test faster. A bound below that time fails the test.
const SHORT_BOUND: Duration = Duration::from_secs(3);

/// The longest wait for the server to run a follower whose answers a relay
/// holds: polls times interval. Test tuning: the bound only ends a test whose
/// follower was never written.
const COPY_POLLS: u32 = 3_000;
const COPY_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// A driver error with no server behind it: an option of a connection string
/// that does not parse.
fn a_driver_error() -> AttemptError {
    let error = "port=no-number"
        .parse::<tokio_postgres::Config>()
        .expect_err("the text is no port");
    AttemptError {
        stage: Stage::Run,
        error,
    }
}

/// A pair that ended within its bound: the answer of its statement stands,
/// and its follower has its end with no cancel.
#[test]
fn a_pair_that_ended_gives_the_answer_of_its_statement_and_the_end_of_its_follower() {
    let ended = BoundedOutcome::Completed(Ok(FollowerAttempt::Ran));

    let (of_statement, of_follower) = split_pair(ended, Some(Ok(Vec::new())));

    assert!(matches!(of_statement, BoundedOutcome::Completed(Ok(_))));
    assert!(matches!(
        of_follower,
        FollowerOutcome::Ended(FollowerAttempt::Ran, CancelContext::NotCancelled)
    ));
}

/// A pair that ended after the cancel at its bound: the answer stands, and
/// the failure of its follower is sorted with that bound.
#[test]
fn a_pair_that_ended_after_a_cancel_gives_its_answer_and_the_bound() {
    let cancelled = BoundedOutcome::CompletedAfterCancel {
        result: Ok(FollowerAttempt::Failed(a_driver_error())),
        bound: BOUND,
    };

    let (of_statement, of_follower) = split_pair(cancelled, Some(Ok(Vec::new())));

    assert!(matches!(
        of_statement,
        BoundedOutcome::CompletedAfterCancel { result: Ok(_), bound } if bound == BOUND
    ));
    assert!(matches!(
        of_follower,
        FollowerOutcome::Ended(FollowerAttempt::Failed(_), CancelContext::CancelledAfter(bound))
            if bound == BOUND
    ));
}

/// No answer of the follower within the bound and the grace, after the answer
/// of the statement came: that answer stands, its rows or its failure, as of
/// a statement that completed after a cancel.
#[test]
fn a_pair_whose_follower_gave_no_answer_keeps_the_answer_of_its_statement() {
    let abandoned = || BoundedOutcome::Abandoned {
        bound: BOUND,
        cancel: CancelRequestOutcome::Sent,
    };

    let (rows, of_follower) = split_pair(abandoned(), Some(Ok(Vec::new())));
    assert!(matches!(
        rows,
        BoundedOutcome::CompletedAfterCancel { result: Ok(_), bound } if bound == BOUND
    ));
    assert!(matches!(
        of_follower,
        FollowerOutcome::NoReply { bound, cancel: CancelRequestOutcome::Sent } if bound == BOUND
    ));

    let (failure, of_follower) = split_pair(abandoned(), Some(Err(a_driver_error())));
    assert!(matches!(
        failure,
        BoundedOutcome::CompletedAfterCancel { result: Err(_), bound } if bound == BOUND
    ));
    assert!(matches!(of_follower, FollowerOutcome::NoReply { .. }));
}

/// A statement that failed keeps its failure, and the pair still tells what
/// became of its follower: a follower that failed too is sorted, so its
/// connection is not given back in an unknown state.
#[test]
fn a_statement_that_failed_keeps_its_failure_beside_the_end_of_its_follower() {
    let ended = BoundedOutcome::Completed(Ok(FollowerAttempt::Failed(a_driver_error())));

    let (of_statement, of_follower) = split_pair(ended, Some(Err(a_driver_error())));

    assert!(matches!(of_statement, BoundedOutcome::Completed(Err(_))));
    assert!(matches!(
        of_follower,
        FollowerOutcome::Ended(FollowerAttempt::Failed(_), CancelContext::NotCancelled)
    ));
}

/// A statement whose prepare failed, or a pair with no answer at all: the
/// outcome passes as it is, and the pair tells nothing of its follower.
#[test]
fn a_pair_whose_statement_has_no_answer_tells_nothing_of_its_follower() {
    let unprepared = split_pair(BoundedOutcome::Completed(Err(a_driver_error())), None);
    assert!(matches!(
        unprepared,
        (BoundedOutcome::Completed(Err(_)), FollowerOutcome::NotTold)
    ));
    let cancelled = BoundedOutcome::CompletedAfterCancel {
        result: Err(a_driver_error()),
        bound: BOUND,
    };
    assert!(matches!(
        split_pair(cancelled, None),
        (
            BoundedOutcome::CompletedAfterCancel { result: Err(_), .. },
            FollowerOutcome::NotTold
        )
    ));
    let abandoned = BoundedOutcome::Abandoned {
        bound: BOUND,
        cancel: CancelRequestOutcome::Sent,
    };
    assert!(matches!(
        split_pair(abandoned, None),
        (BoundedOutcome::Abandoned { .. }, FollowerOutcome::NotTold)
    ));
}

/// Makes the two tables of the pair in the schema `public`. A session of the core
/// searches only the schema of Perennial and its temporary schema, so a table with no
/// schema name would be a temporary table of this one session, and no other session
/// of a test could read it.
async fn make_the_tables(connection: &mut PooledConnection, pool: &CorePool) {
    for table in ["public.pair_rows", "public.pair_copies"] {
        let sql = format!("CREATE TABLE {table} (id int8 PRIMARY KEY)");
        command(connection, pool, &sql).await;
    }
}

/// A pool of `protocol` on a new database with the tables of the pair, and
/// one checkout of it. A test runs all its statements on that checkout.
async fn pool_with_tables(
    protocol: StatementProtocol,
) -> (TestDatabase, CorePool, PooledConnection) {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on(&database, protocol);
    let mut connection = checkout(&pool).await;
    make_the_tables(&mut connection, &pool).await;
    (database, pool, connection)
}

/// A pair whose follower runs: it writes the row `id` and runs `follower` with
/// the value `harmless`. The first such pair of a connection runs in sequence
/// and leaves the prepared form of `follower` with the connection.
async fn pair_whose_follower_runs(
    connection: &mut PooledConnection,
    pool: &CorePool,
    follower: &'static TypedStatement,
    (id, harmless): (i64, i64),
) {
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let follows = follower.bind().value(&harmless).finish();
    let followed = connection
        .query_with_follower(&write, &follows, pool.caller_work_deadline())
        .await
        .expect("the first pair runs");
    assert!(
        matches!(followed.follower, FollowerEnd::Ran),
        "{:?}",
        followed.follower
    );
}

/// The ids of `rows`, each in its first column.
fn ids_of(rows: &[Row]) -> Vec<i64> {
    rows.iter().map(|row| row.get(0)).collect()
}

/// What the tables hold of the pair of the row `id`.
#[derive(Debug, PartialEq, Eq)]
enum Stored {
    /// Neither the row nor its copy.
    Nothing,
    /// The row, and no copy.
    TheRowOnly,
    /// The row and its copy, written by one transaction.
    BothByOneTransaction,
    /// The row and its copy, each written by a transaction of its own.
    BothByTwoTransactions,
}

/// Reads what the tables hold of the pair of the row `id`.
async fn stored(connection: &mut PooledConnection, pool: &CorePool, id: i64) -> Stored {
    let answer = connection
        .query_unnamed(
            "test_rows_of_the_pair",
            CommitOfRun::ShowsNothing,
            "SELECT c.id IS NOT NULL, coalesce(r.xmin::text = c.xmin::text, false) \
             FROM public.pair_rows r LEFT JOIN public.pair_copies c ON c.id = r.id \
             WHERE r.id = $1",
            &[ParameterType::Int8],
            &[&id],
            pool.caller_work_deadline(),
        )
        .await
        .expect("read the rows of the pair");
    let Some(row) = answer.rows.first() else {
        return Stored::Nothing;
    };
    let (has_copy, by_one_transaction): (bool, bool) = (row.get(0), row.get(1));
    match (has_copy, by_one_transaction) {
        (false, _) => Stored::TheRowOnly,
        (true, true) => Stored::BothByOneTransaction,
        (true, false) => Stored::BothByTwoTransactions,
    }
}

/// That `connection` sends nothing more: its state is not known, so it left
/// its pool.
async fn assert_discarded(connection: &mut PooledConnection, pool: &CorePool) {
    let id = 0_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let next = connection
        .query(&write, pool.caller_work_deadline())
        .await
        .expect_err("a discarded connection sends nothing");
    assert!(
        matches!(
            next,
            StatementFailure::NotSent {
                cause: NotSentCause::ConnectionDiscarded,
                ..
            }
        ),
        "{next:?}"
    );
}

/// The first pair of a connection writes its statement alone and reads its
/// answer, then prepares and runs the follower: the pool counts two round
/// trips, and no prepare. The next pair goes in one. In both, the copy is the
/// work of a later transaction that saw the committed row.
#[tokio::test]
async fn the_first_pair_of_a_connection_runs_in_sequence_and_the_next_in_one_round_trip() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;

    let before = pool.statements_sent();
    pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (1, 1)).await;
    assert_eq!(pool.statements_sent() - before, 2);
    assert_eq!(
        stored(&mut connection, &pool, 1).await,
        Stored::BothByTwoTransactions
    );

    let id = 2_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let copy = COPY_THE_ROW.bind().value(&id).finish();
    let before = pool.statements_sent();
    let followed = connection
        .query_with_follower(&write, &copy, pool.caller_work_deadline())
        .await
        .expect("the pair runs");
    assert_eq!(pool.statements_sent() - before, 1);
    assert_eq!(ids_of(&followed.rows), [id]);
    assert!(
        matches!(followed.follower, FollowerEnd::Ran),
        "{:?}",
        followed.follower
    );
    assert_eq!(
        stored(&mut connection, &pool, id).await,
        Stored::BothByTwoTransactions
    );

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A pool for a transaction pooler writes one statement in one write: each
/// pair takes two round trips, the first and every later one.
#[tokio::test]
async fn a_pool_for_a_transaction_pooler_runs_each_pair_in_two_round_trips() {
    let (database, pool, mut connection) = pool_with_tables(StatementProtocol::UnnamedOnly).await;

    for id in [1_i64, 2, 3] {
        let before = pool.statements_sent();
        pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (id, id)).await;
        assert_eq!(pool.statements_sent() - before, 2, "pair {id}");
        assert_eq!(
            stored(&mut connection, &pool, id).await,
            Stored::BothByTwoTransactions,
            "pair {id}"
        );
    }

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A pool whose connections go through a relay to a new database with the
/// tables of the pair, and one checkout of it that holds the prepared form of
/// [`COPY_THE_ROW`]: its first pair wrote the row 1.
async fn relayed_pool_with_a_held_follower(
) -> (TestDatabase, ReplyRelay, CorePool, PooledConnection) {
    let database = TestDatabase::create_empty().await;
    let relay = ReplyRelay::start(database.url()).await;
    let pool = pool_on_url(
        &relay.url_through(database.url()),
        StatementProtocol::PreparedPerConnection,
    );
    let mut connection = checkout(&pool).await;
    make_the_tables(&mut connection, &pool).await;
    pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (1, 1)).await;
    (database, relay, pool, connection)
}

/// Waits until the copy of the row `id` is there, as a session of its own
/// reads it.
///
/// # Panics
///
/// When the copy is not there after [`COPY_POLLS`] reads.
async fn until_copied(reader: &tokio_postgres::Client, id: i64) {
    for _ in 0..COPY_POLLS {
        let copied: bool = reader
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM public.pair_copies WHERE id = $1)",
                &[&id],
            )
            .await
            .expect("read the copy")
            .get(0);
        match copied {
            true => return,
            false => tokio::time::sleep(COPY_POLL_INTERVAL).await,
        }
    }
    panic!("the server did not run the follower while the answers were held");
}

/// A relay holds every answer of the server. The server still runs the
/// statement and then the follower: the copy is there before the client read
/// one byte of an answer. So both were written before an answer was read.
#[tokio::test]
async fn the_follower_is_written_before_an_answer_of_its_statement_is_read() {
    let (database, relay, pool, mut connection) = relayed_pool_with_a_held_follower().await;
    let reader = crate::db_test_support::databases::connect(database.url()).await;
    let id = 2_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let copy = COPY_THE_ROW.bind().value(&id).finish();
    relay.pass(Passing::UpToReadyForQuery(0));

    let followed = {
        let pair = connection.query_with_follower(&write, &copy, pool.caller_work_deadline());
        tokio::pin!(pair);
        tokio::select! {
            biased;
            ended = &mut pair => panic!("the pair ended while every answer was held: {ended:?}"),
            () = until_copied(&reader, id) => {}
        }
        relay.pass(Passing::Every);
        pair.await.expect("the pair runs")
    };

    assert_eq!(ids_of(&followed.rows), [id]);
    assert!(
        matches!(followed.follower, FollowerEnd::Ran),
        "{:?}",
        followed.follower
    );
    drop(connection);
    pool.close();
    database.drop().await;
}

/// A follower that divides by zero in the first pair of a connection: the
/// statement keeps its rows and its commit, the failure names the follower,
/// and the connection runs the next statement.
#[tokio::test]
async fn a_follower_that_the_server_refuses_in_its_first_pair_leaves_the_answer() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    let (id, zero) = (1_i64, 0_i64);
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let refused = DIVIDE_ONE_BY.bind().value(&zero).finish();

    let followed = connection
        .query_with_follower(&write, &refused, pool.caller_work_deadline())
        .await
        .expect("the statement of the pair runs");

    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::StatementRefused { statement, .. }) => {
            assert_eq!(statement, DIVIDE_ONE_BY.name());
        }
        other => panic!("the server refuses the follower, got {other:?}"),
    }
    assert_eq!(stored(&mut connection, &pool, id).await, Stored::TheRowOnly);

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A follower that divides by zero in a pair of one round trip: the statement
/// keeps its rows and its commit, and the connection runs the next statement.
/// The connection keeps the prepared form of that follower: a refusal of one
/// run says nothing about the form, so the next pair goes in one round trip.
#[tokio::test]
async fn a_follower_that_the_server_refuses_in_one_round_trip_leaves_the_answer() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &DIVIDE_ONE_BY, (1, 1)).await;
    let (id, zero, one) = (2_i64, 0_i64, 1_i64);
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let refused = DIVIDE_ONE_BY.bind().value(&zero).finish();

    let before = pool.statements_sent();
    let followed = connection
        .query_with_follower(&write, &refused, pool.caller_work_deadline())
        .await
        .expect("the statement of the pair runs");

    assert_eq!(pool.statements_sent() - before, 1);
    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::StatementRefused { statement, .. }) => {
            assert_eq!(statement, DIVIDE_ONE_BY.name());
        }
        other => panic!("the server refuses the follower, got {other:?}"),
    }
    let next = 3_i64;
    let write = WRITE_THE_ROW.bind().value(&next).finish();
    let divides = DIVIDE_ONE_BY.bind().value(&one).finish();
    let before = pool.statements_sent();
    let again = connection
        .query_with_follower(&write, &divides, pool.caller_work_deadline())
        .await
        .expect("the next pair runs");
    assert_eq!(pool.statements_sent() - before, 1);
    assert!(
        matches!(again.follower, FollowerEnd::Ran),
        "{:?}",
        again.follower
    );

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A follower that the server cannot prepare: the statement ran first and
/// alone, it keeps its rows, and the failure names the follower.
#[tokio::test]
async fn a_follower_that_cannot_be_prepared_leaves_the_answer_of_its_statement() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    let id = 1_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let unprepared = READ_NO_SUCH_COLUMN.bind().value(&id).finish();

    let followed = connection
        .query_with_follower(&write, &unprepared, pool.caller_work_deadline())
        .await
        .expect("the statement of the pair runs");

    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::StatementRefused { statement, .. }) => {
            assert_eq!(statement, READ_NO_SUCH_COLUMN.name());
        }
        other => panic!("the server refuses the prepare of the follower, got {other:?}"),
    }
    assert_eq!(stored(&mut connection, &pool, id).await, Stored::TheRowOnly);

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A follower that ends its session, in a pair of one round trip: the
/// statement keeps its rows and its commit, the end of the follower is
/// unknown, and the connection sends nothing more.
#[tokio::test]
async fn a_follower_whose_session_ends_leaves_the_answer_and_discards_the_connection() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &END_THE_SESSION_WHEN, (1, 0)).await;
    let (id, ends_it) = (2_i64, 1_i64);
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let ends = END_THE_SESSION_WHEN.bind().value(&ends_it).finish();

    let followed = connection
        .query_with_follower(&write, &ends, pool.caller_work_deadline())
        .await
        .expect("the statement of the pair runs");

    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::OutcomeUnknown { statement, .. }) => {
            assert_eq!(statement, END_THE_SESSION_WHEN.name());
        }
        other => panic!("the answer of the follower is lost, got {other:?}"),
    }
    assert_discarded(&mut connection, &pool).await;
    drop(connection);
    let mut other = checkout(&pool).await;
    assert_eq!(stored(&mut other, &pool, id).await, Stored::TheRowOnly);

    drop(other);
    pool.close();
    database.drop().await;
}

/// A follower that sleeps far longer than the bound of the pair: the pool
/// cancels it at the bound. The statement keeps its rows and its commit, the
/// failure names the follower and the cancel after the bound, and the
/// connection sends nothing more.
#[tokio::test]
async fn a_follower_that_hangs_is_cancelled_at_the_bound_and_leaves_the_answer() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &SLEEP_FOR, (1, 0)).await;
    let (id, ten_minutes) = (2_i64, 600_i64);
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let hangs = SLEEP_FOR.bind().value(&ten_minutes).finish();

    let began = Instant::now();
    let followed = connection
        .query_with_follower(&write, &hangs, WorkDeadline::caller_work(SHORT_BOUND))
        .await
        .expect("the statement of the pair runs");
    let took = began.elapsed();

    assert!(took >= SHORT_BOUND, "the pair ended after {took:?}");
    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::StatementRefused {
            statement,
            cause: RefusalCause::CancelledAfterBound { .. },
        }) => assert_eq!(statement, SLEEP_FOR.name()),
        other => panic!("the pool cancels the follower at the bound, got {other:?}"),
    }
    assert_discarded(&mut connection, &pool).await;
    drop(connection);
    let mut other = checkout(&pool).await;
    assert_eq!(stored(&mut other, &pool, id).await, Stored::TheRowOnly);

    drop(other);
    pool.close();
    database.drop().await;
}

/// A relay lets the answer of the statement pass and holds the answer of the
/// follower for ever. The bound ends, the cancel changes nothing, and the
/// grace ends: the rows of the statement are still the answer, the end of the
/// follower is "no reply", and the connection sends nothing more.
#[tokio::test]
async fn no_answer_of_the_follower_leaves_the_rows_of_its_statement() {
    let (database, relay, pool, mut connection) = relayed_pool_with_a_held_follower().await;
    let id = 2_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let copy = COPY_THE_ROW.bind().value(&id).finish();
    relay.pass(Passing::UpToReadyForQuery(1));

    let followed = connection
        .query_with_follower(&write, &copy, WorkDeadline::caller_work(SHORT_BOUND))
        .await
        .expect("the rows of the statement are the answer");
    relay.pass(Passing::Every);

    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::OutcomeUnknown {
            statement,
            cause: UnknownOutcomeCause::NoReplyWithinBound { .. },
        }) => assert_eq!(statement, COPY_THE_ROW.name()),
        other => panic!("the follower gave no reply, got {other:?}"),
    }
    assert_discarded(&mut connection, &pool).await;

    drop(connection);
    pool.close();
    database.drop().await;
}

/// The server refuses the statement, and a relay holds the answer of the
/// follower for ever. The refusal is still the answer of the pair, not an
/// unknown outcome, and the connection sends nothing more.
#[tokio::test]
async fn a_refused_statement_keeps_its_refusal_when_its_follower_gives_no_answer() {
    let (database, relay, pool, mut connection) = relayed_pool_with_a_held_follower().await;
    let written_before = 1_i64;
    let write = WRITE_THE_ROW.bind().value(&written_before).finish();
    let copy = COPY_THE_ROW.bind().value(&written_before).finish();
    relay.pass(Passing::UpToReadyForQuery(1));

    let failure = connection
        .query_with_follower(&write, &copy, WorkDeadline::caller_work(SHORT_BOUND))
        .await
        .expect_err("the server refuses a second row with the same id");
    relay.pass(Passing::Every);

    match failure {
        StatementFailure::StatementRefused { statement, .. } => {
            assert_eq!(statement, WRITE_THE_ROW.name());
        }
        other => panic!("the refusal of the statement is the answer, got {other:?}"),
    }
    assert_discarded(&mut connection, &pool).await;

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A statement that the server refuses, because its row is there, in a pair
/// of one round trip: the failure names the statement. The server still ran
/// the follower, so the connection runs the next pair, and in one round trip.
#[tokio::test]
async fn a_statement_that_the_server_refuses_fails_as_itself() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &DIVIDE_ONE_BY, (1, 1)).await;
    let (written_before, one) = (1_i64, 1_i64);
    let write = WRITE_THE_ROW.bind().value(&written_before).finish();
    let divides = DIVIDE_ONE_BY.bind().value(&one).finish();

    let before = pool.statements_sent();
    let failure = connection
        .query_with_follower(&write, &divides, pool.caller_work_deadline())
        .await
        .expect_err("the server refuses a second row with the same id");

    assert_eq!(pool.statements_sent() - before, 1);
    match failure {
        StatementFailure::StatementRefused { statement, .. } => {
            assert_eq!(statement, WRITE_THE_ROW.name());
        }
        other => panic!("the server refuses the statement, got {other:?}"),
    }
    let before = pool.statements_sent();
    pair_whose_follower_runs(&mut connection, &pool, &DIVIDE_ONE_BY, (2, 1)).await;
    assert_eq!(pool.statements_sent() - before, 1);

    drop(connection);
    pool.close();
    database.drop().await;
}

/// The server refuses the statement and then its follower, in a pair of one
/// round trip: the row 1 and its copy are there, so each of the two inserts
/// breaks a primary key. The failure is that of the statement. The answer of
/// the follower was read too: the connection runs the next pair, and in one
/// round trip.
#[tokio::test]
async fn a_refused_statement_with_a_refused_follower_fails_as_the_statement() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (1, 1)).await;
    let written_before = 1_i64;
    let write = WRITE_THE_ROW.bind().value(&written_before).finish();
    let copy = COPY_THE_ROW.bind().value(&written_before).finish();

    let before = pool.statements_sent();
    let failure = connection
        .query_with_follower(&write, &copy, pool.caller_work_deadline())
        .await
        .expect_err("the server refuses a second row with the same id");

    assert_eq!(pool.statements_sent() - before, 1);
    match failure {
        StatementFailure::StatementRefused { statement, .. } => {
            assert_eq!(statement, WRITE_THE_ROW.name());
        }
        other => panic!("the server refuses the statement, got {other:?}"),
    }
    assert_eq!(
        stored(&mut connection, &pool, written_before).await,
        Stored::BothByTwoTransactions
    );
    let before = pool.statements_sent();
    pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (2, 2)).await;
    assert_eq!(pool.statements_sent() - before, 1);
    assert_eq!(
        stored(&mut connection, &pool, 2).await,
        Stored::BothByTwoTransactions
    );

    drop(connection);
    pool.close();
    database.drop().await;
}

/// The server refuses the statement, and then the follower ends the session,
/// in a pair of one round trip: the failure is that of the statement, and the
/// connection sends nothing more. A refusal alone would leave it in its pool.
#[tokio::test]
async fn a_refused_statement_whose_follower_ends_the_session_discards_the_connection() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &END_THE_SESSION_WHEN, (1, 0)).await;
    let (written_before, ends_it) = (1_i64, 1_i64);
    let write = WRITE_THE_ROW.bind().value(&written_before).finish();
    let ends = END_THE_SESSION_WHEN.bind().value(&ends_it).finish();

    let failure = connection
        .query_with_follower(&write, &ends, pool.caller_work_deadline())
        .await
        .expect_err("the server refuses a second row with the same id");

    match failure {
        StatementFailure::StatementRefused { statement, .. } => {
            assert_eq!(statement, WRITE_THE_ROW.name());
        }
        other => panic!("the server refuses the statement, got {other:?}"),
    }
    assert_discarded(&mut connection, &pool).await;

    drop(connection);
    pool.close();
    database.drop().await;
}

/// A caller that drops the pair before an answer came leaves the connection
/// discarded: the server runs the two statements, and their answers are still
/// on their way. A relay holds every answer, and the copy shows that the
/// server ran both.
#[tokio::test]
async fn a_pair_that_its_caller_drops_leaves_the_connection_discarded() {
    let (database, relay, pool, mut connection) = relayed_pool_with_a_held_follower().await;
    let reader = crate::db_test_support::databases::connect(database.url()).await;
    let id = 2_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let copy = COPY_THE_ROW.bind().value(&id).finish();
    relay.pass(Passing::UpToReadyForQuery(0));

    {
        let pair = connection.query_with_follower(&write, &copy, pool.caller_work_deadline());
        tokio::pin!(pair);
        tokio::select! {
            biased;
            ended = &mut pair => panic!("the pair ended while every answer was held: {ended:?}"),
            () = until_copied(&reader, id) => {}
        }
    }
    relay.pass(Passing::Every);

    assert_discarded(&mut connection, &pool).await;
    drop(connection);
    pool.close();
    database.drop().await;
}

/// A connection that the run of a follower left discarded holds no form of
/// that follower and stays discarded. A follower that ran to its end after
/// the cancel request at its bound leaves it so, and that request can still
/// reach the backend: the connection must not go back to its pool.
#[tokio::test]
async fn a_connection_that_its_follower_left_discarded_holds_nothing_and_stays_discarded() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    let one = 1_i64;
    let divides = DIVIDE_ONE_BY.bind().value(&one).finish();
    let _ran = connection
        .query(&divides, pool.caller_work_deadline())
        .await
        .expect("the follower runs");
    connection.discard();

    connection
        .hold_follower(&divides, pool.caller_work_deadline())
        .await;

    let held = connection.pooled().followers.held(DIVIDE_ONE_BY.name());
    assert!(held.is_none(), "a discarded connection holds no follower");
    assert_discarded(&mut connection, &pool).await;
    drop(connection);
    pool.close();
    database.drop().await;
}

/// Under a watch of the database each statement of the pair has a site of its
/// own. The watch refuses the follower: the statement keeps its rows and its
/// commit, and no copy is written.
#[tokio::test]
async fn a_watch_runs_the_pair_at_two_sites_and_can_cut_the_follower() {
    let (database, pool, mut connection) =
        pool_with_tables(StatementProtocol::PreparedPerConnection).await;
    pair_whose_follower_runs(&mut connection, &pool, &COPY_THE_ROW, (1, 1)).await;
    let id = 2_i64;
    let write = WRITE_THE_ROW.bind().value(&id).finish();
    let copy = COPY_THE_ROW.bind().value(&id).finish();
    let watch = SiteWatch::install(
        database.name(),
        WatchWork::RefuseEach {
            statement: COPY_THE_ROW.name().to_owned(),
        },
    );
    watch.count_from_now();

    let followed = connection
        .query_with_follower(&write, &copy, pool.caller_work_deadline())
        .await
        .expect("the statement of the pair runs");

    watch.stop_counting();
    assert!(watch.acted(), "the watch refused the follower");
    let sites: Vec<String> = watch
        .sites()
        .into_iter()
        .map(|site| site.name.statement)
        .collect();
    assert_eq!(sites, [WRITE_THE_ROW.name(), COPY_THE_ROW.name()]);
    assert_eq!(ids_of(&followed.rows), [id]);
    match followed.follower {
        FollowerEnd::Failed(StatementFailure::StatementRefused { statement, .. }) => {
            assert_eq!(statement, COPY_THE_ROW.name());
        }
        other => panic!("the watch refuses the follower, got {other:?}"),
    }
    drop(watch);
    assert_eq!(stored(&mut connection, &pool, id).await, Stored::TheRowOnly);

    drop(connection);
    pool.close();
    database.drop().await;
}
