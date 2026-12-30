//! The reads that a transaction sends ahead of their calls
//! ([`crate::db::Transaction::read_ahead`]), on a real pool: a group is one round trip, each
//! call takes its own answer, a write drops the answers that are left, a refusal comes at the
//! call of its read, and a pool for a transaction pooler sends each read by itself.

use super::leaf_statement_tests::{checkout, command, pool_on};
use super::*;
use crate::db::{IsolationLevel, Transaction, TypedStatement};
use crate::db_test_support::databases::TestDatabase;

static COUNT_ROWS: TypedStatement = TypedStatement::new(
    "test_count_rows",
    "SELECT count(*) FROM read_ahead_rows WHERE id >= $1",
    &[ParameterType::Int4],
);

static ADD_ROW: TypedStatement = TypedStatement::new(
    "test_add_row",
    "INSERT INTO read_ahead_rows (id) VALUES ($1)",
    &[ParameterType::Int4],
);

static DIVIDE_BY: TypedStatement = TypedStatement::new(
    "test_divide_by",
    "SELECT (10 / $1)::int8",
    &[ParameterType::Int4],
);

/// A pool on a database whose table `read_ahead_rows` has the rows 1, 2 and 3.
async fn pool_with_rows(database: &TestDatabase, protocol: StatementProtocol) -> CorePool {
    let pool = pool_on(database, protocol);
    let mut connection = checkout(&pool).await;
    command(
        &mut connection,
        &pool,
        "CREATE TABLE read_ahead_rows AS SELECT id FROM generate_series(1, 3) AS id",
    )
    .await;
    drop(connection);
    pool
}

async fn begin<'c>(connection: &'c mut PooledConnection, pool: &CorePool) -> Transaction<'c> {
    connection
        .begin(IsolationLevel::ReadCommitted, pool.caller_work_deadline())
        .await
        .expect("begin the transaction")
}

/// The one int8 that `statement` answers for `value`.
async fn number(
    tx: &mut Transaction<'_>,
    pool: &CorePool,
    statement: &'static TypedStatement,
    value: i32,
) -> Result<i64, StatementFailure> {
    let rows = tx
        .query(
            &statement.bind().value(&value).finish(),
            pool.caller_work_deadline(),
        )
        .await?;
    Ok(rows.first().expect("one row").get(0))
}

/// Sends `statement` ahead, once for each value of `values`, in their order.
async fn send_ahead(
    tx: &mut Transaction<'_>,
    pool: &CorePool,
    statement: &'static TypedStatement,
    values: &[i32],
) {
    let reads = values
        .iter()
        .map(|value| AheadRead::of(&statement.bind().value(value).finish()))
        .collect();
    tx.read_ahead(reads, pool.caller_work_deadline()).await;
}

/// Three reads cost one round trip, and each call has the answer of its own values.
#[tokio::test]
async fn reads_sent_ahead_cost_one_round_trip_and_answer_their_own_calls() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_with_rows(&database, StatementProtocol::PreparedPerConnection).await;
    let mut connection = checkout(&pool).await;
    let mut tx = begin(&mut connection, &pool).await;

    let before = pool.statements_sent();
    send_ahead(&mut tx, &pool, &COUNT_ROWS, &[1, 2, 3]).await;
    for (from, expected) in [(1, 3), (2, 2), (3, 1)] {
        let counted = number(&mut tx, &pool, &COUNT_ROWS, from).await;
        assert_eq!(counted.expect("the read runs"), expected, "from {from}");
    }

    assert_eq!(pool.statements_sent() - before, 1);
}

/// A write behind the group drops the answers that no call took: the next call of a read of
/// the group goes to the server, and it sees the write.
#[tokio::test]
async fn a_write_drops_the_answers_that_are_left() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_with_rows(&database, StatementProtocol::PreparedPerConnection).await;
    let mut connection = checkout(&pool).await;
    let mut tx = begin(&mut connection, &pool).await;

    send_ahead(&mut tx, &pool, &COUNT_ROWS, &[1]).await;
    let added = tx
        .execute(
            &ADD_ROW.bind().value(&4).finish(),
            pool.caller_work_deadline(),
        )
        .await;
    assert_eq!(added.expect("the write runs"), 1);

    let counted = number(&mut tx, &pool, &COUNT_ROWS, 1).await;
    assert_eq!(counted.expect("the read runs"), 4);
}

/// The second read of a group is refused. The first call has its answer, the call of the
/// second read has the refusal under its own name, and the transaction takes nothing more.
#[tokio::test]
async fn a_refused_read_fails_its_own_call_and_ends_the_transaction() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_with_rows(&database, StatementProtocol::PreparedPerConnection).await;
    let mut connection = checkout(&pool).await;
    let mut tx = begin(&mut connection, &pool).await;

    send_ahead(&mut tx, &pool, &DIVIDE_BY, &[5, 0, 2]).await;
    let first = number(&mut tx, &pool, &DIVIDE_BY, 5).await;
    assert_eq!(first.expect("the read before the refusal"), 2);
    let refused = number(&mut tx, &pool, &DIVIDE_BY, 0).await;
    assert!(
        matches!(
            refused,
            Err(StatementFailure::StatementRefused {
                statement: "test_divide_by",
                ..
            })
        ),
        "{refused:?}"
    );
    let after = number(&mut tx, &pool, &DIVIDE_BY, 2).await;
    assert!(
        matches!(after, Err(StatementFailure::NotSent { .. })),
        "{after:?}"
    );
}

/// A transaction whose group had a refusal that no call took does not commit its writes.
#[tokio::test]
async fn a_commit_behind_a_refused_read_does_not_answer_that_it_committed() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_with_rows(&database, StatementProtocol::PreparedPerConnection).await;
    let mut connection = checkout(&pool).await;
    let mut tx = begin(&mut connection, &pool).await;

    send_ahead(&mut tx, &pool, &DIVIDE_BY, &[0]).await;
    let committed = tx.commit(pool.caller_work_deadline()).await;

    assert!(committed.is_err(), "{committed:?}");
}

/// A pool for a transaction pooler sends nothing ahead: each call sends its own statement, with
/// the same answers.
#[tokio::test]
async fn a_pool_for_a_transaction_pooler_sends_each_read_at_its_call() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_with_rows(&database, StatementProtocol::UnnamedOnly).await;
    let mut connection = checkout(&pool).await;
    let mut tx = begin(&mut connection, &pool).await;

    let before = pool.statements_sent();
    send_ahead(&mut tx, &pool, &COUNT_ROWS, &[1, 2]).await;
    assert_eq!(pool.statements_sent() - before, 0);
    for (from, expected) in [(1, 3), (2, 2)] {
        let counted = number(&mut tx, &pool, &COUNT_ROWS, from).await;
        assert_eq!(counted.expect("the read runs"), expected, "from {from}");
    }
    assert_eq!(pool.statements_sent() - before, 2);
}
