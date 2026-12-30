//! A pool whose connection lost a prepared statement ([`super::session_names`]).

use super::leaf_statement_tests::{checkout, pool_on_url};
use super::*;
use crate::db::{Transience, TypedStatement};
use crate::db_test_support::databases::TestDatabase;

static READ_THE_BACKEND: TypedStatement =
    TypedStatement::new("test_read_the_backend", "SELECT pg_backend_pid()", &[]);

/// The server process of `connection`, read by a statement that it prepares once.
async fn backend_of(
    connection: &mut PooledConnection,
    pool: &CorePool,
) -> Result<i32, StatementFailure> {
    let rows = connection
        .query(
            &READ_THE_BACKEND.bind().finish(),
            pool.caller_work_deadline(),
        )
        .await?;
    Ok(rows.first().expect("one row").get(0))
}

fn lost_its_name(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::NotSent {
            cause: NotSentCause::StatementNameLost(_),
            ..
        }
    )
}

/// The session keeps its state here, so the check passes: the pool goes on with new
/// connections. No connection that opened before the loss runs another statement.
#[tokio::test]
async fn a_lost_statement_closes_the_connections_of_the_pool_and_a_check_lets_it_go_on() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on_url(database.url(), StatementProtocol::PreparedPerConnection);
    let mut loses = checkout(&pool).await;
    let mut other = checkout(&pool).await;
    let first = backend_of(&mut loses, &pool).await.expect("the first read");
    let second = backend_of(&mut other, &pool).await.expect("the other read");
    loses
        .client()
        .batch_execute("DEALLOCATE ALL")
        .await
        .expect("the session forgets its statements");

    let lost = backend_of(&mut loses, &pool)
        .await
        .expect_err("the server does not have the statement");
    assert!(lost_its_name(&lost), "{lost:?}");
    assert_eq!(lost.transience(), Transience::Transient);
    let outdated = backend_of(&mut other, &pool)
        .await
        .expect_err("the connection opened before the loss");
    assert!(
        matches!(
            outdated,
            StatementFailure::NotSent {
                cause: NotSentCause::ConnectionDiscarded,
                ..
            }
        ),
        "{outdated:?}"
    );
    drop(loses);
    drop(other);

    let mut fresh = checkout(&pool).await;
    let third = backend_of(&mut fresh, &pool)
        .await
        .expect("a new connection");
    assert!(
        ![first, second].contains(&third),
        "{third} is an old session"
    );
    drop(fresh);
    pool.close();
    database.drop().await;
}

/// A connection that waits idle in the pool is not given out again after the loss.
#[tokio::test]
async fn an_idle_connection_of_before_the_loss_is_not_given_out() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on_url(database.url(), StatementProtocol::PreparedPerConnection);
    let mut loses = checkout(&pool).await;
    let mut idle = checkout(&pool).await;
    let of_idle = backend_of(&mut idle, &pool).await.expect("a read");
    drop(idle);
    let _of_loses = backend_of(&mut loses, &pool).await.expect("a read");
    loses
        .client()
        .batch_execute("DEALLOCATE ALL")
        .await
        .expect("the session forgets its statements");
    let lost = backend_of(&mut loses, &pool).await.expect_err("the loss");
    assert!(lost_its_name(&lost), "{lost:?}");
    drop(loses);

    let mut next = checkout(&pool).await;
    let of_next = backend_of(&mut next, &pool).await.expect("a read");
    assert_ne!(of_next, of_idle);
    drop(next);
    pool.close();
    database.drop().await;
}

/// A statement that goes with its text has no name to lose: the refusal of the user's own
/// `EXECUTE` is the refusal of that statement, and the pool goes on.
#[tokio::test]
async fn an_execute_of_a_name_that_does_not_exist_puts_no_pool_in_doubt() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on_url(database.url(), StatementProtocol::PreparedPerConnection);
    let mut connection = checkout(&pool).await;
    let backend = backend_of(&mut connection, &pool).await.expect("a read");
    let refused = connection
        .query_unnamed(
            "test_execute_no_such_name",
            CommitOfRun::ShowsNothing,
            "EXECUTE no_such_name",
            &[],
            &[],
            pool.caller_work_deadline(),
        )
        .await
        .expect_err("no such name");
    assert!(
        matches!(refused, StatementFailure::StatementRefused { .. }),
        "{refused:?}"
    );
    let again = backend_of(&mut connection, &pool).await.expect("a read");
    assert_eq!(again, backend);
    drop(connection);
    pool.close();
    database.drop().await;
}

/// The URL leads to no server any more: the check cannot finish, the failure may clear, and
/// the pool stays in doubt.
#[tokio::test]
async fn a_check_that_cannot_finish_leaves_the_pool_in_doubt() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on_url(database.url(), StatementProtocol::PreparedPerConnection);
    let nowhere = pool_on_url(
        "postgresql://postgres@127.0.0.1:1/perennial?connect_timeout=2",
        StatementProtocol::PreparedPerConnection,
    );
    NamesOfConnection::of_new_connection(&nowhere.names).doubt();
    for _attempt in 0..2 {
        let refused = nowhere
            .checkout(CheckoutClass::Batch)
            .await
            .err()
            .expect("no server answers");
        assert!(
            matches!(refused, CheckoutFailure::SessionCheckUnfinished { .. }),
            "{refused:?}"
        );
        assert_eq!(refused.transience(), Transience::Transient);
    }
    nowhere.close();
    pool.close();
    database.drop().await;
}

/// A pool beside another one shares its doubt: neither gives out a connection of before.
#[tokio::test]
async fn a_pool_beside_another_one_shares_its_doubt() {
    let database = TestDatabase::create_empty().await;
    let pool = pool_on_url(database.url(), StatementProtocol::PreparedPerConnection);
    let beside = pool.on_checkout_runtime_beside(pool.plan, Arc::clone(&pool.connect));
    let mut connection = checkout(&beside).await;
    let before = backend_of(&mut connection, &beside).await.expect("a read");
    drop(connection);
    NamesOfConnection::of_new_connection(&pool.names).doubt();
    let mut connection = checkout(&beside).await;
    let after = backend_of(&mut connection, &beside).await.expect("a read");
    assert_ne!(before, after);
    drop(connection);
    beside.close();
    pool.close();
    database.drop().await;
}
