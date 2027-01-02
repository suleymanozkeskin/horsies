//! The lock of an install.

use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::TestDatabase;
use perennial_core_db::db::{CheckoutClass, InstallLockTry, InstallLockTryFailure, WorkDeadline};
use rand::RngExt;
use std::time::Duration;

/// The session of the first try holds the lock, with the bound of its pool; the try of another session does not wait.
#[tokio::test]
async fn the_first_session_holds_the_lock_and_another_one_is_told_so() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let key = rand::rng().random_range(1..i64::MAX);
    let bound = pool.caller_work_bound();
    let deadline = pool.caller_work_deadline();
    let checkout = || pool.checkout_before(CheckoutClass::Batch, deadline);
    let mut first = checkout().await.expect("the first connection");
    let mut second = checkout().await.expect("the second connection");

    let held = first.try_install_lock(key, bound, deadline).await;
    let refused = second.try_install_lock(key, bound, deadline).await;

    match held {
        Ok(InstallLockTry::Held(held)) => assert_eq!(held.caller_work_bound(), bound),
        other => panic!("the first try: {other:?}"),
    }
    assert!(
        matches!(refused, Ok(InstallLockTry::HeldByAnother)),
        "{refused:?}"
    );
    // A session lock outlives a check-in, so the connection does not go back to the pool.
    first.discard();
    drop((first, second));
    pool.close();
    database.drop().await;
}

/// A statement that did not run gives no proof.
#[tokio::test]
async fn a_try_whose_deadline_is_over_gives_the_failure_of_its_statement() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .expect("a connection");

    let failed = connection
        .try_install_lock(
            1,
            pool.caller_work_bound(),
            WorkDeadline::caller_work(Duration::ZERO),
        )
        .await;

    assert!(
        matches!(failed, Err(InstallLockTryFailure::Statement(_))),
        "{failed:?}"
    );
    drop(connection);
    pool.close();
    database.drop().await;
}
