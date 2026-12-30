//! A statement whose caller goes away.

use perennial_core_db::db::{CheckoutClass, CANCEL_GRACE, CANCEL_REQUEST_BOUND};
use std::future::Future;
use std::time::Duration;
use tokio::time::Instant;

/// A run with no deadline (a schema change) that its caller drops before
/// its reply, as a stop request does, sends a cancel request: the server
/// ends the statement within the cancel bound, so its backend does not
/// run on to the end of the statement with its locks. Without the
/// request, the `pg_sleep(60)` of this test runs for 60 s.
#[tokio::test]
async fn a_run_with_no_deadline_dropped_before_its_reply_is_cancelled() {
    const APPLICATION: &str = "perennial_cancel_on_drop_probe";
    let database = crate::test_support::TestDatabase::create_empty().await;
    let separator = if database.url().contains('?') {
        '&'
    } else {
        '?'
    };
    let url = format!(
        "{}{separator}application_name={APPLICATION}",
        database.url()
    );
    let pool = crate::broker::pools::core_pool_for_test_url(&url);
    let mut connection = pool
        .checkout(CheckoutClass::Batch)
        .await
        .expect("check out a connection of the probe");

    let cut = tokio::time::timeout(
        Duration::from_millis(500),
        connection.run_unbounded("cancel_on_drop_probe", "SELECT pg_sleep(60)"),
    )
    .await;
    assert!(cut.is_err(), "the sleep runs past the cut: {cut:?}");
    drop(connection);

    let bound = Instant::now() + CANCEL_REQUEST_BOUND + CANCEL_GRACE;
    loop {
        let active: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE application_name = $1 AND state = 'active'",
                &[&APPLICATION],
            )
            .await
            .expect("read the sessions of the probe")
            .get(0);
        if active == 0 {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the cut statement still runs after the cancel bound"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pool.close();
    database.drop().await;
}
