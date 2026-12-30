//! The tally of the evictions of a handle.

use crate::test_support::TestDatabase;
use perennial_core_db::db::payload::PAYLOAD_LIMIT;
use perennial_core_db::db::{CheckoutClass, CheckoutFailure, CorePool, PooledConnection};
use perennial_core_db::db_test_support::large_rows::{read_row, send_text};
use std::future::Future;
use std::num::NonZeroU32;

fn limit_bytes() -> u64 {
    PAYLOAD_LIMIT.size_bytes()
}

async fn checkout(pool: &CorePool) -> PooledConnection {
    pool.checkout(CheckoutClass::Batch)
        .await
        .expect("a checkout of a test pool")
}

/// Each connection that leaves for its payload counts once in the tally of
/// its core handle: two oversized statements on one checkout count once, a
/// connection within the limit counts nothing, and the pool of the database
/// steps of the handle counts in the same tally. A closed handle opens no
/// connection again and keeps its tally.
#[tokio::test]
async fn each_eviction_counts_once_in_the_tally_of_its_handle() {
    let database = TestDatabase::create_empty().await;
    let handle = crate::broker::pools::handle_for_test_url(database.url());
    let above = limit_bytes() + 1;

    let open = handle.pools().expect("the pools of a test handle");
    let pool = open.main();
    let mut twice = checkout(pool).await;
    send_text(&mut twice, pool, above).await;
    send_text(&mut twice, pool, above).await;
    drop(twice);
    assert_eq!(handle.oversized_evictions(), 1);

    let mut read = checkout(pool).await;
    read_row(&mut read, pool, above).await;
    drop(read);
    assert_eq!(handle.oversized_evictions(), 2);

    let mut small = checkout(pool).await;
    send_text(&mut small, pool, 1_024).await;
    drop(small);
    assert_eq!(handle.oversized_evictions(), 2);
    drop(open);

    let steps = handle
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the pool of the database steps");
    let mut step = checkout(&steps).await;
    send_text(&mut step, &steps, above).await;
    drop(step);
    assert_eq!(handle.oversized_evictions(), 3);
    steps.close();

    let _closed = handle.close().await;
    let closed = handle.pools().expect("the closed pools");
    assert!(matches!(
        closed.main().checkout(CheckoutClass::Batch).await,
        Err(CheckoutFailure::PoolClosed { .. })
    ));
    assert_eq!(handle.oversized_evictions(), 3);
    database.drop().await;
}
