//! Helpers of the tests of `history::purge::test_fixture`.

use std::time::{Duration, Instant};
use tokio_postgres::Client;
use uuid::Uuid;

/// The valid purge indexes on the leaves of class `class`.
/// The id of the range of `class` that holds `run`.
pub(crate) async fn range_id_of(client: &Client, run: Uuid, class: i16) -> i32 {
    client
        .query_one(
            "SELECT range_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $2 AND lower_id <= $1 AND upper_id > $1",
            &[&run, &class],
        )
        .await
        .expect("read the range id of a run")
        .get(0)
}

/// The longest time that a step that must not wait for a held lock may take.
pub(crate) const NO_WAIT_LIMIT: Duration = Duration::from_secs(10);

/// Runs `step` and fails the test when it takes longer than [`NO_WAIT_LIMIT`].
pub(crate) async fn finishes_without_waiting<T>(
    what: &str,
    step: impl std::future::Future<Output = T>,
) -> T {
    let started = Instant::now();
    let value = step.await;
    assert!(
        started.elapsed() < NO_WAIT_LIMIT,
        "{what} took {:?}: it waited for a held lock",
        started.elapsed()
    );
    value
}
