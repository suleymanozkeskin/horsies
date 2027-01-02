//! The tests of `workflow_engine::signals::held_calls_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::signals_held_calls::{
    fixture_with_classes_below, main_database, signal_not_yet_located, TEST_CHECKOUT,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::outbox::signal_in_caller_tx;

// ---------------------------------------------------------------------------
// A held signal to a run that the call does not find
// ---------------------------------------------------------------------------

/// The advisory lock namespace of the shared admission of an id range.
const LOCK_NS_ID_RANGE: i32 = 1_213_354_825;

/// The ranges that open transactions in `h`'s database hold by the shared
/// admission lock. Scoped to `current_database()` because `pg_locks` is
/// cluster-wide and parallel tests run in sibling databases on the same server.
async fn admitted_ranges(h: &GraphTestHarness) -> Vec<i32> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query(
            "SELECT objid::integer FROM pg_locks \
             WHERE locktype = 'advisory' \
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
               AND classid = $1::oid \
               AND mode = 'ShareLock' \
               AND granted \
             ORDER BY objid",
            &[&LOCK_NS_ID_RANGE.cast_unsigned()],
        )
        .await
        .expect("the admission locks")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_held_signal_to_a_run_that_the_call_does_not_find_admits_the_range_of_every_workflow_class_with_a_period(
) {
    let h = fixture_with_classes_below().await;
    let classes: Vec<i16> = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query(
            "SELECT retention_class_id FROM perennial.perennial_retention_classes \
             WHERE family = 2 ORDER BY retention_class_id",
            &[],
        )
        .await
        .expect("the workflow classes")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        classes.len(),
        3,
        "a period class, a forever class and the harness class"
    );
    assert_eq!(classes.last().copied(), Some(h.workflow_class_id));
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let signal = signal_not_yet_located(&h, run, classes[0]);

    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = signal_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main_database(),
        None,
        &signal,
        deadline,
    )
    .await
    .expect("held");
    let admitted = admitted_ranges(&h).await;
    assert_eq!(
        admitted.len(),
        2,
        "the two period classes are admitted, the forever class has no range: {admitted:?}"
    );
    let entries: Vec<i16> = held
        .call
        .located_entries()
        .expect("a call on the Perennial database has a class for each entry")
        .into_iter()
        .map(|(_, class)| class)
        .collect();
    assert_eq!(
        entries, classes,
        "every workflow class has an entry of the call"
    );
    roll_back(tx, deadline).await.expect("rollback");
    assert!(
        admitted_ranges(&h).await.is_empty(),
        "the rollback releases the admission"
    );
}

#[tokio::test]
async fn admitted_ranges_ignores_advisory_locks_in_sibling_databases() {
    let h = fixture_with_classes_below().await;
    let mut sibling_client = perennial_core_store::test_support::connect(
        &perennial_core_store::test_support::server_url(),
    )
    .await;
    let tx = sibling_client.transaction().await.expect("sibling tx");
    tx.execute(
        "SELECT pg_advisory_xact_lock_shared($1, $2)",
        &[&LOCK_NS_ID_RANGE, &999_i32],
    )
    .await
    .expect("sibling advisory lock");

    assert!(
        admitted_ranges(&h).await.is_empty(),
        "admitted_ranges must ignore advisory locks held in other databases"
    );
    tx.rollback().await.expect("rollback sibling tx");
}
