//! The purge under a fault: the server backend of a delete batch is
//! terminated in the middle of the batch while sends, ends and reads go on.
//!
//! The batch is held in the middle by a row lock of a task run of one of its
//! trees, held by another session ([`super::test_fixture::BlockedPurge`]):
//! the batch has taken its row locks, its run locks and the id range lock,
//! and waits for the delete of that row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;

use super::test_fixture::{
    assert_other_paths_go_on, members_of, purge_until_idle, purged_counts, range_of, rows_of,
    BlockedPurge, Members, PinnedLeaf,
};
use super::PurgeOptions;
use perennial_core_model::catalog::WorkflowRunState;

async fn advisory_locks_held(client: &Client) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_locks l \
             WHERE l.locktype = 'advisory' \
               AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            &[],
        )
        .await
        .expect("count the advisory locks")
        .get(0)
}

/// Each ended tree of the leaf with its rows now.
async fn ended_trees_with_rows(leaf: &PinnedLeaf) -> Vec<(Members, i64)> {
    let mut trees = Vec::new();
    for root in &leaf.ended {
        let members = members_of(leaf.client(), *root).await;
        let rows = rows_of(leaf.client(), &members).await;
        trees.push((members, rows));
    }
    trees
}

/// Terminating the backend of the delete batch in the middle of the batch:
/// the batch rolls back whole (every row of every ended tree is still there),
/// no lock of it is left, the live tree is untouched and ends, a send and a
/// read go through while the batch hangs, and the next pass deletes the
/// trees.
#[tokio::test]
async fn v57_f07_a_backend_terminated_in_mid_batch_leaves_the_live_tree_untouched_and_the_ended_trees_whole(
) {
    let leaf = PinnedLeaf::new(3).await;
    let class = leaf.h.workflow_class_id;
    let before = ended_trees_with_rows(&leaf).await;
    let blocked = BlockedPurge::start(&leaf).await;

    assert_other_paths_go_on(&leaf, &blocked).await;
    blocked.terminate_the_batch().await;
    let end = blocked.release().await;
    assert!(end.is_err(), "the pass failed with the connection: {end:?}");

    for (members, rows) in &before {
        assert_eq!(
            rows_of(leaf.client(), members).await,
            *rows,
            "an ended tree is whole"
        );
    }
    assert_eq!(
        advisory_locks_held(leaf.client()).await,
        0,
        "the batch left no lock"
    );
    assert_eq!(
        leaf.h.read_run(leaf.pinning, None).await.run.state,
        WorkflowRunState::Completed
    );
    assert_eq!(
        range_of(leaf.client(), leaf.pinning, class).await,
        (5, true),
        "the seal stands"
    );

    let outcomes = purge_until_idle(&leaf.pool, &PurgeOptions::default()).await;
    assert_eq!(purged_counts(&outcomes).trees, 3, "{outcomes:?}");
    for (members, _rows) in &before {
        assert_eq!(rows_of(leaf.client(), members).await, 0);
    }
    leaf.h.teardown().await;
}
