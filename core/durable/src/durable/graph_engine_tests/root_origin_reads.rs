//! The input read of claimed task runs in child workflows: the origins of all root runs of one leaf come from one statement.

use crate::durable_test_support::codec_root::{drive_tree, tree_harness, DrivenTree, TreeKeyCodec};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::task::AttemptOrigin;
use perennial_core_store::broker::claims::{read_task_run_inputs, TaskRunInputKey};
use perennial_core_store::broker::core_rows::StatementLog;

/// The key of the run hook task of the child workflow of `tree`: its owner is not
/// the root of its tree, so the read must find the root.
async fn key_of_the_hook(h: &GraphTestHarness, tree: &DrivenTree) -> TaskRunInputKey {
    let row = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT retention_class_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&tree.hook_task],
        )
        .await
        .expect("the task run of the hook");
    TaskRunInputKey {
        task_run_id: tree.hook_task,
        retention_class_id: row.get(0),
        attempt: 1,
        workflow_run_id: Some(tree.child),
    }
}

/// How many statements the input read of `keys` sends. Each row has the origin of
/// the root of its tree.
async fn statements_of_a_read(h: &GraphTestHarness, keys: &[TaskRunInputKey]) -> u64 {
    let before = h.pool.statements_sent();
    let read = read_task_run_inputs(&h.pool, StatementLog::Off, keys)
        .await
        .expect("the input read");
    let sent = h.pool.statements_sent() - before;
    assert_eq!(read.found.len(), keys.len());
    for row in read.found.values() {
        assert_eq!(row.lineage.root_origin(), &AttemptOrigin::SentByCaller);
    }
    sent
}

#[tokio::test]
async fn the_roots_of_three_trees_cost_the_statements_of_one() {
    let h = tree_harness().await;
    let codec = TreeKeyCodec::default();
    let mut keys = Vec::new();
    let mut roots = std::collections::HashSet::new();
    for _ in 0..3 {
        let tree = drive_tree(&h, &codec).await;
        keys.push(key_of_the_hook(&h, &tree).await);
        assert!(roots.insert(tree.root), "each tree has a root of its own");
    }

    let _warm = statements_of_a_read(&h, &keys).await;
    let one = statements_of_a_read(&h, &keys[..1]).await;
    let three = statements_of_a_read(&h, &keys).await;
    assert_eq!(three, one);
    h.teardown().await;
}
