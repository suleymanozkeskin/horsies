//! The failure tolerance `ONLY` through the Rust start path: the start binds
//! the kind and its list, the tasks end, and the advance applies the
//! tolerance per dependency. A join `ALL` node over the roots 0 and 1 runs
//! after a failure of 0 and is skipped after a failure of 1. No Python test:
//! the tolerance `ONLY` has no Python form yet.

use uuid::Uuid;

use super::support::{
    args_from_inner, code, err, error_of, finish_node, node, node_status, node_task_input, ok,
    shared_pool, spec, start, task_node,
};
use crate::core::workflow::node::{FailedDependencyTolerance, ToleratedDependencies};
use crate::core::WorkflowSpec;
use crate::test_support::child_specs::TestChildSpecs;
use crate::test_support::sql::TestPool;

/// Roots 0 and 1, and node 2 after both with `ONLY({0})`; node 2 takes the
/// result of 0 as `from_tolerated`.
fn only_first_spec(name: &str) -> WorkflowSpec {
    let mut joined = task_node(2, "only_joined");
    joined.dependencies = vec![0, 1];
    joined.args_from.insert("from_tolerated".to_owned(), 0);
    joined.allow_failed_dependencies = FailedDependencyTolerance::Only(
        ToleratedDependencies::try_from(vec![0]).expect("one index"),
    );
    spec(
        name,
        vec![
            task_node(0, "only_tolerated"),
            task_node(1, "only_strict"),
            joined,
        ],
    )
}

async fn end_node(
    pool: &TestPool,
    workflow_id: Uuid,
    index: i32,
    result: &crate::core::TaskResult<serde_json::Value>,
) {
    let _task = finish_node(pool, workflow_id, index, result, &TestChildSpecs::empty()).await;
}

/// A failure of the tolerated dependency: the node is enqueued with the
/// error of that dependency once the strict dependency completes.
#[tokio::test]
async fn a_failed_tolerated_dependency_enqueues_the_node_with_its_error() {
    let pool = shared_pool().await;
    let workflow_id = start(
        &pool,
        &only_first_spec("only_tolerated_failure"),
        &TestChildSpecs::empty(),
    )
    .await;

    end_node(
        &pool,
        workflow_id,
        0,
        &err("TOLERATED_FAILURE", "tolerated"),
    )
    .await;
    assert_eq!(node_status(&pool, workflow_id, 2).await, "PENDING");
    end_node(&pool, workflow_id, 1, &ok(serde_json::json!(1))).await;

    assert_eq!(node_status(&pool, workflow_id, 2).await, "ENQUEUED");
    let input = node_task_input(&pool, workflow_id, 2).await;
    let injected = args_from_inner(&input, "from_tolerated");
    let error = error_of(&injected);
    assert_eq!(code(error).as_deref(), Some("TOLERATED_FAILURE"));
}

/// A failure of the strict dependency: the node is skipped with no task.
#[tokio::test]
async fn a_failed_strict_dependency_skips_the_node() {
    let pool = shared_pool().await;
    let workflow_id = start(
        &pool,
        &only_first_spec("only_strict_failure"),
        &TestChildSpecs::empty(),
    )
    .await;

    end_node(&pool, workflow_id, 0, &ok(serde_json::json!(0))).await;
    end_node(&pool, workflow_id, 1, &err("STRICT_FAILURE", "strict")).await;

    let skipped = node(&pool, workflow_id, 2).await;
    assert_eq!(skipped.status, "SKIPPED");
    assert_eq!(skipped.task_id, None);
}
