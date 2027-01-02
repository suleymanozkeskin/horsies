//! The tests of `broker::registries` that use the layer worker.

use crate::worker::own_stop::{write_own_stop, OwnStopWrite};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
    WorkflowForm, WorkflowVersionDeclaration,
};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationError, RegistrationRequest,
};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::registries::{
    empty_request, queued_task, simple_version, simple_workflow, uncapped_queue,
};

/// The count of the workflow versions that the worker `worker_id` serves.
async fn served_versions(client: &tokio_postgres::Client, worker_id: i32) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("count the served versions")
        .get(0)
}

/// An own stop that matches no row writes nothing: the versions of a worker that
/// was declared dead stay for the reaper, which deletes them with its claims.
#[tokio::test]
async fn an_own_stop_that_matches_no_row_keeps_the_served_versions() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut request = empty_request("declared-dead");
    request.queues.push(uncapped_queue("default", 50));
    request
        .workflows
        .push(simple_workflow("wf.served", WorkflowForm::DurableFunction));
    let version = simple_version("wf.served", 1, "default", ExecutionMode::Isolated);
    request.workflow_versions.push(version);
    let worker_id = register_worker(&mut client, &request)
        .await
        .expect("register the worker")
        .worker_id;
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = alive_at WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("declare the worker dead");

    let pool = perennial_core_store::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = perennial_core_store::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, registration_of(&pool, worker_id).await).await;

    assert!(matches!(stopped, OwnStopWrite::NotMatched), "{stopped:?}");
    assert_eq!(served_versions(&client, worker_id).await, 1);
}

#[tokio::test]
async fn limit_wait_cycle_respects_source_versions_and_lowest_target_version() {
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;

    // Part A: retired source version still served by a live worker blocks cycle until that worker stops.
    let mut req1 = empty_request("source-w1");
    req1.queues.push(uncapped_queue("default", 50));
    req1.run_limits.push(RunLimitDeclaration {
        name: "lim.src_a".to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    req1.run_limits.push(RunLimitDeclaration {
        name: "lim.src_b".to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    let mut task_a = queued_task("task.src_a", "default", ExecutionMode::Isolated);
    task_a.set_run_limit(Some(RunLimitBinding {
        limit_name: "lim.src_a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    req1.tasks.push(task_a);
    req1.workflows
        .push(simple_workflow("wf.src_a", WorkflowForm::DurableFunction));
    req1.workflows
        .push(simple_workflow("wf.src_b", WorkflowForm::DurableFunction));

    let mut wfa_v1 = simple_version("wf.src_a", 1, "default", ExecutionMode::Isolated);
    wfa_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_a".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfa_v1
        .step_definitions
        .push(WaitTarget::Workflow("wf.src_b".to_owned()));
    let mut wfb_v1 = simple_version("wf.src_b", 1, "default", ExecutionMode::Isolated);
    wfb_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    req1.workflow_versions.push(wfa_v1);
    req1.workflow_versions.push(wfb_v1);
    let ids1 = register_worker(&mut client, &req1).await.unwrap();

    // Deploy wf.src_a v2 with no limit and no edges, while worker 1 still serves v1.
    let mut req2 = empty_request("source-w2");
    req2.workflow_versions.push(simple_version(
        "wf.src_a",
        2,
        "default",
        ExecutionMode::Isolated,
    ));
    let _ids2 = register_worker(&mut client, &req2).await.unwrap();

    // Attempting wf.src_b v2 (lim.src_b -> task.src_a [lim.src_a]) is REFUSED while worker 1 serves wf.src_a v1.
    let mut req3 = empty_request("source-w3");
    let mut wfb_v2 = simple_version("wf.src_b", 2, "default", ExecutionMode::Isolated);
    wfb_v2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.src_b".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfb_v2
        .step_definitions
        .push(WaitTarget::Task("task.src_a".to_owned()));
    req3.workflow_versions.push(wfb_v2);
    assert!(matches!(
        register_worker(&mut client, &req3).await,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    ));

    // Worker 1 stops cleanly: wf.src_a v1 is no longer a source.
    let pool = perennial_core_store::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = perennial_core_store::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, registration_of(&pool, ids1.worker_id).await).await;
    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );
    assert_eq!(served_versions(&client, ids1.worker_id).await, 0);
    let _ids3 = register_worker(&mut client, &req3)
        .await
        .expect("cycle clears once retired v1 is no longer served");

    // Part B: lowest_target_version = 2 on kind-1 edge ignores retired wf.x v1 (which had lim.x),
    // while kind-2 observed edge still sees v1 and refuses.
    let mut req_x1 = empty_request("ltv-w1");
    req_x1.run_limits.push(RunLimitDeclaration {
        name: "lim.x".to_owned(),
        initial_max_open: 2,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    req_x1
        .workflows
        .push(simple_workflow("wf.x", WorkflowForm::DurableFunction));
    req_x1
        .workflows
        .push(simple_workflow("wf.y", WorkflowForm::DurableFunction));
    let mut wfx_v1 = simple_version("wf.x", 1, "default", ExecutionMode::Isolated);
    wfx_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    req_x1.workflow_versions.push(wfx_v1);
    let ids_x1 = register_worker(&mut client, &req_x1).await.unwrap();

    // Register wf.x v2 with NO limit, and reap ltv-w1.
    let mut req_x2 = empty_request("ltv-w2");
    req_x2.workflow_versions.push(simple_version(
        "wf.x",
        2,
        "default",
        ExecutionMode::Isolated,
    ));
    let _ = register_worker(&mut client, &req_x2).await.unwrap();
    client
        .execute(
            "DELETE FROM perennial.perennial_worker_workflow_versions WHERE worker_id = $1",
            &[&ids_x1.worker_id],
        )
        .await
        .unwrap();

    // wf.y v1 (lim.x) -> wf.x via step_definitions records lowest_target_version = 2 and is ACCEPTED.
    let mut req_y1 = empty_request("ltv-y1");
    let mut wfy_v1 = simple_version("wf.y", 1, "default", ExecutionMode::Isolated);
    wfy_v1.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfy_v1
        .step_definitions
        .push(WaitTarget::Workflow("wf.x".to_owned()));
    req_y1.workflow_versions.push(wfy_v1);
    let ids_y1 = register_worker(&mut client, &req_y1)
        .await
        .expect("kind-1 edge with lowest_target_version = 2 ignores retired wf.x v1");
    let wfy_v1_id = *ids_y1
        .workflow_versions
        .get(&("wf.y".to_owned(), 1))
        .unwrap();
    let stored_ltv: Option<i16> = client
        .query_one(
            "SELECT lowest_target_version FROM perennial.perennial_workflow_version_waits \
             WHERE workflow_version_id = $1 AND edge_kind = 1 AND target_kind = 2",
            &[&wfy_v1_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored_ltv, Some(2));

    // wf.y v2 (lim.x) -> wf.x via observed_definitions (kind 2, lowest_target_version NULL) reaches v1 -> REFUSED.
    let mut req_y2 = empty_request("ltv-y2");
    let mut wfy_v2 = simple_version("wf.y", 2, "default", ExecutionMode::Isolated);
    wfy_v2.run_limit = Some(RunLimitBinding {
        limit_name: "lim.x".to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    wfy_v2
        .observed_definitions_mut()
        .push(WaitTarget::Workflow("wf.x".to_owned()));
    req_y2.workflow_versions.push(wfy_v2);
    assert!(matches!(
        register_worker(&mut client, &req_y2).await,
        Err(RegistrationError::RunLimitWaitCycle { .. })
    ));
}

fn cycle_limit(name: &str) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 4,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

fn limited_version(workflow: &str, version: i16, limit: &str) -> WorkflowVersionDeclaration {
    let mut declared = simple_version(workflow, version, "default", ExecutionMode::Isolated);
    declared.run_limit = Some(RunLimitBinding {
        limit_name: limit.to_owned(),
        scope: RunLimitScope::WholeLimit,
    });
    declared
}

/// A request of worker `name` that serves `versions`.
fn serving(name: &str, versions: Vec<WorkflowVersionDeclaration>) -> RegistrationRequest {
    let mut request = empty_request(name);
    request.workflow_versions = versions;
    request
}

/// A later build has no `wf.removed`, and its `wf.kept` v2 runs a task with the
/// run limit that `wf.removed` v1 has. The worker of the first build stopped, so
/// no run of `wf.removed` takes a wake-up, and none can wait for a place.
#[tokio::test]
async fn a_removed_workflow_that_no_worker_serves_refuses_no_later_build() {
    /// The limit of `wf.removed` and of the task.
    const SHARED_LIMIT: &str = "lim.shared";
    /// The limit of `wf.kept` v2.
    const KEPT_LIMIT: &str = "lim.kept";
    let db = perennial_core_store::test_support::installed_database().await;
    let mut client = db.connect().await;
    let mut removed = limited_version("wf.removed", 1, SHARED_LIMIT);
    removed
        .step_definitions
        .push(WaitTarget::Workflow("wf.kept".to_owned()));
    let kept_v1 = simple_version("wf.kept", 1, "default", ExecutionMode::Isolated);
    let mut first = serving("first-build", vec![removed, kept_v1]);
    first.queues.push(uncapped_queue("default", 50));
    for limit in [SHARED_LIMIT, KEPT_LIMIT] {
        first.run_limits.push(cycle_limit(limit));
    }
    for name in ["wf.removed", "wf.kept"] {
        first
            .workflows
            .push(simple_workflow(name, WorkflowForm::DurableFunction));
    }
    let mut task = queued_task("task.kept", "default", ExecutionMode::Isolated);
    task.set_run_limit(Some(RunLimitBinding {
        limit_name: SHARED_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    }));
    first.tasks.push(task);
    let worker_id = register_worker(&mut client, &first)
        .await
        .expect("the first build registers")
        .worker_id;
    let pool = perennial_core_store::broker::pools::session_core_pool_for_test_url(db.url(), 1);
    let log = perennial_core_store::broker::core_rows::StatementLog::Off;
    let stopped = write_own_stop(&pool, log, registration_of(&pool, worker_id).await).await;
    assert!(
        matches!(stopped, OwnStopWrite::Written { .. }),
        "{stopped:?}"
    );

    let mut kept_v2 = limited_version("wf.kept", 2, KEPT_LIMIT);
    kept_v2
        .step_definitions
        .push(WaitTarget::Task("task.kept".to_owned()));
    let later = register_worker(&mut client, &serving("later-build", vec![kept_v2])).await;

    assert!(later.is_ok(), "{later:?}");
}
