//! Live PostgreSQL tests for parent -> child -> grandchild command & failure
//! propagation: pause/resume tree cascades, cancel tree drain waiting for
//! grandchild tasks, and parent failure ending-drain cancelling open children.

use serde_json::json;

use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
use crate::catalog::{EndingTaskPolicy, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};
use crate::workflow_engine::steps::{
    cancel_workflow_run, pause_workflow_run, resume_workflow_run, GraphCommandOutcome,
};

#[tokio::test]
async fn parent_pause_and_resume_cascade_through_child_and_grandchild() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("leaf_done")));

    h.register_builder("wf.grandchild", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "gc_t",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                0,
                "gc",
                GraphChildNodeSpec::new("wf.grandchild"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                0,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    // Pump 3 wake-ups (root -> child -> grandchild) without claiming grandchild's task!
    for _ in 0..3 {
        let _ = h.pump_one_wake_up(None).await.expect("tree build wake-up");
    }

    let ch_id = match h
        .read_step(root_id, &StepSelector::ByNodeId("ch".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s.child_workflow_run_id.unwrap(),
        other => panic!("expected ch step, got {other:?}"),
    };
    let gc_id = match h
        .read_step(ch_id, &StepSelector::ByNodeId("gc".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s.child_workflow_run_id.unwrap(),
        other => panic!("expected gc step, got {other:?}"),
    };

    // Pause root -> pump wake-ups to cascade pause to child and grandchild!
    assert_eq!(
        pause_workflow_run(
            &h.pool,
            StatementLog::Off,
            root_id,
            h.workflow_class_id,
            None
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    while h.pump_one_wake_up(None).await.is_some() {}

    assert_eq!(
        h.read_run(root_id, None).await.run.state,
        WorkflowRunState::Paused
    );
    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Paused
    );
    assert_eq!(
        h.read_run(gc_id, None).await.run.state,
        WorkflowRunState::Paused
    );

    // Grandchild's task must be parked and unclaimable!
    assert!(
        h.claim_and_begin_one_task().await.is_none(),
        "grandchild task must be parked while tree is paused"
    );

    // Resume root -> full tree unparks and completes!
    assert_eq!(
        resume_workflow_run(
            &h.pool,
            StatementLog::Off,
            root_id,
            h.workflow_class_id,
            None
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    let _ = h.drive_until_quiescent(None, 80).await;

    let root_end = h.read_run(root_id, None).await;
    assert_eq!(root_end.run.state, WorkflowRunState::Completed);
    assert_eq!(
        root_end.result_or_error,
        Some(DecodedValue::Decoded(br#""leaf_done""#.to_vec()))
    );

    h.teardown().await;
}

#[tokio::test]
async fn parent_cancel_drains_running_child_task_before_child_and_parent_reach_cancelled() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "child_work",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                0,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let rep = h.drive_until_quiescent(None, 40).await;
    assert_eq!(rep.running_attempts.len(), 1);

    let ch_id = match h
        .read_step(root_id, &StepSelector::ByNodeId("ch".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s.child_workflow_run_id.unwrap(),
        other => panic!("expected ch step, got {other:?}"),
    };

    // Cancel root with IncludeRunning -> both root and child enter ENDING while child's task is running!
    assert_eq!(
        cancel_workflow_run(
            &h.pool,
            StatementLog::Off,
            root_id,
            h.workflow_class_id,
            EndingTaskPolicy::IncludeRunning,
            None,
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    while h.pump_one_wake_up(None).await.is_some() {}

    assert_eq!(
        h.read_run(root_id, None).await.run.state,
        WorkflowRunState::Ending
    );
    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Ending
    );

    // Finish child's running task -> child finishes drain -> Cancelled -> wakes parent -> parent Cancelled!
    h.finish_running_attempt(
        &rep.running_attempts[0],
        TaskHandlerOutcome::ok_json(&json!("stopped")),
        None,
    )
    .await;
    let _ = h.drive_until_quiescent(None, 50).await;

    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    assert_eq!(
        h.read_run(root_id, None).await.run.state,
        WorkflowRunState::Cancelled
    );

    h.teardown().await;
}

#[tokio::test]
async fn parent_failure_ending_drain_cancels_open_child_and_waits_before_parent_fails() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("BOOM", "sibling failed")
    });
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "slow_t",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "bad", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::child(1, "open_ch", GraphChildNodeSpec::new("wf.child"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let rep = h.drive_until_quiescent(None, 60).await;
    assert_eq!(rep.running_attempts.len(), 1);

    let ch_id = match h
        .read_step(root_id, &StepSelector::ByNodeId("open_ch".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s.child_workflow_run_id.unwrap(),
        other => panic!("expected open_ch, got {other:?}"),
    };

    // Parent failed branch triggered ENDING drain which cascaded cancel to child!
    assert_eq!(
        h.read_run(root_id, None).await.run.state,
        WorkflowRunState::Ending
    );
    assert_eq!(
        h.read_run(root_id, None).await.run.intended_end,
        Some(WorkflowRunState::Failed)
    );
    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Ending
    );

    // Finish child's task -> child cancels -> wakes parent -> parent reaches Failed with NO output!
    h.finish_running_attempt(
        &rep.running_attempts[0],
        TaskHandlerOutcome::ok_json(&json!("done")),
        None,
    )
    .await;
    let _ = h.drive_until_quiescent(None, 60).await;

    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    let root_end = h.read_run(root_id, None).await;
    assert_eq!(root_end.run.state, WorkflowRunState::Failed);
    assert!(root_end.result_or_error.is_none());

    h.teardown().await;
}
