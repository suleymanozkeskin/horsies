//! Live PostgreSQL tests for parent -> child -> grandchild command & failure propagation: pause/resume tree cascades, cancel tree drain waiting for grandchild tasks, and parent failure ending-drain cancelling open children.

use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use serde_json::json;

#[tokio::test]
async fn parent_pause_and_resume_cascade_through_child_and_grandchild() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("leaf_done")));

    h.register_builder("wf.grandchild", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "gc_t",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "gc",
                GraphChildNodeSpec::new("wf.grandchild"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    h.command_applies(root_id, WorkflowRunCommandAction::Pause)
        .await;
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
    h.command_applies(root_id, WorkflowRunCommandAction::Resume)
        .await;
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
                1,
                "child_work",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    h.command_applies(
        root_id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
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
                1,
                "slow_t",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "bad", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::child(2, "open_ch", GraphChildNodeSpec::new("wf.child"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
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

/// Runs the next due wake-up of a run of `workflow`.
async fn run_next_wake_up_of(h: &GraphTestHarness, workflow: &str) -> GraphWakeUpOutcome {
    let begun = h.begin_next_wake_up_of(workflow).await;
    Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await
    .expect("the graph wake-up")
}

/// The build stage and the ending task policy of run `run_id` as stored.
async fn stage_and_policy(h: &GraphTestHarness, run_id: uuid::Uuid) -> (Option<i16>, Option<i16>) {
    let row =
        h.db.client()
            .query_one(
                "SELECT build_stage, ending_task_policy FROM perennial.perennial_workflow_runs \
             WHERE id = $1",
                &[&run_id],
            )
            .await
            .expect("the run row");
    (row.get("build_stage"), row.get("ending_task_policy"))
}

/// A parent's cancel that reaches a child before the child's graph is built
/// ends the child with the task policy of the parent's cancel. The engine once
/// wrote `IncludeRunning` (2) for every such child, whatever the cancel gave.
#[tokio::test]
async fn an_unbuilt_child_that_a_parent_cancel_ends_takes_the_policy_of_the_cancel() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("done")));
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "child_work",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    // The root's first wake-up builds the root and starts the child, whose own
    // first wake-up has not run: its graph is not built.
    let _built = run_next_wake_up_of(&h, "wf.main").await;
    let ch_id = match h
        .read_step(root_id, &StepSelector::ByNodeId("ch".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s.child_workflow_run_id.expect("the child run"),
        other => panic!("expected ch step, got {other:?}"),
    };
    assert_eq!(stage_and_policy(&h, ch_id).await, (Some(2), None));

    h.command_applies(
        root_id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await;
    // The root's ending sends the cascade cancel, with its policy, to the child.
    let _ending = run_next_wake_up_of(&h, "wf.main").await;
    // The child's first wake-up finds the cancel before its build.
    let child_end = run_next_wake_up_of(&h, "wf.child").await;
    assert!(
        matches!(child_end, GraphWakeUpOutcome::Cancelled { .. }),
        "got {child_end:?}"
    );

    assert_eq!(
        h.read_run(ch_id, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    let (_, policy) = stage_and_policy(&h, ch_id).await;
    assert_eq!(
        policy,
        Some(EndingTaskPolicy::WaitingOrClaimedOnly.to_db_code())
    );

    h.teardown().await;
}

/// A started child step whose row names no child run (a defect: the start
/// of a child step writes its child run with its state) is a row shape error
/// of the step read when the parent's ending meets it, never a step that the
/// ending skips: the ending once skipped it, so no cancel reached the child
/// and the parent's open step never closed (its ending waited forever).
#[tokio::test]
async fn an_ending_parent_whose_started_child_step_names_no_child_fails_loud() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "child_work",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "ch",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let erased =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workflow_run_steps SET child_workflow_run_id = NULL \
             WHERE workflow_run_id = $1 AND kind = 4 AND state = 3",
                &[&root_id],
            )
            .await
            .expect("erase the child of the started child step");
    assert_eq!(erased, 1, "the child step of the root is started");
    h.command_applies(
        root_id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;

    let begun = h.begin_next_wake_up_of("wf.main").await;
    let turn = Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await;

    assert!(
        matches!(
            &turn,
            Err(perennial_core_store::broker::error::BrokerError::RowDecode(
                perennial_core_db::db::row_decode::RowDecodeError::Shape {
                    statement: "graph_steps_load_all_steps",
                    ..
                }
            ))
        ),
        "{turn:?}"
    );
    h.teardown().await;
}
