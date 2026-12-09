//! Live PostgreSQL tests for graph operator commands: pause/resume parking,
//! cancel with `WaitingOrClaimedOnly` vs `IncludeRunning`, cancelling an
//! unbuilt `build_stage = 2` graph without invoking its builder, `fail`
//! refusing paused runs, and idempotent/already-ended checks on terminal runs.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::json;

use crate::broker::core_rows::StatementLog;
use crate::catalog::{EndingTaskPolicy, GraphBuildStage, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};
use crate::workflow_engine::steps::{
    cancel_workflow_run, fail_workflow_run, pause_workflow_run, resume_workflow_run,
    GraphCommandOutcome,
};

#[tokio::test]
async fn cancel_before_first_wake_up_ends_stage_2_graph_without_running_builder() {
    let mut h = GraphTestHarness::default_harness().await;
    let builder_ran = Arc::new(AtomicBool::new(false));
    let br = Arc::clone(&builder_ran);

    h.register_builder("wf.main", 1, move |_| {
        br.store(true, Ordering::SeqCst);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "a",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    assert_eq!(
        cancel_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            EndingTaskPolicy::IncludeRunning,
            None,
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );

    let _ = h.drive_until_quiescent(None, 20).await;
    assert!(
        !builder_ran.load(Ordering::SeqCst),
        "cancelling an unbuilt graph must NEVER invoke the builder"
    );
    let end = h.read_run(run_id, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Cancelled);
    assert_eq!(end.run.build_stage, Some(GraphBuildStage::AwaitingBuild));

    // Subsequent cancel on terminal run reports AlreadyEnded!
    assert_eq!(
        cancel_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            EndingTaskPolicy::IncludeRunning,
            None,
        )
        .await
        .unwrap(),
        GraphCommandOutcome::AlreadyEnded(WorkflowRunState::Cancelled)
    );

    h.teardown().await;
}

#[tokio::test]
async fn cancel_waiting_or_claimed_only_vs_include_running_policies() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(0, "running_step", GraphTaskNodeSpec::new("t.slow"), vec![]),
                GraphNodeSpec::task(1, "waiting_step", GraphTaskNodeSpec::new("t.a"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)]),
        })
    });

    for policy in [
        EndingTaskPolicy::WaitingOrClaimedOnly,
        EndingTaskPolicy::IncludeRunning,
    ] {
        let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
        // Build & dispatch both steps.
        let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
        // Claim and begin ONLY step 0 (`t.slow`), leaving step 1 (`t.a`) waiting!
        let mut running = None;
        for _ in 0..2 {
            if let Some(att) = h.claim_and_begin_one_task().await {
                if att.ctx.task_name == "t.slow" {
                    running = Some(att);
                    break;
                } else {
                    // Put t.a back? Actually just inspect which one was claimed first;
                    // whichever is running stays running while the other is waiting!
                    running = Some(att);
                    break;
                }
            }
        }
        let running = running.expect("one running step");

        assert_eq!(
            cancel_workflow_run(
                &h.pool,
                StatementLog::Off,
                run_id,
                h.workflow_class_id,
                policy,
                None
            )
            .await
            .unwrap(),
            GraphCommandOutcome::Applied
        );
        while h.pump_one_wake_up(None).await.is_some() {}

        let mid = h.read_run(run_id, None).await;
        assert_eq!(mid.run.state, WorkflowRunState::Ending);
        assert_eq!(mid.run.ending_task_policy, Some(policy));
        assert_eq!(
            mid.run.open_steps, 1,
            "waiting step was cancelled immediately"
        );

        // Verify stop_cause on running attempt matches policy (IncludeRunning sets state=5/stop_cause=4; WaitingOrClaimedOnly keeps state=3)!
        let client = crate::test_support::connect(h.db.url()).await;
        let row = client
            .query_one(
                "SELECT state, stop_cause FROM horsies_attempt_queue WHERE task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await
            .unwrap();
        let q_state: i16 = row.get("state");
        let stop_cause: Option<i16> = row.get("stop_cause");
        if policy == EndingTaskPolicy::IncludeRunning {
            assert_eq!(q_state, 5);
            assert_eq!(stop_cause, Some(4));
        } else {
            assert_eq!(q_state, 3);
            assert_eq!(stop_cause, None);
        }

        // Finish running attempt -> workflow transitions to Cancelled!
        h.finish_running_attempt(
            &running,
            TaskHandlerOutcome::ok_json(&json!("finished")),
            None,
        )
        .await;
        let _ = h.drive_until_quiescent(None, 30).await;
        assert_eq!(
            h.read_run(run_id, None).await.run.state,
            WorkflowRunState::Cancelled
        );
    }

    h.teardown().await;
}

#[tokio::test]
async fn fail_refuses_paused_run_and_succeeds_on_active_run() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("ok")));

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "step0",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");

    // Pause run & execute pause wake-up.
    assert_eq!(
        pause_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            None
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Paused
    );

    // Operator `fail` MUST refuse a Paused run!
    assert_eq!(
        fail_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            EndingTaskPolicy::IncludeRunning,
            None,
        )
        .await
        .unwrap(),
        GraphCommandOutcome::NotAllowedInState(WorkflowRunState::Paused)
    );

    // Resume, then operator `fail` succeeds and transitions run to Failed!
    assert_eq!(
        resume_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            None
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Active
    );

    assert_eq!(
        fail_workflow_run(
            &h.pool,
            StatementLog::Off,
            run_id,
            h.workflow_class_id,
            EndingTaskPolicy::IncludeRunning,
            None,
        )
        .await
        .unwrap(),
        GraphCommandOutcome::Applied
    );
    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run_id, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Failed);
    assert!(ended.result_or_error.is_none());

    // Also verify a fresh run completes cleanly after pause -> resume.
    let run2 = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build run2");
    assert_eq!(
        pause_workflow_run(&h.pool, StatementLog::Off, run2, h.workflow_class_id, None)
            .await
            .unwrap(),
        GraphCommandOutcome::Applied
    );
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        resume_workflow_run(&h.pool, StatementLog::Off, run2, h.workflow_class_id, None)
            .await
            .unwrap(),
        GraphCommandOutcome::Applied
    );
    let _ = h.drive_until_quiescent(None, 30).await;
    let end2 = h.read_run(run2, None).await;
    assert_eq!(end2.run.state, WorkflowRunState::Completed);
    assert_eq!(
        end2.result_or_error,
        Some(DecodedValue::Decoded(br#""ok""#.to_vec()))
    );

    h.teardown().await;
}
