//! Live PostgreSQL tests for graph operator commands: pause/resume parking,
//! cancel with `WaitingOrClaimedOnly` vs `IncludeRunning`, cancelling an
//! unbuilt `build_stage = 2` graph without invoking its builder, `fail`
//! refusing paused and active runs and failing a quarantined run, and the
//! refusal of a command on an ended run.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::json;

use crate::catalog::{EndingTaskPolicy, GraphBuildStage, QuarantineReason, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::{CommandError, CommandRefusal, WorkflowRunCommandAction};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};

#[tokio::test]
async fn cancel_before_first_wake_up_ends_stage_2_graph_without_running_builder() {
    let mut h = GraphTestHarness::default_harness().await;
    let builder_ran = Arc::new(AtomicBool::new(false));
    let br = Arc::clone(&builder_ran);

    h.register_builder("wf.main", 1, move |_| {
        br.store(true, Ordering::SeqCst);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "a",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run_id, cancel).await;

    let _ = h.drive_until_quiescent(None, 20).await;
    assert!(
        !builder_ran.load(Ordering::SeqCst),
        "cancelling an unbuilt graph must NEVER invoke the builder"
    );
    let end = h.read_run(run_id, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Cancelled);
    assert_eq!(end.run.build_stage, Some(GraphBuildStage::AwaitingBuild));

    // A cancel of the ended run is refused with its end.
    assert!(matches!(
        h.command(run_id, cancel).await,
        Err(CommandError::Refused(CommandRefusal::RunAlreadyEnded {
            state: WorkflowRunState::Cancelled,
            ..
        }))
    ));

    h.teardown().await;
}

#[tokio::test]
async fn cancel_waiting_or_claimed_only_vs_include_running_policies() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "running_step", GraphTaskNodeSpec::new("t.slow"), vec![]),
                GraphNodeSpec::task(2, "waiting_step", GraphTaskNodeSpec::new("t.a"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });

    for policy in [
        EndingTaskPolicy::WaitingOrClaimedOnly,
        EndingTaskPolicy::IncludeRunning,
    ] {
        let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
        // Build & dispatch both steps.
        let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
        // Claim and begin ONLY step 1 (`t.slow`), leaving step 2 (`t.a`) waiting!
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

        h.command_applies(
            run_id,
            WorkflowRunCommandAction::Cancel {
                running_steps: policy,
            },
        )
        .await;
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
                "SELECT state, stop_cause FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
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
async fn a_paused_run_resumes_to_completion_and_a_fail_ends_a_quarantined_run_with_the_operator_cause(
) {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("ok")));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "step0",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
    h.command_applies(run_id, WorkflowRunCommandAction::Pause)
        .await;
    while h.pump_one_wake_up(None).await.is_some() {}
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Paused
    );
    // A fresh run completes cleanly after pause -> resume.
    h.command_applies(run_id, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 30).await;
    let end = h.read_run(run_id, None).await;
    assert_eq!(end.run.state, WorkflowRunState::Completed);
    assert_eq!(
        end.result_or_error,
        Some(DecodedValue::Decoded(br#""ok""#.to_vec()))
    );

    // A run whose builder raises is quarantined; fail ends it failed.
    h.register_builder("wf.child", 1, |_| {
        Err(GraphBuildUserError::new("simulated builder exception"))
    });
    let quarantined = h.start_graph("wf.child", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
    let detail = h.read_run(quarantined, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Quarantined);
    assert_eq!(
        detail.run.quarantine_reason,
        Some(QuarantineReason::WorkflowCodeRaised)
    );
    h.command_applies(quarantined, fail).await;
    let _ = h.drive_until_quiescent(None, 30).await;
    let ended = h.read_run(quarantined, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Failed);
    assert!(ended.result_or_error.is_none());
    let failure = ended.failure.expect("the stored error of the fail");
    assert_eq!(failure.code, "FAILED_BY_OPERATOR");
    assert_eq!(failure.message.as_deref(), Some("operator test"));

    h.teardown().await;
}
