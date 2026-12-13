//! Live PostgreSQL tests for child workflow lifecycle: bidirectional skip
//! propagation across child nodes, child `WhenFull::Refuse` (`RUN_LIMIT_FULL`),
//! child builder quarantine while parent waits + `unblock_workflow_run`, and
//! atomic child-end inbox delivery in `horsies_end_workflow_run`.

use serde_json::json;

use crate::broker::registries::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use crate::broker::workflow_reads::{
    StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
};
use crate::catalog::{QuarantineReason, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::{QuarantineId, WorkflowRunCommandAction};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};

#[tokio::test]
async fn skip_propagates_across_task_to_child_and_child_to_task_in_both_directions() {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.child_fail"));
    let mut h = GraphTestHarness::new(cfg).await;

    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "boom"));
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("never")));

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "c_task",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.child_fail", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "c_bad",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                // Direction 1: failing task skips downstream child workflow node!
                GraphNodeSpec::task(0, "bad_task", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::child(
                    1,
                    "skipped_child",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(0)],
                ),
                // Direction 2: failing child workflow skips downstream task AND downstream child!
                GraphNodeSpec::child(
                    2,
                    "bad_child",
                    GraphChildNodeSpec::new("wf.child_fail"),
                    vec![],
                ),
                GraphNodeSpec::task(
                    3,
                    "skipped_task_after_child",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(2)],
                ),
                GraphNodeSpec::child(
                    4,
                    "skipped_child_after_child",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(2)],
                ),
            ],
            end: GraphEndRule::all_of(
                None,
                vec![
                    GraphEdge::ended(1),
                    GraphEdge::ended(3),
                    GraphEdge::ended(4),
                ],
            ),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    for skipped_id in [
        "skipped_child",
        "skipped_task_after_child",
        "skipped_child_after_child",
    ] {
        let s = match h
            .read_step(run_id, &StepSelector::ByNodeId(skipped_id.to_owned()), None)
            .await
        {
            WorkflowStepReadOutcome::Found(s) => s,
            other => panic!("expected Found {skipped_id}, got {other:?}"),
        };
        assert_eq!(
            s.state,
            WorkflowStepState::Skipped,
            "expected {skipped_id} to be Skipped"
        );
        assert!(s.child_workflow_run_id.is_none());
        assert!(s.task_run_id.is_none());
    }

    h.teardown().await;
}

#[tokio::test]
async fn child_refuse_run_limit_fails_parent_step_with_run_limit_full() {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "lim.child_refuse".to_owned(),
            initial_max_open: 1,
            place_reuse_after: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(
            WorkflowSpecConfig::graph("wf.lim_child").with_run_limit(RunLimitBinding {
                limit_name: "lim.child_refuse".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;

    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.lim_child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "hold_slot",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(0, "c1", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
                GraphNodeSpec::child(1, "c2", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(0), GraphEdge::ended(1)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let rep = h.drive_until_quiescent(None, 50).await;
    assert_eq!(rep.running_attempts.len(), 1);

    let c2 = match h
        .read_step(root_id, &StepSelector::ByNodeId("c2".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found c2, got {other:?}"),
    };
    assert_eq!(c2.state, WorkflowStepState::Failed);
    assert!(c2.child_workflow_run_id.is_none());
    match c2.outcome {
        Some(WorkflowStepOutcomeRead::SystemFailure {
            code:
                crate::broker::workflow_reads::StepFailureCode::BuiltIn(
                    crate::catalog::BuiltInCode::RunLimitFull,
                ),
            ..
        }) => {}
        other => panic!("expected RUN_LIMIT_FULL on c2, got {other:?}"),
    }

    // Finish c1's running task -> both child and parent complete cleanly!
    h.finish_running_attempt(
        &rep.running_attempts[0],
        TaskHandlerOutcome::ok_json(&json!("done")),
        None,
    )
    .await;
    let _ = h.drive_until_quiescent(None, 50).await;
    assert_eq!(
        h.read_run(root_id, None).await.run.state,
        WorkflowRunState::Completed
    );

    h.teardown().await;
}

#[tokio::test]
async fn quarantined_child_keeps_parent_waiting_and_atomic_child_end_wakes_parent_after_unblock() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!("child_unblocked"))
    });

    // Register parent builder ONLY — omit wf.child builder so child quarantines on first wake-up!
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                0,
                "sub",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    // Parent stays Active waiting for child; child is Quarantined (GraphBuilderNotOnWorker).
    let parent_mid = h.read_run(root_id, None).await;
    assert_eq!(parent_mid.run.state, WorkflowRunState::Active);
    assert_eq!(parent_mid.run.open_steps, 1);

    let sub_step = match h
        .read_step(root_id, &StepSelector::ByNodeId("sub".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found sub, got {other:?}"),
    };
    let child_id = sub_step.child_workflow_run_id.expect("child spawned");
    let child_mid = h.read_run(child_id, None).await;
    assert_eq!(child_mid.run.state, WorkflowRunState::Quarantined);
    assert_eq!(
        child_mid.run.quarantine_reason,
        Some(QuarantineReason::GraphBuilderNotOnWorker)
    );

    // Register child builder & unblock child -> child runs, ends, and atomically delivers inbox kind = 3 + arms parent!
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "leaf",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    h.command_applies(
        child_id,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(
                child_mid.run.quarantine_event_seq.expect("quarantine id"),
            ),
        },
    )
    .await;

    // Drive child's build, task, and end (STOP before parent's wake-up) to assert atomic inbox + wake-up arming!
    let _ = h.pump_one_wake_up(None).await.expect("child build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("child leaf task");
    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::ok_json(&json!("child_unblocked")),
        None,
    )
    .await;
    // Child end wake-up calls `horsies_end_workflow_run` which MUST atomically write parent inbox kind=3 & arm parent!
    let (woke_id, _) = h.pump_one_wake_up(None).await.expect("child end wake-up");
    assert_eq!(woke_id, child_id);
    assert_eq!(
        h.read_run(child_id, None).await.run.state,
        WorkflowRunState::Completed
    );

    let client = crate::test_support::connect(h.db.url()).await;
    let inbox_count: i64 = client
        .query_one(
            "SELECT count(*) FROM horsies.horsies_workflow_run_inbox \
             WHERE workflow_run_id = $1 AND kind = 3 AND step_seq = 0 AND outcome_kind = 1",
            &[&root_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        inbox_count, 1,
        "horsies_end_workflow_run must atomically deliver child-ended inbox item to parent"
    );
    let armed_count: i64 = client
        .query_one(
            "SELECT count(*) FROM horsies.horsies_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&root_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        armed_count, 1,
        "horsies_end_workflow_run must atomically arm parent wake-up"
    );

    // Final parent wake-up completes parent with child's output!
    let _ = h.drive_until_quiescent(None, 30).await;
    let parent_end = h.read_run(root_id, None).await;
    assert_eq!(parent_end.run.state, WorkflowRunState::Completed);
    assert_eq!(
        parent_end.result_or_error,
        Some(DecodedValue::Decoded(br#""child_unblocked""#.to_vec()))
    );

    h.teardown().await;
}
