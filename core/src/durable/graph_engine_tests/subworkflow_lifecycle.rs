//! Live PostgreSQL tests for child workflow lifecycle: bidirectional skip propagation across child nodes, child `WhenFull::Refuse` (`RUN_LIMIT_FULL`), child builder quarantine while parent waits + `unblock_workflow_run`, and atomic child-end inbox delivery in `perennial_end_workflow_run`.

use crate::durable_test_support::graph_harness::{
    retrying_task_options, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_store::broker::workflow_reads::{
    StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use serde_json::json;

#[tokio::test]
async fn skip_propagates_across_task_to_child_and_child_to_task_in_both_directions() {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.child_fail"));
    let mut h = GraphTestHarness::new(cfg).await;

    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "boom"));
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("never")));

    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "c_task",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.child_fail", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "c_bad",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                // Direction 1: failing task skips downstream child workflow node!
                GraphNodeSpec::task(1, "bad_task", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::child(
                    2,
                    "skipped_child",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(1)],
                ),
                // Direction 2: failing child workflow skips downstream task AND downstream child!
                GraphNodeSpec::child(
                    3,
                    "bad_child",
                    GraphChildNodeSpec::new("wf.child_fail"),
                    vec![],
                ),
                GraphNodeSpec::task(
                    4,
                    "skipped_task_after_child",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(3)],
                ),
                GraphNodeSpec::child(
                    5,
                    "skipped_child_after_child",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(3)],
                ),
            ],
            end: GraphEndRule::all_of(
                None,
                vec![
                    GraphEdge::ended(2),
                    GraphEdge::ended(4),
                    GraphEdge::ended(5),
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
            place_reuse: None,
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
                1,
                "hold_slot",
                GraphTaskNodeSpec::new("t.slow"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "c1", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
                GraphNodeSpec::child(2, "c2", GraphChildNodeSpec::new("wf.lim_child"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(2)]),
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
                perennial_core_store::broker::workflow_reads::StepFailureCode::BuiltIn(
                    perennial_core_model::catalog::BuiltInCode::RunLimitFull,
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

    // Register the parent builder and a child builder that raises, so the child quarantines on its first wake-up.
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "sub",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.child", 1, |_| {
        Err(GraphBuildUserError::new("simulated builder exception"))
    });

    let root_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    // Parent stays Active waiting for child; child is Quarantined (WorkflowCodeRaised).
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
        Some(QuarantineReason::WorkflowCodeRaised)
    );

    // Register child builder & unblock child -> child runs, ends, and atomically delivers inbox kind = 3 + arms parent!
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "leaf",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    // Child end wake-up calls `perennial_end_workflow_run` which MUST atomically write parent inbox kind=3 & arm parent!
    let (woke_id, _) = h.pump_one_wake_up(None).await.expect("child end wake-up");
    assert_eq!(woke_id, child_id);
    assert_eq!(
        h.read_run(child_id, None).await.run.state,
        WorkflowRunState::Completed
    );

    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let inbox_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
             WHERE workflow_run_id = $1 AND kind = 3 AND step_seq = 1 AND outcome_kind = 1",
            &[&root_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        inbox_count, 1,
        "perennial_end_workflow_run must atomically deliver child-ended inbox item to parent"
    );
    let armed_count: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&root_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        armed_count, 1,
        "perennial_end_workflow_run must atomically arm parent wake-up"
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

/// A parent run with a child node whose child run has a deadline of 30
/// seconds and a sleep, so it is active and asleep. Returns the harness, the
/// parent run and the child run. The test clock is installed.
async fn parent_of_an_expiring_child() -> (GraphTestHarness, uuid::Uuid, uuid::Uuid) {
    use perennial_core_model::core::declarations::WorkflowRunDeadline;
    use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
    use std::time::Duration;

    let cfg = HarnessConfig::default().with_workflow(
        WorkflowSpecConfig::graph("wf.child_expiring")
            .with_run_deadline(WorkflowRunDeadline::AfterDue(Duration::from_secs(30))),
    );
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("after")));
    h.register_builder("wf.child_expiring", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(
                    1,
                    "nap",
                    GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
                    vec![],
                ),
                GraphNodeSpec::task(
                    2,
                    "after_nap",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "child",
                GraphChildNodeSpec::new("wf.child_expiring"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let child = match h
        .read_step(run, &StepSelector::ByNodeId("child".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step
            .child_workflow_run_id
            .expect("the step started its child run"),
        other => panic!("expected the child step, got {other:?}"),
    };
    (h, run, child)
}

/// After the child expired: the child run is expired, its parent step failed
/// and the parent run failed.
async fn assert_the_parent_failed_with_its_expired_child(
    h: &GraphTestHarness,
    run: uuid::Uuid,
    child: uuid::Uuid,
) {
    assert_eq!(
        h.read_run(child, None).await.run.state,
        WorkflowRunState::Expired
    );
    let step = match h
        .read_step(run, &StepSelector::ByNodeId("child".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step,
        other => panic!("expected the child step, got {other:?}"),
    };
    assert_eq!(step.state, WorkflowStepState::Failed);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
}

/// A child run whose deadline passes while it is paused ends expired, and
/// the parent step that started it fails: the parent run fails.
#[tokio::test]
async fn a_paused_child_run_that_expires_fails_its_parent_step_and_its_parent_run() {
    let (h, run, child) = parent_of_an_expiring_child().await;
    h.command_applies(child, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;

    h.advance_clock(31).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    assert_the_parent_failed_with_its_expired_child(&h, run, child).await;
    h.teardown().await;
}

/// The same for a child run that is active and asleep when its deadline
/// passes.
#[tokio::test]
async fn an_active_child_run_that_expires_fails_its_parent_step_and_its_parent_run() {
    let (h, run, child) = parent_of_an_expiring_child().await;

    h.advance_clock(31).await;
    let _ = h.drive_until_quiescent(None, 40).await;

    assert_the_parent_failed_with_its_expired_child(&h, run, child).await;
    h.teardown().await;
}

/// The expiry of a child run commits on its own: it writes the end of the
/// child, the parent's inbox item and the parent's wake-up in one
/// transaction, before the parent's wake-up runs, so a parent that cannot
/// progress does not hold back the end of its child.
#[tokio::test]
async fn the_expiry_of_a_child_run_delivers_to_its_parent_before_the_parent_wakes() {
    let (h, run, child) = parent_of_an_expiring_child().await;
    h.command_applies(child, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.drive_until_quiescent(None, 20).await;
    h.advance_clock(31).await;

    let (woke, _) = h.pump_one_wake_up(None).await.expect("the child's wake-up");

    assert_eq!(woke, child);
    assert_eq!(
        h.read_run(child, None).await.run.state,
        WorkflowRunState::Expired
    );
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let inbox: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
             WHERE workflow_run_id = $1 AND kind = 3 AND step_seq = 1",
            &[&run],
        )
        .await
        .expect("count the inbox items")
        .get(0);
    let armed: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_wake_up_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("count the armed wake-ups")
        .get(0);
    assert_eq!(inbox, 1, "the child's end delivered to its parent");
    assert_eq!(armed, 1, "the child's end armed its parent");
    h.teardown().await;
}

/// A child task that fails on every attempt it has fails the child run and
/// the parent step that started it: the parent run fails too.
#[tokio::test]
async fn a_child_task_that_spends_its_attempts_fails_the_child_and_the_parent() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    const ATTEMPTS: u32 = 3;
    let mut h = GraphTestHarness::new(
        HarnessConfig::default()
            .with_task_options("t.fail", retrying_task_options(ATTEMPTS, &["USER_ERR"])),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    h.on_task("t.fail", move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        TaskHandlerOutcome::fail_retry("USER_ERR", "transient", Duration::ZERO)
    });
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "flaky",
                GraphTaskNodeSpec::new("t.fail"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "child",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        usize::try_from(ATTEMPTS).unwrap()
    );
    let step = match h
        .read_step(run, &StepSelector::ByNodeId("child".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step,
        other => panic!("expected the child step, got {other:?}"),
    };
    assert_eq!(step.state, WorkflowStepState::Failed);
    let child = step.child_workflow_run_id.expect("the child run");
    assert_eq!(
        h.read_run(child, None).await.run.state,
        WorkflowRunState::Failed
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Failed
    );
    h.teardown().await;
}

/// A failure while a wake-up starts a child run rolls the whole wake-up
/// back: the step that ended before stays started, the child step stays
/// pending, and no child run row exists.
#[tokio::test]
async fn a_failure_while_a_wake_up_starts_a_child_run_rolls_the_whole_wake_up_back() {
    use crate::durable_test_support::held_graph::HeldGraph;

    let task = |seq: i32, id: &str, dependencies: Vec<GraphEdge>| {
        GraphNodeSpec::task(seq, id, GraphTaskNodeSpec::new("t.a"), dependencies)
    };
    let mut graph = HeldGraph::start_with_children(
        vec![
            task(1, "first", vec![]),
            GraphNodeSpec::child(
                2,
                "child",
                GraphChildNodeSpec::new("wf.child_a"),
                vec![GraphEdge::succeeded(1)],
            ),
        ],
        GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        vec![(
            "wf.child_a",
            GraphBlueprint {
                nodes: vec![task(1, "work", vec![])],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            },
        )],
    )
    .await;
    let client = perennial_core_store::test_support::connect(graph.h.db.url()).await;
    client
        .batch_execute(
            "CREATE FUNCTION perennial.refuse_a_run() RETURNS trigger LANGUAGE plpgsql AS $body$ \
             BEGIN RAISE EXCEPTION 'run refused by the test' USING ERRCODE = 'XX000'; END \
             $body$; \
             CREATE TRIGGER refuse_a_run BEFORE INSERT ON perennial.perennial_workflow_runs \
             FOR EACH ROW EXECUTE FUNCTION perennial.refuse_a_run()",
        )
        .await
        .expect("install the failure");
    graph
        .end_only("first", TaskHandlerOutcome::ok_json(&json!(1)))
        .await;

    let failed = graph.try_next_wake_up().await;

    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(graph.state("first").await, WorkflowStepState::Started);
    let child = graph.record("child").await;
    assert_eq!(child.state, WorkflowStepState::Pending);
    assert_eq!(child.child_workflow_run_id, None);
    let runs: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the runs")
        .get(0);
    assert_eq!(runs, 1, "only the parent run exists");
    graph.finish().await;
}
