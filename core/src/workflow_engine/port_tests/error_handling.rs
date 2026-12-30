//! Live PostgreSQL tests for graph failure handling: first-wake-up build
//! quarantine (`WORKFLOW_CODE_RAISED`, `GRAPH_BUILD_REFUSED`) +
//! `unblock_workflow_run`, `build_stage = 1` shape
//! immutability, `WhenFull::Refuse` (`RUN_LIMIT_FULL`) and `WhenFull::Wait`,
//! failed graph storing zero output, ending drain waiting for running tasks,
//! and step retries with pause parking.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::broker::workflow_reads::{
    StepSelector, WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepState,
};
use crate::durable::graph_steps::GraphWakeUpOutcome;
use crate::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::support::{
    retrying_task_options, GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome,
};
use perennial_core_model::catalog::{GraphBuildStage, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_model::core::id_texts::QuarantineId;

#[tokio::test]
async fn raising_and_invalid_builders_quarantine_and_unblock_rebuilds_cleanly() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("rebuilt_ok")));

    // 1. A builder that raises -> quarantined with WorkflowCodeRaised while still build_stage = 2.
    h.register_builder("wf.main", 1, |_| {
        Err(GraphBuildUserError::new("simulated builder exception").with_detail("BUILD_ERR"))
    });
    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let (_, outcome1) = h.pump_one_wake_up(None).await.expect("wake-up executed");
    assert!(matches!(
        outcome1,
        GraphWakeUpOutcome::Quarantined {
            reason: QuarantineReason::WorkflowCodeRaised,
            ..
        }
    ));
    let d1 = h.read_run(run_id, None).await;
    assert_eq!(d1.run.state, WorkflowRunState::Quarantined);
    assert_eq!(
        d1.run.quarantine_reason,
        Some(QuarantineReason::WorkflowCodeRaised)
    );
    assert_eq!(d1.run.build_stage, Some(GraphBuildStage::AwaitingBuild));

    // 2. Register an invalid cyclic blueprint -> unblock -> quarantined with GraphBuildRefused.
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "cycle",
                GraphTaskNodeSpec::new("t.a"),
                vec![GraphEdge::succeeded(1)],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.command_applies(
        run_id,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(
                d1.run.quarantine_event_seq.expect("quarantine id"),
            ),
        },
    )
    .await;
    let (_, outcome2) = h.pump_one_wake_up(None).await.expect("wake-up 2");
    assert!(matches!(
        outcome2,
        GraphWakeUpOutcome::Quarantined {
            reason: QuarantineReason::GraphBuildRefused,
            ..
        }
    ));
    let d2 = h.read_run(run_id, None).await;
    assert_eq!(
        d2.run.quarantine_reason,
        Some(QuarantineReason::GraphBuildRefused)
    );

    // 3. Register valid builder -> unblock -> builds stage 2 -> 1 and completes!
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "ok_node",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.command_applies(
        run_id,
        WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(
                d2.run.quarantine_event_seq.expect("quarantine id"),
            ),
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 40).await;

    let final_detail = h.read_run(run_id, None).await;
    assert_eq!(final_detail.run.state, WorkflowRunState::Completed);
    assert_eq!(final_detail.run.build_stage, Some(GraphBuildStage::Built));
    assert_eq!(
        final_detail.result_or_error,
        Some(DecodedValue::Decoded(br#""rebuilt_ok""#.to_vec()))
    );

    h.teardown().await;
}

#[tokio::test]
async fn built_shape_is_frozen_forever_even_if_builder_code_changes_later() {
    let mut h = GraphTestHarness::default_harness().await;
    let build_calls = Arc::new(AtomicUsize::new(0));
    let bc = Arc::clone(&build_calls);

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("from_a")));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!("from_b")));

    h.register_builder("wf.main", 1, move |_| {
        bc.fetch_add(1, Ordering::SeqCst);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "step_a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "step_b",
                    GraphTaskNodeSpec::new("t.b"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    // First wake-up builds shape and starts step_a.
    let _ = h.pump_one_wake_up(None).await.expect("first wake-up");
    assert_eq!(build_calls.load(Ordering::SeqCst), 1);

    // Swap builder to one that would panic if ever invoked again!
    h.register_builder("wf.main", 1, |_| {
        panic!("builder must never be called again after build_stage = 1");
    });

    let _ = h.drive_until_quiescent(None, 40).await;
    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(detail.run.build_stage, Some(GraphBuildStage::Built));
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#""from_b""#.to_vec()))
    );

    h.teardown().await;
}

#[tokio::test]
async fn failed_graph_drains_running_sibling_before_terminal_failed_with_no_output() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("BOOM", "required node failed")
    });
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.on_task("t.c", |_| {
        TaskHandlerOutcome::ok_json(&json!("never_started"))
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "req_fail", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(2, "running_sib", GraphTaskNodeSpec::new("t.slow"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "after_both",
                    GraphTaskNodeSpec::new("t.c"),
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                ),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 30).await;
    assert_eq!(report.running_attempts.len(), 1);

    // While running_sib is still in-flight, workflow MUST be in ENDING (not yet FAILED)!
    let mid = h.read_run(run_id, None).await;
    assert_eq!(mid.run.state, WorkflowRunState::Ending);
    assert_eq!(mid.run.intended_end, Some(WorkflowRunState::Failed));
    assert_eq!(mid.run.open_steps, 1);

    // Unstarted downstream node is already skipped.
    let step_c = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("after_both".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found after_both, got {other:?}"),
    };
    assert_eq!(step_c.state, WorkflowStepState::Skipped);

    // Now finish the running sibling task -> drain completes -> terminal FAILED with NO output!
    h.finish_running_attempt(
        &report.running_attempts[0],
        TaskHandlerOutcome::ok_json(&json!("sib_done")),
        None,
    )
    .await;
    let _ = h.drive_until_quiescent(None, 30).await;

    let ended = h.read_run(run_id, None).await;
    assert_eq!(ended.run.state, WorkflowRunState::Failed);
    assert_eq!(ended.run.open_steps, 0);
    assert!(
        ended.result_or_error.is_none(),
        "failed graph must store NO workflow output"
    );
    let failure = ended.failure.expect("structured failure envelope present");
    assert_eq!(failure.code, "END_JOIN_NOT_MET");

    h.teardown().await;
}

#[tokio::test]
async fn refuse_and_wait_task_run_limits_handle_full_slots_cleanly() {
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "lim.refuse".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_run_limit(RunLimitDeclaration {
            name: "lim.wait".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task(
            "t.refuse_lim",
            Some(RunLimitBinding {
                limit_name: "lim.refuse".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        )
        .with_task(
            "t.wait_lim",
            Some(RunLimitBinding {
                limit_name: "lim.wait".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;

    // 1. Refuse limit: two concurrent steps -> first starts (LeaveRunning), second fails immediately with RUN_LIMIT_FULL!
    h.on_task("t.refuse_lim", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "slot1", GraphTaskNodeSpec::new("t.refuse_lim"), vec![]),
                GraphNodeSpec::task(2, "slot2", GraphTaskNodeSpec::new("t.refuse_lim"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(2)]),
        })
    });

    let r1 = h.start_graph("wf.main", 1, br#"{}"#).await;
    let rep = h.drive_until_quiescent(None, 30).await;
    assert_eq!(rep.running_attempts.len(), 1);

    let s2 = match h
        .read_step(r1, &StepSelector::ByNodeId("slot2".to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found slot2, got {other:?}"),
    };
    assert_eq!(s2.state, WorkflowStepState::Failed);
    assert!(s2.task_run_id.is_none(), "REFUSE must create NO task run");
    match s2.outcome {
        Some(WorkflowStepOutcomeRead::SystemFailure {
            code:
                crate::broker::workflow_reads::StepFailureCode::BuiltIn(
                    perennial_core_model::catalog::BuiltInCode::RunLimitFull,
                ),
            ..
        }) => {}
        other => panic!("expected RUN_LIMIT_FULL outcome, got {other:?}"),
    }

    h.finish_running_attempt(
        &rep.running_attempts[0],
        TaskHandlerOutcome::ok_json(&json!("slot1_done")),
        None,
    )
    .await;
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        h.read_run(r1, None).await.run.state,
        WorkflowRunState::Completed
    );

    // 2. Wait limit: two concurrent steps -> second queues in limit wait and runs after first finishes!
    h.on_task("t.wait_lim", |_| {
        TaskHandlerOutcome::ok_json(&json!("waited_ok"))
    });
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "w1", GraphTaskNodeSpec::new("t.wait_lim"), vec![]),
                GraphNodeSpec::task(2, "w2", GraphTaskNodeSpec::new("t.wait_lim"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    let r2 = h.start_graph("wf.child", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 40).await;
    assert_eq!(
        h.read_run(r2, None).await.run.state,
        WorkflowRunState::Completed
    );

    h.teardown().await;
}

#[tokio::test]
async fn step_retries_park_when_workflow_paused_and_succeed_after_resume() {
    let mut h = GraphTestHarness::new(
        HarnessConfig::default().with_task_options("t.a", retrying_task_options(3, &["TEMP_ERR"])),
    )
    .await;
    let attempts_seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&attempts_seen);

    h.on_task("t.a", move |ctx: &TaskExecContext| {
        let n = seen_clone.fetch_add(1, Ordering::SeqCst) + 1;
        if n == 1 {
            assert_eq!(ctx.attempt, 1);
            TaskHandlerOutcome::fail_retry("TEMP_ERR", "try again", Duration::ZERO)
        } else {
            assert_eq!(ctx.attempt, 2);
            TaskHandlerOutcome::ok_json(&json!("recovered_on_attempt_2"))
        }
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "flaky",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    // Build & dispatch attempt 1.
    let _ = h.pump_one_wake_up(None).await.expect("wake-up");
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("attempt 1 claimed");

    // Pause the workflow WHILE attempt 1 is running and execute wake-up to enter Paused!
    h.command_applies(run_id, WorkflowRunCommandAction::Pause)
        .await;
    let _ = h.pump_one_wake_up(None).await.expect("pause wake-up");
    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Paused
    );

    // Attempt 1 fails with retry -> `perennial_end_task_run_batch` MUST park attempt 2 (`state = 4`)!
    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::fail_retry("TEMP_ERR", "try again", Duration::ZERO),
        None,
    )
    .await;
    attempts_seen.store(1, Ordering::SeqCst);

    // While paused, attempt 2 must NOT be claimable!
    assert!(
        h.claim_and_begin_one_task().await.is_none(),
        "retrying step attempt must stay parked while workflow is paused"
    );

    // Resume workflow -> wake-up unparks attempt 2, which runs and completes the workflow!
    h.command_applies(run_id, WorkflowRunCommandAction::Resume)
        .await;
    let _ = h.drive_until_quiescent(None, 40).await;

    let final_detail = h.read_run(run_id, None).await;
    assert_eq!(final_detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        final_detail.result_or_error,
        Some(DecodedValue::Decoded(
            br#""recovered_on_attempt_2""#.to_vec()
        ))
    );

    h.teardown().await;
}

/// A text builder (the form of a Python or TypeScript builder) that answers
/// data that the parse refuses quarantines the run `GRAPH_BUILD_REFUSED`; the
/// detail names the field path, the run has no step and no shape, and a
/// builder that answers valid data builds the graph after the unblock.
mod text_builder {
    use super::*;
    use crate::workflow_engine::graph_blueprint_data::{
        GraphTextBuilder, GraphTextFailure, GraphTextFuture, TextGraphBuilder,
    };
    use crate::workflow_engine::graph_runtime::{GraphBuildContext, GraphInputUnreadable};
    use crate::workflow_engine::quarantine::QuarantineDetail;

    struct FixedText(String);

    impl GraphTextBuilder for FixedText {
        fn build_text<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
            Box::pin(std::future::ready(Ok(self.0.clone())))
        }
    }

    /// A builder whose declared input type does not read the stored input.
    struct OtherInputType;

    impl GraphTextBuilder for OtherInputType {
        fn build_text<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphTextFuture<'a> {
            Box::pin(std::future::ready(Err(GraphTextFailure::InputUnreadable(
                GraphInputUnreadable {
                    declared_type: "Month".to_owned(),
                    cause: "expected int, got str".to_owned(),
                },
            ))))
        }
    }

    fn one_task_text(extra_field: bool) -> String {
        let mut body = json!({
            "task_name": "t.a",
            "queue_override": null,
            "priority_override": null,
            "static_input_json": null,
            "input_bindings": [],
            "publish_as": null,
            "end_hooks": [],
            "run_limit_key_field": null,
            "limit_key_json": null,
            "deadline": null,
            "among": null,
        });
        if extra_field {
            body["max_atempts"] = json!(2);
        }
        let body = json!({"TASK": body});
        json!({
            "data_version": crate::workflow_engine::graph_blueprint_data::GRAPH_BLUEPRINT_DATA_VERSION,
            "nodes": [{
                "step_seq": 1,
                "node_id": "only",
                "waits_for": null,
                "body": body,
            }],
            "end": {
                "output_step_seq": 1,
                "completes_when": {
                    "rule": "ALL_OF",
                    "members": [{"STEP": {"from_step_seq": 1, "allow_failure": false}}],
                },
            },
        })
        .to_string()
    }

    #[tokio::test]
    async fn an_input_that_the_declared_type_does_not_read_is_an_unreadable_record() {
        let mut h = GraphTestHarness::default_harness().await;
        h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("built")));
        h.builders
            .register("wf.main", 1, Arc::new(TextGraphBuilder(OtherInputType)));
        let run = h.start_graph("wf.main", 1, b"{}").await;
        let (_, outcome) = h.pump_one_wake_up(None).await.expect("the build wake-up");
        assert!(
            matches!(
                outcome,
                GraphWakeUpOutcome::Quarantined {
                    reason: QuarantineReason::RecordUnreadable,
                    ..
                }
            ),
            "{outcome:?}"
        );
        let read = h.read_run(run, None).await.run;
        assert_eq!(read.build_stage, Some(GraphBuildStage::AwaitingBuild));
        h.teardown().await;
    }

    #[tokio::test]
    async fn refused_data_quarantines_with_the_field_path_and_valid_data_builds() {
        let mut h = GraphTestHarness::default_harness().await;
        h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("built")));
        h.builders.register(
            "wf.main",
            1,
            Arc::new(TextGraphBuilder(FixedText(one_task_text(true)))),
        );
        let run = h.start_graph("wf.main", 1, b"{}").await;
        let (_, outcome) = h.pump_one_wake_up(None).await.expect("the build wake-up");
        assert!(matches!(
            outcome,
            GraphWakeUpOutcome::Quarantined {
                reason: QuarantineReason::GraphBuildRefused,
                ..
            }
        ));
        let read = h.read_run(run, None).await.run;
        assert_eq!(read.build_stage, Some(GraphBuildStage::AwaitingBuild));
        assert_eq!(read.shape_id, None, "a refused build writes no shape");

        let client = crate::test_support::connect(h.db.url()).await;
        let steps: i64 = client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the step rows")
            .get(0);
        assert_eq!(steps, 0, "a refused build writes no step");
        let stored: Vec<u8> = client
            .query_one(
                "SELECT quarantine_detail FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("the stored detail")
            .get(0);
        let QuarantineDetail::GraphBuildRefused {
            problem_count,
            problems,
        } = QuarantineDetail::decode(&stored).expect("a typed detail")
        else {
            panic!("expected a refused build");
        };
        assert_eq!(problem_count, 1);
        assert_eq!(problems[0].code.as_str(), "GRAPH_BLUEPRINT_DATA_REFUSED");
        assert!(
            problems[0]
                .text
                .as_str()
                .contains("nodes[0].body.TASK.max_atempts"),
            "{}",
            problems[0].text.as_str()
        );

        h.builders.register(
            "wf.main",
            1,
            Arc::new(TextGraphBuilder(FixedText(one_task_text(false)))),
        );
        h.command_applies(
            run,
            WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(
                    read.quarantine_event_seq.expect("quarantine id"),
                ),
            },
        )
        .await;
        let _ = h.drive_until_quiescent(None, 40).await;
        let done = h.read_run(run, None).await.run;
        assert_eq!(done.state, WorkflowRunState::Completed);
        assert_eq!(done.build_stage, Some(GraphBuildStage::Built));
    }
}

mod lost_and_failed_steps {

    use crate::broker::workflow_reads::{
        StepFailureCode, WorkflowStepOutcomeRead, WorkflowStepState,
    };
    use crate::test_support::LogCapture;
    use crate::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
        GraphTaskNodeSpec,
    };
    use crate::workflow_engine::port_tests::joins_and_patterns::HeldGraph;
    use perennial_core_model::catalog::{BuiltInCode, WorkflowRunState};

    fn held_task(step_seq: i32, node_id: &str, dependencies: Vec<GraphEdge>) -> GraphNodeSpec {
        GraphNodeSpec::task(
            step_seq,
            node_id,
            GraphTaskNodeSpec::new("t.a"),
            dependencies,
        )
    }

    /// The code of the primary error of a failed run: a run whose end join is
    /// not met fails with the code `END_JOIN_NOT_MET` and carries, in its
    /// detail, the error code of the first failed step in node order.
    fn primary_error_code_of(detail: &crate::broker::workflow_reads::WorkflowRunDetail) -> String {
        use crate::history::reads::DecodedValue;

        let failure = detail
            .failure
            .as_ref()
            .expect("a failed run names its failure");
        assert_eq!(failure.code, "END_JOIN_NOT_MET");
        let Some(DecodedValue::Decoded(bytes)) = &failure.data else {
            panic!("an unmet end join carries its detail: {failure:?}");
        };
        let detail: serde_json::Value = serde_json::from_slice(bytes).expect("the detail is JSON");
        detail["primary_error_code"]
            .as_str()
            .unwrap_or_else(|| panic!("no primary error code in {detail}"))
            .to_owned()
    }

    /// A step whose worker died fails with the code of a lost attempt, skips
    /// the steps that need it to succeed, and lets a step that tolerates its
    /// failure run.
    #[tokio::test]
    async fn a_step_whose_worker_is_lost_fails_skips_its_dependents_and_runs_the_tolerant_one() {
        let mut graph = HeldGraph::start(
            vec![
                held_task(1, "lost", vec![]),
                held_task(2, "needs", vec![GraphEdge::succeeded(1)]),
                held_task(3, "tolerant", vec![GraphEdge::ended(1)]),
            ],
            GraphEndRule::all_of(None, vec![GraphEdge::ended(2), GraphEdge::ended(3)]),
        )
        .await;

        graph.lose("lost").await;

        let lost = graph.record("lost").await;
        assert_eq!(lost.state, WorkflowStepState::Failed);
        assert!(
            matches!(
                &lost.outcome,
                Some(WorkflowStepOutcomeRead::SystemFailure {
                    code: StepFailureCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                    ..
                })
            ),
            "{:?}",
            lost.outcome
        );
        assert_eq!(graph.state("needs").await, WorkflowStepState::Skipped);
        assert_eq!(graph.state("tolerant").await, WorkflowStepState::Started);
        graph.succeed("tolerant").await;
        let detail = graph.h.read_run(graph.run, None).await;
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
        graph.finish().await;
    }

    /// A step whose attempt the reaper settles after its worker died reads the same failed outcome as a step that
    /// the recovery end writes directly: the code of a lost attempt, no retry. The steps that need it are skipped, and
    /// a step that tolerates its failure runs.
    #[tokio::test]
    async fn a_step_attempt_that_the_reaper_settles_after_its_worker_died_reads_as_lost_with_its_worker(
    ) {
        let mut graph = HeldGraph::start(
            vec![
                held_task(1, "lost", vec![]),
                held_task(2, "needs", vec![GraphEdge::succeeded(1)]),
                held_task(3, "tolerant", vec![GraphEdge::ended(1)]),
            ],
            GraphEndRule::all_of(None, vec![GraphEdge::ended(2), GraphEdge::ended(3)]),
        )
        .await;

        let capture = LogCapture::new();
        let capturing = capture.set_default();
        let report = graph.lose_by_reaper("lost").await;
        drop(capturing);

        assert_eq!(report.workers.len(), 1, "{report:?}");
        assert_eq!(
            report.workers[0].begun_attempts_handled, 1,
            "the reaper settled the begun attempt of the step: {report:?}"
        );
        let ended =
            capture.lines_starting(tracing::Level::INFO, "stale RUNNING task marked FAILED");
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(
            ["attempt", "workflow_run_id", "step_seq"].map(|name| ended[0].field(name)),
            [Some("1"), Some(graph.run.to_string().as_str()), Some("1")],
            "the record names the attempt and its step: {ended:?}"
        );
        let lost = graph.record("lost").await;
        assert_eq!(lost.state, WorkflowStepState::Failed);
        assert!(
            matches!(
                &lost.outcome,
                Some(WorkflowStepOutcomeRead::SystemFailure {
                    code: StepFailureCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                    ..
                })
            ),
            "{:?}",
            lost.outcome
        );
        assert_eq!(graph.state("needs").await, WorkflowStepState::Skipped);
        assert_eq!(graph.state("tolerant").await, WorkflowStepState::Started);
        graph.finish().await;
    }

    /// A run whose required step lost its worker fails, and the failure names
    /// the code of the lost attempt.
    #[tokio::test]
    async fn a_run_whose_required_step_lost_its_worker_fails() {
        let mut graph = HeldGraph::start(
            vec![held_task(1, "lost", vec![])],
            GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        )
        .await;

        graph.lose("lost").await;

        let detail = graph.h.read_run(graph.run, None).await;
        assert_eq!(detail.run.state, WorkflowRunState::Failed);
        assert_eq!(primary_error_code_of(&detail), "ATTEMPT_LOST_WITH_WORKER");
        graph.finish().await;
    }

    /// A run that is evaluated with two failed steps carries the error of the
    /// first of them in node order, whichever step failed first in time.
    #[tokio::test]
    async fn a_run_with_two_failed_steps_carries_the_error_of_the_first_step_in_node_order() {
        let mut graph = HeldGraph::start(
            vec![
                held_task(1, "first", vec![]),
                held_task(2, "second", vec![]),
            ],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        )
        .await;

        graph
            .end_only(
                "second",
                crate::workflow_engine::port_tests::support::TaskHandlerOutcome::fail(
                    "BOOM", "failed",
                ),
            )
            .await;
        graph
            .end_only(
                "first",
                crate::workflow_engine::port_tests::support::TaskHandlerOutcome::fail(
                    "USER_ERR", "failed",
                ),
            )
            .await;
        graph.settle().await;

        let detail = graph.h.read_run(graph.run, None).await;
        assert_eq!(detail.run.state, WorkflowRunState::Failed);
        assert_eq!(primary_error_code_of(&detail), "USER_ERR");
        graph.finish().await;
    }
}

mod unregistered_targets {
    use crate::durable::graph_steps::GraphWakeUpOutcome;
    use crate::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
        GraphTaskNodeSpec,
    };
    use crate::workflow_engine::port_tests::support::GraphTestHarness;
    use perennial_core_model::catalog::QuarantineReason;

    /// The reason that the first wake-up of a run of `node` quarantines the
    /// run with.
    async fn quarantine_reason_of(node: GraphNodeSpec) -> QuarantineReason {
        let mut h = GraphTestHarness::default_harness().await;
        h.register_builder("wf.main", 1, move |_| {
            Ok(GraphBlueprint {
                nodes: vec![node.clone()],
                end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1)]),
            })
        });
        let _run = h.start_graph("wf.main", 1, br#"{}"#).await;
        let (_, outcome) = h.pump_one_wake_up(None).await.expect("a wake-up executed");
        h.teardown().await;
        match outcome {
            GraphWakeUpOutcome::Quarantined { reason, .. } => reason,
            other => panic!("expected a quarantine, got {other:?}"),
        }
    }

    /// A node whose queue or child workflow version the registry does not
    /// hold quarantines the run as a deployment problem of the step start. A
    /// node whose task or child workflow is not among the definitions of the
    /// version is a refused build.
    #[tokio::test]
    async fn a_node_with_a_target_the_registry_lacks_quarantines_the_run() {
        let mut other_queue = GraphTaskNodeSpec::new("t.a");
        other_queue.queue_override = Some("no_such_queue".to_owned());
        let mut other_version = GraphChildNodeSpec::new("wf.child");
        other_version.version = Some(9);
        let cases = [
            (
                GraphNodeSpec::task(1, "n", other_queue, vec![]),
                QuarantineReason::StepStartDeploymentProblem,
            ),
            (
                GraphNodeSpec::child(1, "n", other_version, vec![]),
                QuarantineReason::StepStartDeploymentProblem,
            ),
            (
                GraphNodeSpec::task(1, "n", GraphTaskNodeSpec::new("t.unregistered"), vec![]),
                QuarantineReason::GraphBuildRefused,
            ),
            (
                GraphNodeSpec::child(1, "n", GraphChildNodeSpec::new("wf.unregistered"), vec![]),
                QuarantineReason::GraphBuildRefused,
            ),
        ];
        for (node, expected) in cases {
            let reason = quarantine_reason_of(node.clone()).await;
            assert_eq!(reason, expected, "{node:?}");
        }
    }
}
