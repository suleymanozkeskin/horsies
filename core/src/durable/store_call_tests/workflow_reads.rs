//! The tests of `broker::workflow_reads` that use the layer durable.

use perennial_core_model::catalog::{CancelCause, EndingTaskPolicy};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_steps, WorkflowRunLocation, WorkflowStepOutcomeRead, WorkflowStepState,
    WorkflowStepsReadOutcome,
};
use perennial_core_store::history::reads::detail::DecodedValue;

/// `read_workflow_steps` batches all signal payload reads into 1 query and
/// all cancelled task work-end resolutions into 1 query (was 3*N and 2*N+).
#[tokio::test]
async fn read_workflow_steps_batches_signal_payloads_and_cancelled_task_causes() {
    use std::time::Duration;

    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_model::core::keys::MatchKeyRule;
    use perennial_core_store::history::identity::uuid7::mint_workflow_id;
    use perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
        GraphTaskNodeSpec, GraphTimerTarget,
    };
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    use perennial_core_store::workflow_engine::signals::{
        prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
        WaitMatchKey,
    };

    const WF: &str = "wf.steps_batch_reads";
    const SIG: &str = "sig.item";
    let cfg =
        HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(WF).with_signal(SIG, 16));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(WF, 1, |_| {
        let mut nodes = Vec::new();
        let mut end = Vec::new();
        for i in 1..=5 {
            let wait = GraphSignalWaitNodeSpec {
                signal_name: SIG.to_owned(),
                match_key_rule: MatchKeyRule::NotTaken,
                match_key: WaitMatchKey::NotGiven,
                until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
                publish_as: None,
            };
            nodes.push(GraphNodeSpec::signal_wait(
                i,
                format!("sig{i}"),
                wait,
                vec![],
            ));
            end.push(GraphEdge::ended(i));
        }
        for i in 6..=10 {
            nodes.push(GraphNodeSpec::task(
                i,
                format!("task{i}"),
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            ));
            end.push(GraphEdge::ended(i));
        }
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(None, end),
        })
    });

    async fn run_wake_up(h: &GraphTestHarness, wf: &str) {
        let begun = h.begin_next_wake_up_of(wf).await;
        let _ = crate::durable::graph_steps::execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
        .await
        .expect("graph wake-up");
    }

    let run = h.start_graph(WF, 1, b"{}").await;
    run_wake_up(&h, WF).await;
    for i in 1..=5 {
        let req = SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: h.workflow_class_id,
            },
            expected: ExpectedWorkflowRun::named(WF.to_owned()),
            signal_name: SIG.to_owned(),
            payload: format!("{{\"n\":{i}}}").into_bytes(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("request id"),
        };
        let prepared = prepare_signal(req, SignalSender::Caller).expect("prepare signal");
        let _ = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("send signal");
    }
    run_wake_up(&h, WF).await;
    h.command_applies(
        run,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    run_wake_up(&h, WF).await;

    let capture = perennial_core_store::test_support::LogCapture::new();
    let outcome = {
        let _installed = capture.set_default();
        read_workflow_steps(
            &h.pool,
            StatementLog::Info,
            run,
            Some(h.workflow_class_id),
            None,
        )
        .await
        .expect("read_workflow_steps succeeds")
    };
    let WorkflowStepsReadOutcome::Found(steps) = outcome else {
        panic!("expected Found steps, got {outcome:?}");
    };
    assert_eq!(steps.len(), 10);
    for (idx, step) in steps.iter().enumerate() {
        if idx < 5 {
            let expected = format!("{{\"n\":{}}}", idx + 1).into_bytes();
            assert_eq!(step.state, WorkflowStepState::Succeeded);
            assert!(
                matches!(
                    &step.outcome,
                    Some(WorkflowStepOutcomeRead::SignalConsumed {
                        payload: Some(DecodedValue::Decoded(bytes)),
                        ..
                    }) if bytes == &expected
                ),
                "expected SignalConsumed payload {expected:?}, got {:?}",
                step.outcome
            );
        } else {
            assert_eq!(step.state, WorkflowStepState::Cancelled);
            assert_eq!(
                step.outcome,
                Some(WorkflowStepOutcomeRead::Cancelled {
                    cause: CancelCause::CancelledByWorkflowEnding,
                })
            );
        }
    }
    let count_stmt = |name: &str| {
        capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| event.field("statement") == Some(name))
            .count()
    };
    assert_eq!(
        count_stmt("workflow_reads_signal_payloads_batch"),
        1,
        "all 5 signal payloads must be loaded in 1 batched query (was 5)"
    );
    assert_eq!(count_stmt("workflow_reads_signal_payload"), 0);
    assert_eq!(
        count_stmt("workflow_reads_cancelled_task_end_causes"),
        1,
        "all 5 cancelled task causes must be resolved in 1 batched query (was 5+)"
    );
    assert_eq!(count_stmt("end_hooks_read_step_end"), 0);
    assert_eq!(count_stmt("workflow_reads_hold_leaf"), 0);

    h.teardown().await;
}
