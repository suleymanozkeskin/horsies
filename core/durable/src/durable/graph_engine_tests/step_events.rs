//! Live PostgreSQL tests of the two workflow run events of the step engine: the change of a step with no task run, and an inbox item dropped as a duplicate.

use crate::durable::graph_steps::execute_graph_wake_up;
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use chrono::{TimeDelta, Utc};
use perennial_core_model::catalog::{WorkflowEventKind, WorkflowRunState};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::{
    StepSelector, WorkflowRunEventRecord, WorkflowStepReadOutcome, WorkflowStepState,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use serde_json::json;

/// The events of `kind` among `events`.
fn events_of(
    events: &[WorkflowRunEventRecord],
    kind: WorkflowEventKind,
) -> Vec<&WorkflowRunEventRecord> {
    events.iter().filter(|event| event.kind == kind).collect()
}

/// The stored step state of a step that succeeded.
const STEP_SUCCEEDED: i16 = 4;

#[tokio::test]
async fn a_sleep_step_that_ends_writes_its_change_and_a_task_step_writes_none() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("done")));
    let past_instant = Utc::now() - TimeDelta::minutes(5);
    h.register_builder("wf.main", 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(
                    1,
                    "past_sleep",
                    GraphTimerTarget::until(past_instant),
                    vec![],
                ),
                GraphNodeSpec::task(
                    2,
                    "after_sleep",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;

    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Completed
    );
    let events = h.read_events(run_id).await;
    let changes = events_of(&events, WorkflowEventKind::NonTaskStepChange);
    assert!(!changes.is_empty(), "the sleep step changed its state");
    assert!(
        changes.iter().all(|event| event.step_seq == Some(1)),
        "only the sleep step is a step with no task run: {changes:?}"
    );
    assert_eq!(
        changes.last().and_then(|event| event.code),
        Some(STEP_SUCCEEDED),
        "the last change is the end of the sleep"
    );
    let generation = changes
        .iter()
        .map(|event| event.data.as_deref().map(<[u8]>::len))
        .collect::<Vec<_>>();
    assert!(
        generation.iter().all(|length| *length == Some(10)),
        "the data of each change is the 8 bytes of the wake-up generation and the 2 bytes of the step kind"
    );
    h.teardown().await;
}

/// The stored kind of a step that a task run carries, as the last two bytes
/// of the data of its change.
const TASK_STEP_KIND_BYTES: [u8; 2] = [0, 1];

/// The step changes of `run_id`: the step, its state after the change, and
/// the two bytes of its kind.
async fn step_changes_of(
    h: &GraphTestHarness,
    run_id: uuid::Uuid,
) -> Vec<(Option<i32>, Option<i16>, Vec<u8>)> {
    events_of(
        &h.read_events(run_id).await,
        WorkflowEventKind::NonTaskStepChange,
    )
    .into_iter()
    .map(|event| {
        let data = event.data.as_deref().expect("a step change has data");
        (event.step_seq, event.code, data[8..].to_vec())
    })
    .collect()
}

/// The state of the step `node_id`, and whether a task run was made for it.
async fn state_and_task_run_of(
    h: &GraphTestHarness,
    run_id: uuid::Uuid,
    node_id: &str,
) -> (WorkflowStepState, bool) {
    match h
        .read_step(run_id, &StepSelector::ByNodeId(node_id.to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => (step.state, step.task_run_id.is_some()),
        other => panic!("expected Found {node_id}, got {other:?}"),
    }
}

/// A skipped task step never gets a task run, so no task run event tells its
/// end: the run writes the change. The failed step before it has a task run,
/// so the run writes nothing for it.
#[tokio::test]
async fn a_skipped_task_step_writes_its_end_and_a_step_with_a_task_run_writes_none() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::fail("BOOM", "the first step fails")
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "fails", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "skipped",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(2)]),
        })
    });
    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        state_and_task_run_of(&h, run_id, "fails").await,
        (WorkflowStepState::Failed, true)
    );
    assert_eq!(
        state_and_task_run_of(&h, run_id, "skipped").await,
        (WorkflowStepState::Skipped, false)
    );

    assert_eq!(
        step_changes_of(&h, run_id).await,
        [(
            Some(2),
            Some(WorkflowStepState::Skipped as i16),
            TASK_STEP_KIND_BYTES.to_vec()
        )]
    );
    h.teardown().await;
}

/// A full limit that refuses fails the task step before a task run is made:
/// the run writes the change. The step that has the place is open and has a
/// task run, so the run writes nothing for it.
#[tokio::test]
async fn a_task_step_that_a_full_run_limit_refuses_writes_its_end() {
    let config = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "lim.refuse".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task(
            "t.limited",
            Some(RunLimitBinding {
                limit_name: "lim.refuse".to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        );
    let mut h = GraphTestHarness::new(config).await;
    h.on_task("t.limited", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "placed", GraphTaskNodeSpec::new("t.limited"), vec![]),
                GraphNodeSpec::task(2, "refused", GraphTaskNodeSpec::new("t.limited"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(2)]),
        })
    });
    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 30).await;
    assert_eq!(
        state_and_task_run_of(&h, run_id, "placed").await,
        (WorkflowStepState::Started, true)
    );
    assert_eq!(
        state_and_task_run_of(&h, run_id, "refused").await,
        (WorkflowStepState::Failed, false)
    );

    assert_eq!(
        step_changes_of(&h, run_id).await,
        [(
            Some(2),
            Some(WorkflowStepState::Failed as i16),
            TASK_STEP_KIND_BYTES.to_vec()
        )]
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_inbox_item_for_a_step_that_already_ended_is_dropped_with_an_event() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!({"v": 1})));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only_step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("claimed step task");
    h.finish_running_attempt(
        &running,
        TaskHandlerOutcome::ok_json(&json!({"v": 1})),
        None,
    )
    .await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ( \
                 $1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, 1, \
                 1::smallint, 1::smallint, NULL, NULL, NULL \
             )",
            &[&run_id],
        )
        .await
        .expect("write the second copy of the step end");
    assert_eq!(written, 1);

    let _ = h.drive_until_quiescent(None, 20).await;

    assert_eq!(
        h.read_run(run_id, None).await.run.state,
        WorkflowRunState::Completed
    );
    let events = h.read_events(run_id).await;
    let dropped = events_of(&events, WorkflowEventKind::DuplicateInboxDropped);
    assert_eq!(dropped.len(), 1, "one copy is dropped: {events:?}");
    assert_eq!(dropped[0].step_seq, Some(1));
    assert_eq!(dropped[0].code, Some(1), "the inbox kind 'step ended'");
    h.teardown().await;
}

/// An inbox item of kind 1 or kind 3 that names a step of the graph run with
/// no step row is a history contract error, not an item that the wake-up
/// skips.
#[tokio::test]
async fn an_inbox_item_of_either_end_kind_for_an_unknown_step_fails_loud() {
    for kind in [1_i16, 3_i16] {
        let mut h = GraphTestHarness::default_harness().await;
        h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!({"v": 1})));
        h.register_builder("wf.main", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "only_step",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
        let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
        let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
        let running = h
            .claim_and_begin_one_task()
            .await
            .expect("claimed step task");
        h.finish_running_attempt(
            &running,
            TaskHandlerOutcome::ok_json(&json!({"v": 1})),
            None,
        )
        .await;
        let client = perennial_core_store::test_support::connect(h.db.url()).await;
        client
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                     workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                     kind, outcome_kind, command, fact_kind, ending_task_policy \
                 ) VALUES ( \
                     $1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, 999, \
                     $2::smallint, 1::smallint, NULL, NULL, NULL \
                 )",
                &[&run_id, &kind],
            )
            .await
            .expect("write the inbox item of an unknown step");
        let begun = h.begin_next_wake_up_of("wf.main").await;
        let result = Box::pin(execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ))
        .await;
        match result {
            Err(BrokerError::ReadContract(breach)) => {
                let text = breach.to_string();
                assert!(text.contains("999"), "{text}");
                assert!(text.contains(&format!("kind {kind}")), "{text}");
            }
            other => panic!("expected a broken contract, got {other:?}"),
        }
        h.teardown().await;
    }
}
