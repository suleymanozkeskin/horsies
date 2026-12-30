//! The spans that a wake-up gives to a span sink.

use crate::durable::frontier::{run_durable_wake_up, DurableRunOptions};
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable::wake_up::{
    record_wake_up_crash_or_quarantine, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use chrono::{DateTime, Utc};
use opentelemetry::trace::Status;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendRequest,
    SignalSender, WaitMatchKey,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{StepsRecorded, WakeUpReleaseOutcome};
use perennial_core_telemetry::telemetry::hierarchy::{
    capture_into, parent_span_of_carrier, SpanEvent, SpanRecord, SPAN_EVENT_MAXIMUM,
};
use perennial_core_telemetry::telemetry::log_buffer_in_tests::SharedBuffer;
use perennial_core_telemetry::telemetry::logs::{LogFormat, LogSubscriber};
use serial_test::serial;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const OWN_PROCESS: OwnProcess = OwnProcess::of_module("durable::span_sink_tests", "hs_");

#[test]
fn the_tests_with_a_span_sink_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

fn attribute_of(span: &SpanRecord, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.as_str().into_owned())
}

fn event_attribute_of(event: &SpanEvent, key: &str) -> Option<String> {
    event
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.as_str().into_owned())
}

/// The spans of `captured` that belong to `trace`. The span sink is one
/// per process: the spans of the runs of tests that run at the same time
/// reach it too, so a test reads the trace of its own run only.
fn spans_of_trace(captured: &Mutex<Vec<SpanRecord>>, trace: Uuid) -> Vec<SpanRecord> {
    captured
        .lock()
        .expect("capture")
        .iter()
        .filter(|span| span.trace_id == trace)
        .cloned()
        .collect()
}

/// The trace of the run `run` of `harness`.
async fn trace_of_run(harness: &GraphTestHarness, run: Uuid) -> Uuid {
    harness
        .db
        .client()
        .query_one(
            "SELECT run_trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row")
        .get(0)
}

fn assert_no_sentinel_in_spans(spans: &[SpanRecord], sentinels: &[&str]) {
    for span in spans {
        for sentinel in sentinels {
            for kv in &span.attributes {
                let text = format!("{kv:?}");
                assert!(
                    !text.contains(sentinel),
                    "span attribute carries {sentinel}: {text}"
                );
            }
            for event in &span.events {
                assert!(
                    !event.name.contains(sentinel),
                    "event name carries {sentinel}"
                );
                for kv in &event.attributes {
                    let text = format!("{kv:?}");
                    assert!(
                        !text.contains(sentinel),
                        "event attribute carries {sentinel}: {text}"
                    );
                }
            }
        }
    }
}

fn signal_wait_graph(
    harness: &mut GraphTestHarness,
    workflow: &str,
    signal_name: &str,
    match_key: Option<&str>,
) {
    let signal_name = signal_name.to_owned();
    let match_key_rule = match match_key {
        Some(_) => MatchKeyRule::Required,
        None => MatchKeyRule::NotTaken,
    };
    let match_key = match_key.map_or(WaitMatchKey::NotGiven, WaitMatchKey::of_text);
    harness.register_builder(workflow, 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait",
                GraphSignalWaitNodeSpec {
                    signal_name: signal_name.clone(),
                    match_key_rule,
                    match_key,
                    until: GraphTimerTarget::after_duration(std::time::Duration::from_secs(3_600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
}

async fn send_test_signal(
    harness: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    signal_name: &str,
    payload: &[u8],
    match_key: Option<&str>,
) -> i64 {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: harness.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: signal_name.to_owned(),
        payload: payload.to_vec(),
        match_key: match_key
            .map(|key| SignalMatchKey::Key(key.to_owned()))
            .unwrap_or(SignalMatchKey::NoKey),
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("valid signal");
    let answer = send_signal(&harness.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("signal sent");
    match answer {
        SignalSendAnswer::Accepted { signal_seq, .. } => signal_seq,
        other => panic!("expected an accepted signal, got {other:?}"),
    }
}

fn one_task_graph(harness: &mut GraphTestHarness, workflow: &str) {
    harness.register_builder(workflow, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "echo",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
}

#[tokio::test]
#[serial]
async fn queued_step_task_row_carrier_names_the_step_span_not_the_run() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let mut harness = GraphTestHarness::default_harness().await;
    one_task_graph(&mut harness, "wf.main");
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 50).await;

    let client = harness.db.client();
    let run_row = client
        .query_one(
            "SELECT run_trace_id, run_span_id, trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row");
    let trace: Uuid = run_row.get(0);
    let run_span: i64 = run_row.get(1);
    let caller_trace: Option<Uuid> = run_row.get(2);
    assert!(caller_trace.is_none());
    let step_span: i64 = client
        .query_one(
            "SELECT span_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run],
        )
        .await
        .expect("step row")
        .get(0);
    let task_row = client
        .query_one(
            "SELECT trace_id, trace_carrier FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("task row");
    assert_eq!(task_row.get::<_, Option<Uuid>>(0), Some(trace));
    let carrier: Option<String> = task_row.get(1);
    assert_eq!(parent_span_of_carrier(carrier.as_deref(), trace), step_span);
    assert_ne!(parent_span_of_carrier(carrier.as_deref(), trace), run_span);

    let spans = spans_of_trace(&captured, trace);
    let run_record = spans
        .iter()
        .find(|span| span.span_id == run_span)
        .expect("run span");
    assert_eq!(run_record.parent_span_id, 0);
    assert_eq!(run_record.trace_id, trace);
    let wake_ups: Vec<&SpanRecord> = spans
        .iter()
        .filter(|span| span.name.starts_with("perennial.wake_up."))
        .collect();
    assert!(!wake_ups.is_empty(), "no wake-up span");
    for wake_up in &wake_ups {
        assert_ne!(wake_up.span_id, 0);
        assert_eq!(wake_up.parent_span_id, run_span);
        assert_eq!(wake_up.trace_id, trace);
    }
    let step_record = spans
        .iter()
        .find(|span| span.span_id == step_span)
        .expect("step span");
    assert_eq!(step_record.name, "perennial.step.queued_task");
    assert_eq!(step_record.trace_id, trace);
    assert_eq!(
        attribute_of(step_record, "perennial.step.kind").as_deref(),
        Some("queued_task")
    );
    assert_eq!(
        attribute_of(step_record, "perennial.step.end").as_deref(),
        Some("succeeded")
    );
    assert!(matches!(step_record.status, Status::Unset));
    let opening = wake_ups
        .iter()
        .find(|span| span.span_id == step_record.parent_span_id)
        .expect("the step's opening wake-up span");
    assert_eq!(opening.parent_span_id, run_span);
}

#[tokio::test]
#[serial]
async fn child_run_span_is_under_the_parent_step_span() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let mut harness = GraphTestHarness::default_harness().await;
    harness.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "call",
                perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec::new(
                    "wf.child",
                ),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    one_task_graph(&mut harness, "wf.child");
    let parent = harness.start_graph("wf.main", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 80).await;
    let client = harness.db.client();
    let parent_row = client
        .query_one(
            "SELECT run_trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&parent],
        )
        .await
        .expect("parent run");
    let trace: Uuid = parent_row.get(0);
    let child: Uuid = client
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .expect("child run")
        .get(0);
    let child_row = client
        .query_one(
            "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&child],
        )
        .await
        .expect("child row");
    let parent_step_span: i64 = client
        .query_one(
            "SELECT span_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&parent],
        )
        .await
        .expect("parent step")
        .get(0);
    assert_eq!(child_row.get::<_, Option<Uuid>>(0), Some(trace));
    assert_eq!(child_row.get::<_, Uuid>(2), trace);
    let carrier: Option<String> = child_row.get(1);
    assert_eq!(
        parent_span_of_carrier(carrier.as_deref(), trace),
        parent_step_span
    );
    let spans = captured.lock().expect("capture").clone();
    let child_span = spans
        .iter()
        .find(|span| span.span_id == child_row.get::<_, i64>(3))
        .expect("child run span");
    assert_eq!(child_span.trace_id, trace);
    assert_eq!(child_span.parent_span_id, parent_step_span);
}

#[tokio::test]
#[serial]
async fn a_run_with_no_caller_trace_gets_a_minted_trace_and_keeps_public_trace_id_empty() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _captured = capture_into();
    let mut harness = GraphTestHarness::default_harness().await;
    one_task_graph(&mut harness, "wf.main");
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let row = harness
        .db
        .client()
        .query_one(
            "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row");
    assert_eq!(row.get::<_, Option<Uuid>>(0), None);
    assert_eq!(row.get::<_, Option<String>>(1), None);
    let trace: Uuid = row.get(2);
    assert_ne!(trace, Uuid::nil());
    assert_ne!(row.get::<_, i64>(3), 0);
    let state = harness.read_run(run, None).await;
    assert!(state.run.trace_id.is_none());
}

#[tokio::test]
#[serial]
async fn step_and_wait_spans_name_their_kind_and_end_code() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
    let mut harness = GraphTestHarness::new(cfg).await;
    signal_wait_graph(
        &mut harness,
        "wf.sig",
        "approval",
        Some("match-key-sentinel-7f3a"),
    );
    let run = harness.start_graph("wf.sig", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 10).await;
    let seq = send_test_signal(
        &harness,
        run,
        "wf.sig",
        "approval",
        b"\"payload-sentinel-7f3a\"",
        Some("match-key-sentinel-7f3a"),
    )
    .await;
    assert_eq!(seq, 1);
    let _ = harness.drive_until_quiescent(None, 10).await;

    let client = harness.db.client();
    let run_row = client
        .query_one(
            "SELECT run_trace_id, run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row");
    let trace: Uuid = run_row.get(0);
    let run_span_id: i64 = run_row.get(1);
    let step_row = client
        .query_one(
            "SELECT span_id, wake_up_span_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run],
        )
        .await
        .expect("step row");
    let wait_span_id: i64 = step_row.get(0);
    let opening_wake_up_span_id: i64 = step_row.get(1);
    let wake_ups = client
        .query(
            "SELECT wake_up_generation, span_id FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("wake-up rows");
    assert_eq!(wake_ups.len(), 2, "two wake-ups: open wait, then consume");
    let first_wake_up_span_id: i64 = wake_ups[0].get(1);
    let second_wake_up_span_id: i64 = wake_ups[1].get(1);
    assert_eq!(opening_wake_up_span_id, first_wake_up_span_id);
    assert_ne!(first_wake_up_span_id, second_wake_up_span_id);

    let spans = spans_of_trace(&captured, trace);
    let run_span = spans
        .iter()
        .find(|span| span.span_id == run_span_id)
        .expect("run span");
    assert_eq!(run_span.name, "perennial.workflow.wf.sig");
    assert_eq!(run_span.trace_id, trace);
    assert_eq!(run_span.parent_span_id, 0);
    assert_eq!(run_span.events.len(), 2);
    assert_eq!(run_span.events[0].name, "perennial.signal.accepted");
    assert_eq!(
        event_attribute_of(&run_span.events[0], "perennial.signal.name").as_deref(),
        Some("approval")
    );
    assert_eq!(
        event_attribute_of(&run_span.events[0], "perennial.signal.seq").as_deref(),
        Some("1")
    );
    assert_eq!(
        event_attribute_of(&run_span.events[0], "perennial.signal.delivery").as_deref(),
        Some("delivered")
    );
    assert_eq!(run_span.events[1].name, "perennial.signal.consumed");
    assert_eq!(
        event_attribute_of(&run_span.events[1], "perennial.step.seq").as_deref(),
        Some("1")
    );

    let wait_span = spans
        .iter()
        .find(|span| span.span_id == wait_span_id)
        .expect("wait span");
    assert_eq!(wait_span.name, "perennial.wait.signal_wait");
    assert_eq!(wait_span.trace_id, trace);
    assert_eq!(wait_span.parent_span_id, first_wake_up_span_id);
    assert_ne!(wait_span.parent_span_id, second_wake_up_span_id);
    assert_eq!(
        attribute_of(wait_span, "perennial.wait.kind").as_deref(),
        Some("signal_wait")
    );
    assert_eq!(
        attribute_of(wait_span, "perennial.wait.outcome").as_deref(),
        Some("succeeded")
    );
    assert_eq!(wait_span.events.len(), 1);
    assert_eq!(wait_span.events[0].name, "perennial.signal.consumed");
    assert_eq!(
        event_attribute_of(&wait_span.events[0], "perennial.signal.name").as_deref(),
        Some("approval")
    );
    assert_eq!(
        event_attribute_of(&wait_span.events[0], "perennial.signal.seq").as_deref(),
        Some("1")
    );
    assert!(matches!(wait_span.status, Status::Unset));
    assert!(
        !spans
            .iter()
            .any(|span| span.name == "perennial.step.signal_wait"),
        "a wait has one wait span, not a step span plus a wait span"
    );
    assert_no_sentinel_in_spans(
        &spans,
        &["payload-sentinel-7f3a", "match-key-sentinel-7f3a"],
    );
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn signal_events_are_bounded_and_carry_no_payload() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 300));
    let mut harness = GraphTestHarness::new(cfg).await;
    signal_wait_graph(&mut harness, "wf.sig", "approval", None);
    let run = harness.start_graph("wf.sig", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 10).await;
    for index in 0..70 {
        let payload = format!("\"payload-sentinel-7f3a-{index}\"");
        let seq = send_test_signal(
            &harness,
            run,
            "wf.sig",
            "approval",
            payload.as_bytes(),
            None,
        )
        .await;
        assert_eq!(seq, i64::from(index) + 1);
    }
    let buffer = SharedBuffer::default();
    let subscriber = LogSubscriber::new(LogFormat::Text, tracing::Level::INFO, buffer.clone());
    let _guard = tracing::subscriber::set_default(subscriber);
    let _ = harness.drive_until_quiescent(None, 10).await;
    drop(_guard);

    let client = harness.db.client();
    let run_span_id: i64 = client
        .query_one(
            "SELECT run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row")
        .get(0);
    let spans = captured.lock().expect("capture").clone();
    let run_span = spans
        .iter()
        .find(|span| span.span_id == run_span_id)
        .expect("run span");
    assert_eq!(run_span.events.len(), SPAN_EVENT_MAXIMUM);
    assert!(run_span
        .events
        .iter()
        .any(|event| event.name == "perennial.signal.accepted"));
    assert!(run_span
        .events
        .iter()
        .any(|event| event.name == "perennial.signal.consumed"));
    assert!(run_span
        .events
        .iter()
        .any(|event| event.name == "perennial.signal.not_consumed"));
    assert_eq!(
        buffer.text().matches("span event limit").count(),
        1,
        "one warning above the bound: {}",
        buffer.text()
    );
    assert_no_sentinel_in_spans(&spans, &["payload-sentinel-7f3a"]);
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn worker_ended_wake_up_span_ends_once() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let mut harness = GraphTestHarness::default_harness().await;
    one_task_graph(&mut harness, "wf.main");
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let begun = harness.begin_next_wake_up_of("wf.main").await;
    let outcome = record_wake_up_crash_or_quarantine(
        &harness.pool,
        StatementLog::Off,
        &WakeUpCrashRecordRequest {
            workflow_run_id: run,
            retention_class_id: harness.workflow_class_id,
            worker_id: harness.ids.worker_id,
            claim_generation: begun.claim_generation,
            crash_limit: 1,
            failure: WakeUpFailureKind::UnblamedSeatEnd {
                ended_how: SeatEndCode::WorkerLost,
                exit: None,
                steps_recorded: StepsRecorded::Known(0),
                next_due_at: None,
                next_route_id: None,
            },
        },
    )
    .await
    .expect("release the wake-up");
    assert_eq!(outcome, WakeUpReleaseOutcome::Released);
    let _ = harness.drive_until_quiescent(None, 20).await;
    let client = harness.db.client();

    let run_span_id: i64 = client
        .query_one(
            "SELECT run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row")
        .get(0);
    let wake_ups = client
        .query(
            "SELECT wake_up_generation, span_id, ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("wake-up rows");
    assert!(wake_ups.len() >= 2);
    assert_eq!(wake_ups[0].get::<_, i16>(2), 10, "the worker-lost end fact");
    let spans = captured.lock().expect("capture").clone();
    assert_eq!(
        spans
            .iter()
            .filter(|span| span.span_id == run_span_id)
            .count(),
        1,
        "the run span is emitted once"
    );
    for (index, row) in wake_ups.iter().enumerate() {
        let span_id: i64 = row.get(1);
        let ended_how: i16 = row.get(2);
        let found: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| span.span_id == span_id)
            .collect();
        assert_eq!(found.len(), 1, "wake-up {index} has one span");
        let wake_up = found[0];
        assert_eq!(wake_up.parent_span_id, run_span_id);
        if ended_how == 10 {
            assert_eq!(
                attribute_of(wake_up, "perennial.wake_up.end").as_deref(),
                Some("worker_lost")
            );
            assert!(matches!(wake_up.status, Status::Error { .. }));
        }
    }
    harness.teardown().await;
}

async fn steal_queue_claim(harness: &GraphTestHarness, run: Uuid) {
    let client = harness.db.client();
    let generation: i64 = client
        .query_one(
            "SELECT nextval('perennial.perennial_claim_generation')",
            &[],
        )
        .await
        .expect("take a generation")
        .get(0);
    let changed = client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET claim_generation = $2 \
             WHERE workflow_run_id = $1 AND state = 2",
            &[&run, &generation],
        )
        .await
        .expect("change the queue claim");
    assert_eq!(changed, 1, "the queue entry is claimed");
}

#[tokio::test]
#[serial]
async fn a_lost_claim_graph_end_answers_lost_claim_with_a_sink_installed() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _captured = capture_into();
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.f1").with_signal("approval", 4));
    let mut harness = GraphTestHarness::new(cfg).await;
    signal_wait_graph(&mut harness, "wf.f1", "approval", None);
    let run = harness.start_graph("wf.f1", 1, b"{}").await;
    let _seq = send_test_signal(&harness, run, "wf.f1", "approval", b"\"x\"", None).await;
    let begun = harness.begin_next_wake_up_of("wf.f1").await;
    steal_queue_claim(&harness, run).await;
    let outcome = execute_graph_wake_up(
        &harness.pool,
        StatementLog::Off,
        None,
        &begun,
        &harness.builders,
        harness.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the lost claim is an outcome, not an error");
    assert!(
        matches!(outcome, GraphWakeUpOutcome::LostClaim),
        "expected LostClaim, got {outcome:?}"
    );
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn a_lost_claim_durable_end_answers_lost_claim_with_a_sink_installed() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _captured = capture_into();
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("wf.f1_durable")
    });
    let harness = GraphTestHarness::new(cfg).await;
    let run = harness.start_graph("wf.f1_durable", 1, b"{}").await;
    let begun = harness.begin_next_wake_up_of("wf.f1_durable").await;
    steal_queue_claim(&harness, run).await;
    let report = run_durable_wake_up(
        Arc::clone(&harness.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(harness.db.url()),
        |_ctx| Box::pin(async { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
    )
    .await
    .expect("the lost claim is an outcome, not an error");
    assert_eq!(report.outcome, DurableTurnOutcome::LostClaim);
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn wake_up_and_step_spans_are_emitted_before_the_run_ends() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.f3").with_signal("approval", 4));
    let mut harness = GraphTestHarness::new(cfg).await;
    harness.register_builder("wf.f3", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "echo", GraphTaskNodeSpec::new("t.echo"), vec![]),
                GraphNodeSpec::signal_wait(
                    2,
                    "wait",
                    GraphSignalWaitNodeSpec {
                        signal_name: "approval".to_owned(),
                        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                        match_key:
                            perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                        until: GraphTimerTarget::after_duration(std::time::Duration::from_secs(
                            3_600,
                        )),
                        publish_as: None,
                    },
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = harness.start_graph("wf.f3", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 40).await;
    let state: i16 = harness
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run row")
        .get(0);
    assert!((1..=6).contains(&state), "the run is open, state {state}");
    let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
    assert!(
        !spans
            .iter()
            .any(|span| span.name.starts_with("perennial.workflow.")),
        "the run has not ended"
    );
    assert!(
        spans
            .iter()
            .any(|span| span.name.starts_with("perennial.wake_up.")),
        "a wake-up span is present before run end"
    );
    let step_spans: Vec<&SpanRecord> = spans
        .iter()
        .filter(|span| span.name == "perennial.step.queued_task")
        .collect();
    assert_eq!(step_spans.len(), 1, "the ended task step has one span");
    assert_eq!(
        attribute_of(step_spans[0], "perennial.step.end").as_deref(),
        Some("succeeded")
    );
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn skipped_step_without_started_at_has_a_span_and_failed_steps_carry_error_type() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let mut harness = GraphTestHarness::default_harness().await;
    harness.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "boom"));
    harness.on_task("t.a", |_| TaskHandlerOutcome::ok_bytes(b"never"));
    harness.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "bad", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    2,
                    "skipped",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 40).await;
    let skipped_started: Option<DateTime<Utc>> = harness
        .db
        .client()
        .query_one(
            "SELECT started_at FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 2",
            &[&run],
        )
        .await
        .expect("skipped step row")
        .get(0);
    assert!(
        skipped_started.is_none(),
        "the skipped step has no started_at"
    );
    let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
    let run_span = spans
        .iter()
        .find(|span| span.name == "perennial.workflow.wf.main")
        .expect("run span");
    assert!(matches!(run_span.status, Status::Error { .. }));
    assert_eq!(
        attribute_of(run_span, "error.type").as_deref(),
        Some("failed")
    );
    let failed_step = spans
        .iter()
        .find(|span| attribute_of(span, "perennial.step.seq").as_deref() == Some("1"))
        .expect("failed step span");
    assert!(matches!(failed_step.status, Status::Error { .. }));
    assert_eq!(
        attribute_of(failed_step, "error.type").as_deref(),
        Some("failed")
    );
    let skipped: Vec<&SpanRecord> = spans
        .iter()
        .filter(|span| attribute_of(span, "perennial.step.seq").as_deref() == Some("2"))
        .collect();
    assert_eq!(skipped.len(), 1, "the skipped step has one span");
    assert_eq!(
        attribute_of(skipped[0], "perennial.step.end").as_deref(),
        Some("skipped")
    );
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn deadline_immediate_failure_with_no_started_at_has_a_step_span() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.late"));
    let mut harness = GraphTestHarness::new(cfg).await;
    harness.register_builder("wf.late", 1, |_| {
        let mut spec = GraphTaskNodeSpec::new("t.echo");
        spec.deadline = Some(
            perennial_core_store::history::enqueue::TaskSendDeadline::At {
                instant: chrono::DateTime::from_timestamp(1, 0).expect("a past time"),
                scope: perennial_core_model::core::task::DeadlineScope::BeforeFirstAttempt,
            },
        );
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "late", spec, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = harness.start_graph("wf.late", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 10).await;
    let started: Option<DateTime<Utc>> = harness
        .db
        .client()
        .query_one(
            "SELECT started_at FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run],
        )
        .await
        .expect("step row")
        .get(0);
    assert!(started.is_none(), "the immediate failure has no started_at");
    let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
    let step = spans
        .iter()
        .find(|span| span.name == "perennial.step.queued_task")
        .expect("the immediate failure step span");
    assert_eq!(
        attribute_of(step, "perennial.step.end").as_deref(),
        Some("failed")
    );
    assert!(matches!(step.status, Status::Error { .. }));
    assert_eq!(attribute_of(step, "error.type").as_deref(), Some("failed"));
    harness.teardown().await;
}

#[tokio::test]
#[serial]
async fn wait_span_events_are_capped_at_128_with_one_warning() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let captured = capture_into();
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 300));
    let mut harness = GraphTestHarness::new(cfg).await;
    signal_wait_graph(&mut harness, "wf.sig", "approval", None);
    let run = harness.start_graph("wf.sig", 1, b"{}").await;
    let _ = harness.drive_until_quiescent(None, 10).await;
    for index in 0..128 {
        let payload = format!("\"payload-{index}\"");
        let seq = send_test_signal(
            &harness,
            run,
            "wf.sig",
            "approval",
            payload.as_bytes(),
            None,
        )
        .await;
        assert_eq!(seq, i64::from(index) + 1);
    }
    harness
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_workflow_run_signals \
             SET consumed_by_step_seq = 1 \
             WHERE workflow_run_id = $1 AND retention_class_id = $2",
            &[&run, &harness.workflow_class_id],
        )
        .await
        .expect("seed 128 consumed signals of the wait step");
    let _ = send_test_signal(&harness, run, "wf.sig", "approval", b"\"resolving\"", None).await;
    let buffer = SharedBuffer::default();
    let subscriber = LogSubscriber::new(LogFormat::Text, tracing::Level::INFO, buffer.clone());
    let guard = tracing::subscriber::set_default(subscriber);
    let _ = harness.drive_until_quiescent(None, 20).await;
    drop(guard);
    let wait_span_id: i64 = harness
        .db
        .client()
        .query_one(
            "SELECT span_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1",
            &[&run],
        )
        .await
        .expect("wait step row")
        .get(0);
    let spans = captured.lock().expect("capture").clone();
    let wait_span = spans
        .iter()
        .find(|span| span.span_id == wait_span_id)
        .expect("wait span");
    assert_eq!(wait_span.events.len(), SPAN_EVENT_MAXIMUM);
    assert_eq!(
        buffer
            .text()
            .matches("the wait step has more signal events than the span event limit")
            .count(),
        1,
        "one warning above the wait span bound: {}",
        buffer.text()
    );
    harness.teardown().await;
}
