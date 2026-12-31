//! Live tests of the read of a workflow view, on a migrated database with durable function runs and graph runs that the engine drives.

use crate::durable::frontier::DurableContext;
use crate::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::run_end::{durable_spec, send_test_signal};
use perennial_core_model::core::value_codec::{decode_stored_bytes, CodecRole, CodecRoot};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::workflow_view::{
    read_workflow_view, NewestRows, OpenWaitFacts, StepFacts, WorkflowView, WorkflowViewBounds,
};
use perennial_core_store::broker::published_values::{NamedPublishedValue, StoredPublishedForm};
use perennial_core_store::broker::workflow_reads::{
    WorkflowAbsenceReason, WorkflowReadOutcome, WorkflowRunLocation, WorkflowStepKind,
    WorkflowStepState,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::signals::{
    SignalDelivery, SignalMatchKey, SignalSendAnswer,
};
use std::time::Duration;
use uuid::Uuid;

const HOUR: Duration = Duration::from_secs(3_600);

const BOUNDS: WorkflowViewBounds = WorkflowViewBounds {
    steps_after: 0,
    newest_rows: 10,
    published_value_bytes: 1_024,
};

/// `dur.order` publishes `stage` and takes the signals `approval` and `note`.
/// `wf.order` is a graph that publishes `decision` and takes `approval`.
async fn fixture() -> GraphTestHarness {
    let durable = durable_spec("dur.order")
        .with_signal("approval", 10)
        .with_signal("note", 10)
        .with_published_value("stage");
    let graph = WorkflowSpecConfig::graph("wf.order")
        .with_signal("approval", 10)
        .with_published_value("decision");
    let config = HarnessConfig::default()
        .with_workflow(durable)
        .with_workflow(graph);
    GraphTestHarness::new(config).await
}

fn location(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

async fn view_with(h: &GraphTestHarness, run: Uuid, bounds: WorkflowViewBounds) -> WorkflowView {
    let root = CodecRoot::workflow_run(run);
    match read_workflow_view(&h.pool, StatementLog::Off, location(h, run), root, bounds)
        .await
        .expect("the view reads")
    {
        WorkflowReadOutcome::Found(view) => view,
        WorkflowReadOutcome::Absent(reason) => panic!("run {run} is absent: {reason:?}"),
    }
}

/// Publishes `stage` and waits for the signal `approval`, `rounds` times.
async fn order_rounds(
    ctx: &mut DurableContext,
    rounds: usize,
) -> Result<DurableBodyResult, crate::durable::DurableBodyError> {
    let approval = WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    for round in 0..rounds {
        ctx.publish("stage", format!("\"round {round}\"").as_bytes())
            .await?;
        let _answer = ctx
            .wait_first(
                std::slice::from_ref(&approval),
                WaitUntil::Bound(GraphTimerTarget::after_duration(HOUR)),
            )
            .await?;
    }
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

fn ten_rounds(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(order_rounds(ctx, 10))
}

async fn send(h: &GraphTestHarness, run: Uuid, workflow: &str, name: &str) -> SignalDelivery {
    match send_test_signal(h, run, workflow, name, b"\"a payload\"").await {
        Ok(SignalSendAnswer::Accepted { delivery, .. }) => delivery,
        other => panic!("the signal {name} is accepted: {other:?}"),
    }
}

/// Runs the next turn of `dur.order`, which waits again.
async fn turn(h: &GraphTestHarness) {
    let report = h.durable_turn_of("dur.order", ten_rounds).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "the turn waits: {:?}",
        report.outcome
    );
}

/// A run of `dur.order` that `rounds` signals moved on, with an open wait.
async fn order_after(h: &GraphTestHarness, rounds: usize) -> Uuid {
    let run = h.start_graph("dur.order", 1, b"{}").await;
    turn(h).await;
    for _ in 0..rounds {
        assert_eq!(
            send(h, run, "dur.order", "approval").await,
            SignalDelivery::Delivered
        );
        turn(h).await;
    }
    run
}

/// The first segment of a run: it publishes twice and goes on in a new one.
async fn two_stages_and_a_new_segment(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, crate::durable::DurableBodyError> {
    for stage in ["\"packed\"", "\"sent\""] {
        ctx.publish("stage", stage.as_bytes()).await?;
    }
    ctx.new_segment(b"{}".to_vec(), None)
}

fn first_segment(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(two_stages_and_a_new_segment(ctx))
}

/// The steps of an ended segment stay in the record, and the positions go on.
/// The view holds the steps after the position that the caller gives.
#[tokio::test]
async fn the_view_holds_the_steps_after_the_ended_segments() {
    let h = fixture().await;
    let run = h.start_graph("dur.order", 1, b"{}").await;
    let seam = h.durable_turn_of("dur.order", first_segment).await;
    assert!(
        matches!(seam.outcome, DurableTurnOutcome::NewSegment { .. }),
        "{:?}",
        seam.outcome
    );
    turn(&h).await;
    let positions =
        |view: WorkflowView| -> Vec<i32> { view.steps.iter().map(|step| step.step_seq).collect() };
    let current = WorkflowViewBounds {
        steps_after: 2,
        ..BOUNDS
    };

    assert_eq!(positions(view_with(&h, run, BOUNDS).await), [1, 2, 3, 4]);
    assert_eq!(positions(view_with(&h, run, current).await), [3, 4]);
    h.teardown().await;
}

fn kinds_and_states(steps: &[StepFacts]) -> Vec<(i32, WorkflowStepKind, WorkflowStepState)> {
    steps
        .iter()
        .map(|step| (step.step_seq, step.kind, step.state))
        .collect()
}

/// The JSON text of a loaded published value and the role that reads it.
fn loaded_text(value: &NamedPublishedValue) -> (String, CodecRole) {
    match &value.form {
        StoredPublishedForm::Loaded { stored, context } => {
            let plain = decode_stored_bytes(None, stored, context).expect("a plain value");
            (
                String::from_utf8(plain).expect("the JSON text of the value"),
                context.role,
            )
        }
        StoredPublishedForm::AboveAskedSize { stored_bytes } => {
            panic!("{} has {stored_bytes} bytes and is not loaded", value.name)
        }
        StoredPublishedForm::WorkEndGone { task_run_id } => {
            panic!("{} lost the end of the task run {task_run_id}", value.name)
        }
    }
}

#[tokio::test]
async fn the_view_of_a_durable_run_holds_its_steps_turns_signals_wait_and_published_value() {
    use WorkflowStepKind::{PublishedValue, WaitForFirst};
    use WorkflowStepState::{Started, Succeeded};
    let h = fixture().await;
    let run = order_after(&h, 1).await;
    assert_eq!(
        send(&h, run, "dur.order", "note").await,
        SignalDelivery::Buffered
    );

    let view = view_with(&h, run, BOUNDS).await;

    assert_eq!(
        kinds_and_states(&view.steps),
        vec![
            (1, PublishedValue, Succeeded),
            (2, WaitForFirst, Succeeded),
            (3, PublishedValue, Succeeded),
            (4, WaitForFirst, Started),
        ]
    );
    let [wait] = view.open_waits.as_slice() else {
        panic!("one open wait: {:?}", view.open_waits);
    };
    assert_eq!((wait.step_seq, wait.kind), (4, WaitForFirst));
    assert_eq!(wait.signal_names, ["approval"]);
    assert_eq!(wait.due_at, view.steps[3].due_at);
    assert!(wait.due_at.is_some(), "the wait gives up after an hour");
    let signals: Vec<_> = view
        .signals
        .rows
        .iter()
        .map(|signal| {
            (
                signal.name.as_str(),
                signal.delivery,
                signal.consumed_by_step_seq,
            )
        })
        .collect();
    assert_eq!(
        signals,
        vec![
            ("approval", SignalDelivery::Delivered, Some(2)),
            ("note", SignalDelivery::Buffered, None),
        ]
    );
    assert_eq!(view.wake_ups.rows.len(), 2, "{:?}", view.wake_ups);
    let [stage] = view.published_values.as_slice() else {
        panic!("one published value: {:?}", view.published_values);
    };
    assert_eq!((stage.name.as_str(), stage.publish_count), ("stage", 2));
    assert_eq!(
        loaded_text(stage),
        ("\"round 1\"".to_owned(), CodecRole::PublishedValue)
    );
    assert!(view.run_hooks.is_empty(), "the version declares no hook");
    h.teardown().await;
}

/// A graph whose first two nodes wait: for a signal that it publishes, and
/// for a sleep. Its third node fails. The run stays open while a node waits.
fn order_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::signal_wait(
                1,
                "approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(HOUR),
                    publish_as: Some("decision".to_owned()),
                },
                vec![],
            ),
            GraphNodeSpec::sleep(2, "nap", GraphTimerTarget::after_duration(HOUR), vec![]),
            GraphNodeSpec::task(3, "charge", GraphTaskNodeSpec::new("t.fail"), vec![]),
        ],
        end: GraphEndRule::all_of(
            None,
            vec![
                GraphEdge::succeeded(1),
                GraphEdge::succeeded(2),
                GraphEdge::ended(3),
            ],
        ),
    }
}

#[tokio::test]
async fn the_view_of_a_graph_names_the_error_of_a_failed_node_and_what_each_wait_takes() {
    let mut h = fixture().await;
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "the card is refused")
    });
    h.register_builder("wf.order", 1, |_| Ok(order_graph()));
    let run = h.start_graph("wf.order", 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 40).await;

    let waiting = view_with(&h, run, BOUNDS).await;
    let _delivery = send(&h, run, "wf.order", "approval").await;
    let _report = h.drive_until_quiescent(None, 40).await;
    let approved = view_with(&h, run, BOUNDS).await;

    let codes: Vec<_> = waiting
        .steps
        .iter()
        .map(|step| (step.step_seq, step.error_code.as_deref()))
        .collect();
    assert!(codes.contains(&(3, Some("USER_ERR"))), "{codes:?}");
    assert!(codes.contains(&(1, None)), "{codes:?}");
    let waits: Vec<_> = waiting
        .open_waits
        .iter()
        .map(|wait: &OpenWaitFacts| (wait.step_seq, wait.kind, wait.signal_names.clone()))
        .collect();
    assert_eq!(
        waits,
        vec![
            (1, WorkflowStepKind::SignalWait, vec!["approval".to_owned()]),
            (2, WorkflowStepKind::Sleep, Vec::new()),
        ]
    );
    assert!(waiting.published_values.is_empty());
    let [decision] = approved.published_values.as_slice() else {
        panic!("one published value: {:?}", approved.published_values);
    };
    assert_eq!(decision.name, "decision");
    assert_eq!(
        loaded_text(decision),
        ("\"a payload\"".to_owned(), CodecRole::SignalPayload),
        "a published signal keeps the codec role of a payload"
    );
    h.teardown().await;
}

fn generations(view: &WorkflowView) -> Vec<i64> {
    view.wake_ups
        .rows
        .iter()
        .map(|row| row.generation)
        .collect()
}

#[tokio::test]
async fn the_view_holds_the_newest_rows_in_time_order_and_says_when_older_ones_exist() {
    let h = fixture().await;
    let run = order_after(&h, 2).await;
    let _delivery = send(&h, run, "dur.order", "note").await;
    let every = view_with(&h, run, BOUNDS).await;
    let bounded = |newest_rows: usize| WorkflowViewBounds {
        newest_rows,
        ..BOUNDS
    };

    let exact = view_with(&h, run, bounded(3)).await;
    let cut = view_with(&h, run, bounded(2)).await;

    assert_eq!(generations(&every).len(), 3);
    assert!(generations(&every).is_sorted(), "{:?}", generations(&every));
    assert_eq!(exact, every, "three rows of each list fit a bound of three");
    assert!(!exact.wake_ups.older_left_out && !exact.signals.older_left_out);
    assert_eq!(generations(&cut), generations(&every)[1..]);
    assert!(cut.wake_ups.older_left_out);
    assert_eq!(
        cut.signals,
        NewestRows {
            rows: every.signals.rows[1..].to_vec(),
            older_left_out: true,
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_above_the_asked_size_gives_its_size_and_no_bytes() {
    let h = fixture().await;
    let run = order_after(&h, 0).await;
    let stored_bytes = "\"round 0\"".len() + 1;
    let asked = |published_value_bytes: usize| WorkflowViewBounds {
        published_value_bytes,
        ..BOUNDS
    };

    let at_the_size = view_with(&h, run, asked(stored_bytes)).await;
    let below_it = view_with(&h, run, asked(stored_bytes - 1)).await;

    assert_eq!(
        loaded_text(&at_the_size.published_values[0]).0,
        "\"round 0\""
    );
    assert_eq!(
        below_it.published_values[0].form,
        StoredPublishedForm::AboveAskedSize { stored_bytes }
    );
    h.teardown().await;
}

/// The statements that one view of `run` sends on a warm pool.
async fn statements_of_a_view(h: &GraphTestHarness, run: Uuid) -> u64 {
    let _warm = view_with(h, run, BOUNDS).await;
    let before = h.pool.statements_sent();
    let _view = view_with(h, run, BOUNDS).await;
    h.pool.statements_sent() - before
}

#[tokio::test]
async fn a_view_of_a_long_run_sends_as_many_statements_as_a_view_of_a_short_run() {
    let h = fixture().await;
    let short = order_after(&h, 0).await;
    let long = order_after(&h, 6).await;

    let of_short = statements_of_a_view(&h, short).await;
    let of_long = statements_of_a_view(&h, long).await;

    assert_eq!(view_with(&h, long, BOUNDS).await.steps.len(), 14);
    assert_eq!(of_long, of_short);
    h.teardown().await;
}

/// The view of the run `run` of the class `retention_class_id`.
async fn view_in_class(
    h: &GraphTestHarness,
    run: Uuid,
    retention_class_id: i16,
) -> WorkflowReadOutcome<WorkflowView> {
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id,
    };
    let root = CodecRoot::workflow_run(run);
    read_workflow_view(&h.pool, StatementLog::Off, location, root, BOUNDS)
        .await
        .expect("the read answers")
}

/// The leaves of a run can be gone for three causes, and the id range says which.
#[tokio::test]
async fn a_run_whose_leaves_are_gone_is_absent_for_the_cause_of_its_id_range() {
    let h = fixture().await;
    let run = h.start_graph("dur.order", 1, b"{}").await;
    assert_eq!(
        view_in_class(&h, run, i16::MAX).await,
        WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunNotFound),
        "no id range of an unknown class covers the run"
    );
    let client = h.db.connect().await;
    let leaf = h.run_leaf_of(run).await;
    client
        .batch_execute(&format!("DROP TABLE perennial.\"{leaf}\""))
        .await
        .expect("a person drops the partition");
    assert_eq!(
        view_in_class(&h, run, h.workflow_class_id).await,
        WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedOutsideRetention)
    );
    let changed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 4, closed_at = now(), dropped_at = now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &run],
        )
        .await
        .expect("retention records its drop");
    assert_eq!(changed, 1);
    assert_eq!(
        view_in_class(&h, run, h.workflow_class_id).await,
        WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention)
    );
    h.teardown().await;
}
