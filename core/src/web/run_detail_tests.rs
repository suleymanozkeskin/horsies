//! The detail route of a workflow run, through the handler on a database with
//! runs that the engine drives: a parent that waits for child runs, and a
//! durable function that publishes, waits for a signal and has an end hook.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::db_tests::{get, handler_of, handler_on};
use super::time_text::{task_run_text, workflow_run_text};
use super::StatusCode;
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::{EndHookDeadline, HookTargetSpec};
use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
use crate::client::client_core::tests::empty_definitions;
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::value_codec::ValueCodec;
use crate::operations::wire::families::sends::test_support::client_with_definitions_and_codec;
use crate::workflow_engine::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::hooks::read::{read_end_hooks, EndHooksRead, EndHooksSubject};
use crate::workflow_engine::hooks::HookRun;
use crate::workflow_engine::port_tests::run_end_support::{durable_spec, send_test_signal};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig, XorCodec,
};
use crate::workflow_engine::signals::SignalMatchKey;

/// The child that sleeps for an hour: its run stays open.
const SLEEPING_CHILD: &str = "wf.child";
/// The child whose builder fails: its run is quarantined at its first turn.
const BROKEN_CHILD: &str = "wf.grandchild";

fn sleeping_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::sleep(
            1,
            "nap",
            GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
            vec![],
        )],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

/// A graph with one child node for each of `children`, named `child_1`,
/// `child_2` and so on in their order.
fn parent_of(children: &[&str]) -> GraphBlueprint {
    let numbered = || (1_i32..).zip(children);
    GraphBlueprint {
        nodes: numbered()
            .map(|(step_seq, workflow)| {
                GraphNodeSpec::child(
                    step_seq,
                    format!("child_{step_seq}"),
                    GraphChildNodeSpec::new(*workflow),
                    vec![],
                )
            })
            .collect(),
        end: GraphEndRule::all_of(
            None,
            numbered()
                .map(|(step_seq, _)| GraphEdge::succeeded(step_seq))
                .collect(),
        ),
    }
}

async fn child_run_of(h: &GraphTestHarness, run: Uuid, node: &str) -> Uuid {
    match h
        .read_step(run, &StepSelector::ByNodeId(node.to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step
            .child_workflow_run_id
            .unwrap_or_else(|| panic!("node {node} of run {run} started no child run")),
        other => panic!("node {node} of run {run}: {other:?}"),
    }
}

#[tokio::test]
async fn the_detail_names_the_first_open_child_run_that_is_quarantined() {
    let config = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.calm"));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(SLEEPING_CHILD, 1, |_| Ok(sleeping_graph()));
    h.register_builder(BROKEN_CHILD, 1, |_| {
        Err(GraphBuildUserError::new("the builder fails"))
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(parent_of(&[SLEEPING_CHILD, BROKEN_CHILD, BROKEN_CHILD]))
    });
    h.register_builder("wf.calm", 1, |_| Ok(parent_of(&[SLEEPING_CHILD])));
    let held = h.start_graph("wf.main", 1, b"{}").await;
    let calm = h.start_graph("wf.calm", 1, b"{}").await;
    let _report = h.drive_until_quiescent(None, 80).await;
    let handler = handler_on(h.db.url());
    let quarantined = workflow_run_text(child_run_of(&h, held, "child_2").await)
        .expect("the text of a workflow run id");

    let (held_status, held_detail) = get(&handler, &format!("/api/workflows/{held}")).await;
    let (calm_status, calm_detail) = get(&handler, &format!("/api/workflows/{calm}")).await;

    assert_eq!(held_status, StatusCode::OK, "{held_detail}");
    assert_eq!(
        held_detail["run"]["wait_summary"],
        format!("waiting on a quarantined child run {quarantined}")
    );
    assert_eq!(calm_status, StatusCode::OK, "{calm_detail}");
    assert_eq!(
        calm_detail["run"]["wait_summary"],
        serde_json::Value::Null,
        "a run whose open child only sleeps waits on no quarantined run: {calm_detail}"
    );
    h.teardown().await;
}

/// `dur.claim` publishes `stage`, takes the signal `approval` and sends the
/// task `t.a` at its end.
async fn claim_harness() -> GraphTestHarness {
    let spec = durable_spec("dur.claim")
        .with_signal("approval", 5)
        .with_signal("note", 5)
        .with_published_value("stage")
        .with_run_hook(HookTargetSpec::Task {
            task_name: "t.a".to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        });
    GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await
}

async fn claim_flow(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let _published = ctx
        .publish("stage", b"{\"claim\":9007199254740993}")
        .await?;
    let approval = WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let an_hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
    let _answer = ctx
        .wait_first(&[approval], WaitUntil::Bound(an_hour))
        .await?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

fn claim_body(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(claim_flow(ctx))
}

async fn detail_of(handler: &super::WebHandler, run: Uuid) -> Value {
    let (status, body) = get(handler, &format!("/api/workflows/{run}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

/// The members `names` of each entry of the list `list`.
fn members(list: &Value, names: &[&str]) -> Vec<Value> {
    list.as_array()
        .unwrap_or_else(|| panic!("a list: {list}"))
        .iter()
        .map(|entry| names.iter().map(|name| entry[*name].clone()).collect())
        .collect()
}

#[tokio::test]
async fn the_detail_shows_what_a_run_waits_for_received_published_and_starts_at_its_end() {
    let h = claim_harness().await;
    let run = h.start_graph("dur.claim", 1, b"{}").await;
    let _first_turn = h.durable_turn_of("dur.claim", claim_body).await;
    for name in ["approval", "note"] {
        let _sent = send_test_signal(&h, run, "dur.claim", name, b"\"secret payload\"")
            .await
            .expect("the signal is accepted");
    }
    let handler = handler_on(h.db.url());

    let waiting = detail_of(&handler, run).await;
    let _last_turn = h.durable_turn_of("dur.claim", claim_body).await;
    let ended = detail_of(&handler, run).await;

    assert_eq!(
        members(
            &waiting["open_waits"],
            &["step_seq", "kind", "signal_names"]
        ),
        [json!([2, "WAIT_FOR_FIRST", ["approval"]])]
    );
    // The open wait has the signal; the turn that records its end takes it.
    let signal = ["name", "delivery", "consumed_by_step_seq"];
    let note = json!(["note", "BUFFERED", null]);
    assert_eq!(
        members(&waiting["signals"], &signal),
        [json!(["approval", "DELIVERED", null]), note.clone()]
    );
    assert_eq!(
        members(&ended["signals"], &signal),
        [json!(["approval", "DELIVERED", 2]), note]
    );
    assert!(!waiting.to_string().contains("secret payload"));
    assert_eq!(
        members(
            &waiting["published_values"],
            &["name", "publish_count", "value"]
        ),
        [json!([
            "stage",
            1,
            {"kind": "shown", "json": "{\"claim\":9007199254740993}"}
        ])]
    );
    let hook = ["hook_index", "run_kind", "target_name", "outcome"];
    assert_eq!(
        members(&waiting["end_hooks"], &hook),
        [json!([1, "TASK_RUN", "t.a", {"kind": "starts_at_the_end"}])]
    );
    assert_eq!(ended["open_waits"], json!([]));
    assert_eq!(
        members(&ended["end_hooks"], &hook),
        [json!([
            1,
            "TASK_RUN",
            "t.a",
            {"kind": "started", "run_id": hook_task_run(&h, run).await}
        ])]
    );
    h.teardown().await;
}

/// The id text of the one task run that the end hooks of `run` started.
async fn hook_task_run(h: &GraphTestHarness, run: Uuid) -> String {
    let location = crate::broker::workflow_reads::WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    };
    let read = read_end_hooks(&h.pool, StatementLog::Off, location, &EndHooksSubject::Run)
        .await
        .expect("the hooks read");
    match read {
        EndHooksRead::Started(runs) => match runs.as_slice() {
            [HookRun::Task(id)] => task_run_text(*id).expect("a task run id"),
            other => panic!("one task hook run: {other:?}"),
        },
        other => panic!("the run {run} ended: {other:?}"),
    }
}

#[tokio::test]
async fn a_published_value_is_read_with_the_codec_of_the_app_that_serves_the_page() {
    let h = claim_harness().await;
    let run = h.start_graph("dur.claim", 1, b"{}").await;
    let codec: Arc<dyn ValueCodec> = Arc::new(XorCodec::new(0xA5));
    let begun = h.begin_next_wake_up_of("dur.claim").await;
    let options = DurableRunOptions {
        codec: Arc::clone(&codec),
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let _report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        claim_body,
    )
    .await
    .expect("the turn runs");
    let no_app_database =
        AppDatabasesManifest::try_from(BTreeMap::new()).expect("no app database is a valid set");
    let with_the_codec = handler_of(client_with_definitions_and_codec(
        h.db.url(),
        no_app_database,
        empty_definitions(),
        codec,
    ));
    let without_it = handler_on(h.db.url());

    let shown = detail_of(&with_the_codec, run).await;
    let unreadable = detail_of(&without_it, run).await;

    assert_eq!(
        shown["published_values"][0]["value"],
        json!({"kind": "shown", "json": "{\"claim\":9007199254740993}"})
    );
    assert_eq!(
        unreadable["published_values"][0]["value"],
        json!({"kind": "unreadable"})
    );
    h.teardown().await;
}
