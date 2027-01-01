//! `repeat` through `run_wire`: the first call loses its reply (armed through
//! the fault seam), and the repeat of the lost call text answers what the
//! first call did. One test for each creating call; `command_tests` proves
//! that no repeat runs a command. A repeat that cannot reach the database answers the lost
//! call again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use serde_json::{json, Value};

use crate::client::operation_tests::wire_sends_test_support::{
    call, call_giving_up_soon, client_under, failed_task_run, key, run_of, slot, task, task_item,
    task_runs_of, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused, unreachable_client};
use crate::client::ClientCore;
use crate::client::{refuse_app_call, ClientFamily};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    failed_run, DURABLE, GRAPH,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_operations::operations::commands::test_kit::{seam_of, LostReplyHooks};
use perennial_core_operations::operations::sends::signals::{
    SignalOrStartWorkflow, SignalWorkflow,
};
use perennial_core_operations::operations::sends::task_send::{
    RerunTaskRun, SendTask, SendTaskBatch,
};
use perennial_core_operations::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use perennial_core_operations::operations::wire::run::{AppCall, CallHolder, FullCallQueue};
use perennial_core_operations::operations::wire::WireCall;
use perennial_core_operations::operations::{CallName, CoreOperation, LostReplyRepair};
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The hooks of a lost reply.
pub(super) fn hooks() -> Arc<LostReplyHooks> {
    Arc::new(LostReplyHooks::default())
}

/// Calls `op` with `args` and `values` while the reply of `lost` is armed to
/// get lost, and gives the lost call text of the refusal `OutcomeUnknown`.
pub(super) async fn lose_reply(
    client: &ClientCore,
    hooks: &LostReplyHooks,
    lost: CallName,
    op: &str,
    args: Value,
    values: &[u8],
) -> Vec<u8> {
    hooks.arm_until_give_up(lost);
    let record = refused(call_giving_up_soon(client, op, args, values).await);
    assert_eq!(record["class"], "OutcomeUnknown", "{record}");
    record["lost_call"]["text"]
        .as_str()
        .expect("the lost call text")
        .as_bytes()
        .to_vec()
}

/// The answer of `repeat` for the lost call text `text`.
pub(super) async fn repeated(client: &ClientCore, text: &[u8]) -> Value {
    let args = json!({ "lost": whole(text) });
    let (answer, values) = answered(call(client, "repeat", args, text).await);
    assert!(values.is_empty(), "a repeat answer holds no value slot");
    answer
}

/// The members that every repaired answer holds: the call and the state of
/// the first call.
pub(super) fn assert_repaired(answer: &Value, call: &str, first_call_committed: bool) {
    assert_eq!(answer["repaired"]["call"], call, "{answer}");
    assert_eq!(
        answer["first_call_committed"], first_call_committed,
        "{answer}"
    );
}

#[tokio::test]
async fn a_repeat_that_cannot_connect_answers_that_its_lost_call_is_unknown_with_the_same_text() {
    let item = TaskSendItem::new("plain_task", 1, b"{}".to_vec());
    let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a valid send");
    let LostReplyRepair::Repeat(lost) = send.lost_reply() else {
        panic!("a send is repaired by its record");
    };
    let text = lost.text().as_str();
    let args = json!({ "lost": whole(text.as_bytes()) });
    let client = unreachable_client();

    let reply = call_giving_up_soon(&client, "repeat", args, text.as_bytes()).await;

    let record = refused(reply);
    assert_eq!(record["class"], "OutcomeUnknown", "{record}");
    assert_eq!(record["retry"], "ONLY_AS_REPEAT", "{record}");
    assert_eq!(record["lost_call"]["text"], text, "{record}");
}

#[test]
fn a_repeat_on_a_full_queue_answers_that_its_lost_call_is_unknown_with_the_same_text() {
    let item = TaskSendItem::new("plain_task", 1, b"{}".to_vec());
    let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a valid send");
    let LostReplyRepair::Repeat(lost) = send.lost_reply() else {
        panic!("a send is repaired by its record");
    };
    let text = lost.text().as_str();
    let meta = json!({ "op": "repeat", "args": { "lost": whole(text.as_bytes()) } });
    let call = AppCall::read(WireCall {
        meta: serde_json::to_vec(&meta).expect("the metadata writes"),
        values: text.as_bytes().to_vec(),
    });
    let full = FullCallQueue {
        holder: CallHolder::EventLoop,
        limit: 65_536,
    };

    let record = refused(refuse_app_call(&call, ClientFamily::Python, full));

    assert_eq!(record["class"], "OutcomeUnknown", "{record}");
    assert_eq!(record["retry"], "ONLY_AS_REPEAT", "{record}");
    assert_eq!(record["lost_call"]["text"], text, "{record}");
    let detail = record["detail"].as_str().expect("a detail");
    assert!(detail.contains("65536 calls in flight"), "{detail}");
}

fn send_args(item: Value) -> Value {
    let mut args = json!({ "task": task("plain_task") });
    args["item"] = item;
    args
}

#[tokio::test]
async fn a_lost_task_send_is_repaired_with_the_one_run_of_the_first_call() {
    let fixture = TaskSendFixture::new().await;
    let hooks = hooks();
    let client = client_under(fixture.pool.url(), seam_of(&hooks));
    let input = b"{\"n\":7}";
    let args = send_args(task_item(whole(input)));
    let text = lose_reply(&client, &hooks, SendTask::CALL, "send_task", args, input).await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "send_task", true);
    let run = run_of(&answer["repaired"]["answer"]["item"]);
    assert_eq!(task_runs_of(&fixture, run).await, 1);
}

#[tokio::test]
async fn a_lost_task_send_batch_is_repaired_with_the_runs_of_the_first_call() {
    let fixture = TaskSendFixture::new().await;
    let hooks = hooks();
    let client = client_under(fixture.pool.url(), seam_of(&hooks));
    let values = b"{\"i\":0}{\"i\":1}";
    let items = vec![task_item(slot(0, 7)), task_item(slot(7, 7))];
    let args = json!({ "task": task("plain_task"), "items": items });
    let text = lose_reply(
        &client,
        &hooks,
        SendTaskBatch::CALL,
        "send_task_batch",
        args,
        values,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "send_task_batch", true);
    let items = answer["repaired"]["answer"]["items"]
        .as_array()
        .expect("the items");
    assert_eq!(items.len(), 2);
    for item in items {
        assert_eq!(task_runs_of(&fixture, run_of(item)).await, 1);
    }
}

#[tokio::test]
async fn a_lost_task_rerun_is_repaired_with_the_one_new_run_of_the_first_call() {
    let fixture = TaskSendFixture::new().await;
    let hooks = hooks();
    let client = client_under(fixture.pool.url(), seam_of(&hooks));
    let source = failed_task_run(&fixture).await;
    let args = json!({
        "source": source.to_string(),
        "reason": "the fix is deployed",
    });
    let text = lose_reply(
        &client,
        &hooks,
        RerunTaskRun::CALL,
        "rerun_task_run",
        args,
        &[],
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "rerun_task_run", true);
    let repaired = &answer["repaired"]["answer"];
    assert_eq!(repaired["kind"], "already_applied", "{answer}");
    assert_eq!(task_runs_of(&fixture, run_of(repaired)).await, 1);
}

/// A database with the graph and the durable function (which declares the
/// signal `approval`).
async fn harness() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal("approval", 4);
    GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph(GRAPH))
            .with_workflow(durable),
    )
    .await
}

fn workflow(name: &str) -> Value {
    json!({ "name": name, "version": 1, "form": { "kind": "graph" } })
}

/// How many workflow runs the database holds.
async fn workflow_runs_total(harness: &GraphTestHarness) -> i64 {
    perennial_core_store::test_support::sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_workflow_runs",
    )
    .fetch_one(harness.db.client())
    .await
    .expect("count the workflow runs")
}

#[tokio::test]
async fn a_lost_workflow_start_is_repaired_and_the_first_call_made_one_run() {
    let h = harness().await;
    let hooks = hooks();
    let client = client_under(h.db.url(), seam_of(&hooks));
    let input = b"{\"n\":1}";
    let mut args = json!({ "workflow": workflow(GRAPH) });
    args["item"] = workflow_item(whole(input));
    let text = lose_reply(
        &client,
        &hooks,
        StartWorkflow::CALL,
        "start_workflow",
        args,
        input,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "start_workflow", true);
    let repaired = &answer["repaired"]["answer"];
    assert_eq!(
        repaired["copy"]["kind"], "first_call_had_committed",
        "{answer}"
    );
    assert_eq!(workflow_runs_total(&h).await, 1);
}

#[tokio::test]
async fn a_lost_workflow_start_batch_is_repaired_and_the_first_call_made_every_run() {
    let h = harness().await;
    let hooks = hooks();
    let client = client_under(h.db.url(), seam_of(&hooks));
    let values = b"{\"i\":0}{\"i\":1}";
    let items = vec![workflow_item(slot(0, 7)), workflow_item(slot(7, 7))];
    let args = json!({ "workflow": workflow(GRAPH), "items": items });
    let text = lose_reply(
        &client,
        &hooks,
        StartWorkflowBatch::CALL,
        "start_workflow_batch",
        args,
        values,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "start_workflow_batch", true);
    assert_eq!(workflow_runs_total(&h).await, 2);
}

#[tokio::test]
async fn a_lost_workflow_rerun_is_repaired_and_the_first_call_made_one_new_run() {
    let h = harness().await;
    let hooks = hooks();
    let client = client_under(h.db.url(), seam_of(&hooks));
    let source = failed_run(&h).await;
    let before = workflow_runs_total(&h).await;
    let args = json!({ "source": source.to_string(), "reason": "the fix is deployed" });
    let text = lose_reply(
        &client,
        &hooks,
        RerunWorkflowRun::CALL,
        "rerun_workflow_run",
        args,
        &[],
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "rerun_workflow_run", true);
    assert_eq!(workflow_runs_total(&h).await, before + 1);
}

#[tokio::test]
async fn a_lost_signal_is_repaired_and_the_signal_is_in_the_buffer_once() {
    let h = harness().await;
    let hooks = hooks();
    let client = client_under(h.db.url(), seam_of(&hooks));
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let payload = b"\"yes\"";
    let signal = json!({ "name": "approval", "payload": whole(payload), "match_key": { "declared": "NOT_TAKEN", "key": null } });
    let args = json!({ "run": run.to_string(), "workflow": DURABLE, "form": "DURABLE_FUNCTION", "signal": signal });
    let text = lose_reply(
        &client,
        &hooks,
        SignalWorkflow::CALL,
        "signal_workflow",
        args,
        payload,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "signal_workflow", true);
    assert_eq!(
        answer["repaired"]["answer"]["kind"], "already_applied",
        "{answer}"
    );
}

#[tokio::test]
async fn a_lost_signal_or_start_with_no_dedup_key_is_repaired_and_the_first_call_made_one_run() {
    let h = harness().await;
    let hooks = hooks();
    let client = client_under(h.db.url(), seam_of(&hooks));
    let values = b"{}\"go\"";
    let mut item = workflow_item(slot(0, 2));
    item["key"] = key("order-77");
    let signal = json!({ "name": "approval", "payload": slot(2, 4), "match_key": { "declared": "NOT_TAKEN", "key": null } });
    let args = json!({ "workflow": workflow(DURABLE), "item": item, "signal": signal });
    let text = lose_reply(
        &client,
        &hooks,
        SignalOrStartWorkflow::CALL,
        "signal_or_start_workflow",
        args,
        values,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_repaired(&answer, "signal_or_start_workflow", true);
    assert_eq!(
        answer["repaired"]["answer"]["kind"], "started_by_earlier_copy",
        "{answer}"
    );
    assert_eq!(workflow_runs_total(&h).await, 1);
}
