//! `repeat` of the 18 commands through `run_wire`: the first call commits and
//! loses its reply (armed through the fault seam), and the repeat of the lost
//! call text finds the stored row of the first copy.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::tests::{assert_repaired, hooks, lose_reply, repeated};
use crate::broker::repeat::{encode_text_form, TextFormKind};
use crate::client::ClientCore;
use crate::operations::commands::test_kit::{seam_of, sweep_operator_commands, LostReplyHooks};
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, ChangeSchedule, CommandId, CreateSchedule, FailWorkflowRun,
    FireSchedule, MoveWorkflowToVersion, OperatorReason, PauseQueue, PauseSchedule,
    PauseWorkflowRun, RemoveSchedule, RequestWorkflowEnd, ResumeQueue, ResumeSchedule,
    ResumeWorkflowRun, SetMaxOpen, UnblockWorkflowRun,
};
use crate::operations::ops::DrainWorker;
use crate::operations::wire::families::commands::test_support::{
    call, client_under, quarantine, workflow_harness, REASON,
};
use crate::operations::wire::test_support::{answered, refused, WireFixture};
use crate::operations::{CallName, CoreOperation, LostReplyRepair};
use crate::refusal::RegisteredName;
use crate::workflow_engine::port_tests::support::GraphTestHarness;

/// What a repaired command answers: the repeat found the stored row of its
/// first copy.
fn assert_found(answer: &Value, call: &str) {
    assert_repaired(answer, call, true);
    assert_eq!(
        answer["repaired"]["answer"]["effect"], "ALREADY_APPLIED",
        "{answer}"
    );
}

/// A client under a lost reply and the harness of a workflow database.
async fn on_workflows() -> (GraphTestHarness, ClientCore, std::sync::Arc<LostReplyHooks>) {
    let harness = workflow_harness().await;
    let hooks = hooks();
    let client = client_under(harness.db.url(), seam_of(&hooks));
    (harness, client, hooks)
}

/// A repair of the command `op` of `call` with `args`: the lost call text.
async fn lose(
    client: &ClientCore,
    hooks: &LostReplyHooks,
    lost: CallName,
    op: &str,
    args: Value,
) -> Vec<u8> {
    lose_reply(client, hooks, lost, op, args, &[]).await
}

#[tokio::test]
async fn a_lost_cancel_of_a_task_run_is_repaired_with_the_stored_answer() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let run = fixture.send_task_run("plain_task", b"{}").await;
    let args = json!({"run": run.uuid().to_string(), "scope": "STOP_IF_RUNNING", "reason": REASON});
    let text = lose(
        &fixture.client,
        &hooks,
        CancelTaskRun::CALL,
        "cancel_task_run",
        args,
    )
    .await;
    let answer = repeated(&fixture.client, &text).await;
    assert_found(&answer, "cancel_task_run");
}

#[tokio::test]
async fn a_lost_cancel_of_a_workflow_run_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "running_steps": "LET_RUNNING_STEPS_FINISH", "reason": REASON});
    let text = lose(
        &client,
        &hooks,
        CancelWorkflowRun::CALL,
        "cancel_workflow_run",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "cancel_workflow_run");
}

#[tokio::test]
async fn a_lost_pause_of_a_workflow_run_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "reason": REASON});
    let text = lose(
        &client,
        &hooks,
        PauseWorkflowRun::CALL,
        "pause_workflow_run",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "pause_workflow_run");
}

#[tokio::test]
async fn a_lost_resume_of_a_workflow_run_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "reason": REASON});
    answered(call(&client, "pause_workflow_run", args.clone(), &[]).await);
    let text = lose(
        &client,
        &hooks,
        ResumeWorkflowRun::CALL,
        "resume_workflow_run",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "resume_workflow_run");
}

#[tokio::test]
async fn a_lost_unblock_of_a_workflow_run_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let current = quarantine(&harness, run).await;
    let args = json!({ "form": "ANY",
        "run": run.to_string(),
        "quarantine": current.event_seq().to_string(),
        "reason": REASON,
    });
    let text = lose(
        &client,
        &hooks,
        UnblockWorkflowRun::CALL,
        "unblock_workflow_run",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "unblock_workflow_run");
}

#[tokio::test]
async fn a_lost_fail_of_a_workflow_run_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("wf.main", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "running_steps": "STOP_RUNNING_STEPS", "reason": REASON});
    let text = lose(
        &client,
        &hooks,
        FailWorkflowRun::CALL,
        "fail_workflow_run",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "fail_workflow_run");
}

#[tokio::test]
async fn a_lost_end_request_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args =
        json!({"form": "ANY", "run": run.to_string(), "window": 60_000_000_i64, "reason": REASON});
    let text = lose(
        &client,
        &hooks,
        RequestWorkflowEnd::CALL,
        "request_workflow_end",
        args,
    )
    .await;
    assert_found(&repeated(&client, &text).await, "request_workflow_end");
}

#[tokio::test]
async fn a_lost_version_move_is_repaired_with_the_stored_answer() {
    let (harness, client, hooks) = on_workflows().await;
    let run = harness.start_graph("dur.wire", 1, b"{}").await;
    let args = json!({"form": "ANY", "run": run.to_string(), "version": 2, "reason": REASON});
    let text = lose(
        &client,
        &hooks,
        MoveWorkflowToVersion::CALL,
        "move_workflow_to_version",
        args,
    )
    .await;
    let answer = repeated(&client, &text).await;
    assert_found(&answer, "move_workflow_to_version");
    assert_eq!(answer["repaired"]["answer"]["version"], 2);
}

/// The input of the schedules of the tests, in its value slot.
const INPUT: &[u8] = br#"{"k":"v"}"#;

fn definition(name: &str) -> Value {
    json!({
        "name": name,
        "target": {"kind": "task", "name": "plain_task", "priority": null, "deadline_after": null},
        "input": {"offset": 0, "length": INPUT.len()},
        "pattern": {"kind": "interval", "every": "PT1H"},
        "timezone": "UTC",
        "catch_up": 3,
        "retention": {"kind": "days", "count": 14},
        "reason": REASON,
    })
}

fn named(name: &str) -> Value {
    json!({"name": name, "reason": REASON})
}

/// A fixture under a lost reply with the schedule `name` created.
async fn with_schedule(name: &str) -> (WireFixture, std::sync::Arc<LostReplyHooks>, i64) {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let (created, _) = answered(
        fixture
            .call("create_schedule", definition(name), INPUT)
            .await,
    );
    let first = created["first_fire_at"].as_i64().expect("a fire time");
    (fixture, hooks, first)
}

#[tokio::test]
async fn a_lost_schedule_create_is_repaired_with_its_first_fire_time() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let text = lose_reply(
        &fixture.client,
        &hooks,
        CreateSchedule::CALL,
        "create_schedule",
        definition("repeat.create"),
        INPUT,
    )
    .await;
    let answer = repeated(&fixture.client, &text).await;
    assert_found(&answer, "create_schedule");
    assert!(
        answer["repaired"]["answer"]["first_fire_at"].is_i64(),
        "{answer}"
    );
}

#[tokio::test]
async fn a_lost_schedule_change_is_repaired_with_the_stored_answer() {
    let (fixture, hooks, _) = with_schedule("repeat.change").await;
    let mut args = definition("repeat.change");
    args["pattern"] = json!({"kind": "interval", "every": "PT2H"});
    let text = lose_reply(
        &fixture.client,
        &hooks,
        ChangeSchedule::CALL,
        "change_schedule",
        args,
        INPUT,
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "change_schedule");
}

#[tokio::test]
async fn a_lost_schedule_remove_is_repaired_with_the_stored_answer() {
    let (fixture, hooks, _) = with_schedule("repeat.remove").await;
    let text = lose_reply(
        &fixture.client,
        &hooks,
        RemoveSchedule::CALL,
        "remove_schedule",
        named("repeat.remove"),
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "remove_schedule");
}

#[tokio::test]
async fn a_lost_schedule_pause_is_repaired_with_the_stored_answer() {
    let (fixture, hooks, _) = with_schedule("repeat.pause").await;
    let text = lose_reply(
        &fixture.client,
        &hooks,
        PauseSchedule::CALL,
        "pause_schedule",
        named("repeat.pause"),
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "pause_schedule");
}

#[tokio::test]
async fn a_lost_schedule_resume_is_repaired_with_the_stored_answer() {
    let (fixture, hooks, _) = with_schedule("repeat.resume").await;
    answered(
        fixture
            .call("pause_schedule", named("repeat.resume"), &[])
            .await,
    );
    let text = lose_reply(
        &fixture.client,
        &hooks,
        ResumeSchedule::CALL,
        "resume_schedule",
        named("repeat.resume"),
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "resume_schedule");
}

#[tokio::test]
async fn a_lost_schedule_fire_is_repaired_with_the_run_of_the_first_fire() {
    let (fixture, hooks, first) = with_schedule("repeat.fire").await;
    let fire = json!({"name": "repeat.fire", "fire_time": first, "reason": REASON});
    let text = lose_reply(
        &fixture.client,
        &hooks,
        FireSchedule::CALL,
        "fire_schedule",
        fire,
        &[],
    )
    .await;
    let answer = repeated(&fixture.client, &text).await;
    assert_found(&answer, "fire_schedule");
    assert_eq!(answer["repaired"]["answer"]["fire_time"], first);
    assert_eq!(answer["repaired"]["answer"]["run"]["kind"], "task");
}

#[tokio::test]
async fn a_lost_queue_pause_is_repaired_with_the_stored_answer() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let args = json!({"name": "default", "reason": REASON});
    let text = lose_reply(
        &fixture.client,
        &hooks,
        PauseQueue::CALL,
        "pause_queue",
        args,
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "pause_queue");
}

#[tokio::test]
async fn a_lost_queue_resume_is_repaired_with_the_stored_answer() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let args = json!({"name": "default", "reason": REASON});
    answered(fixture.call("pause_queue", args.clone(), &[]).await);
    let text = lose_reply(
        &fixture.client,
        &hooks,
        ResumeQueue::CALL,
        "resume_queue",
        args,
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "resume_queue");
}

#[tokio::test]
async fn a_lost_max_open_change_is_repaired_with_the_stored_answer() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let args = json!({"name": "wait_whole", "max_open": 1, "reason": REASON});
    let text = lose_reply(
        &fixture.client,
        &hooks,
        SetMaxOpen::CALL,
        "set_max_open",
        args,
        &[],
    )
    .await;
    let answer = repeated(&fixture.client, &text).await;
    assert_found(&answer, "set_max_open");
    assert_eq!(answer["repaired"]["answer"]["max_open"], 1);
}

#[tokio::test]
async fn a_lost_worker_drain_is_repaired_with_the_stored_answer() {
    let hooks = hooks();
    let fixture = WireFixture::under(seam_of(&hooks)).await;
    let worker = crate::broker::repeat::WorkerIdText(fixture.fx.ids.worker_id);
    let args = json!({"worker": worker.to_text().expect("a worker text form"), "reason": "deploy"});
    let text = lose_reply(
        &fixture.client,
        &hooks,
        DrainWorker::CALL,
        "drain_worker",
        args,
        &[],
    )
    .await;
    assert_found(&repeated(&fixture.client, &text).await, "drain_worker");
}

#[tokio::test]
async fn a_repeat_of_a_command_that_never_applied_after_the_sweep_is_unknowable_with_no_run() {
    let fixture = WireFixture::new().await;
    let command = PauseQueue {
        queue: RegisteredName::new("default".to_owned()).expect("a queue name"),
        command_id: CommandId::mint().expect("a command id"),
        reason: OperatorReason::new("a repeat test".to_owned()).expect("a reason"),
    };
    let LostReplyRepair::Repeat(record) = command.lost_reply() else {
        panic!("a queue command is repaired by its record");
    };
    let text = record.text().as_str().as_bytes().to_vec();
    sweep_operator_commands(fixture.fx.pool.url()).await;
    let args = json!({ "lost": super::super::sends::test_support::whole(&text) });
    let record = refused(call(&fixture.client, "repeat", args, &text).await);
    assert_eq!(record["class"], "OutcomeUnknowable", "{record}");
    assert_eq!(record["run_ids"]["kind"], "no_run_exists");
}

#[tokio::test]
async fn a_repeat_of_a_command_record_that_names_its_operation_only_is_unknowable() {
    let fixture = WireFixture::new().await;
    let text = encode_text_form(TextFormKind::OutcomeUnknown, br#"{"op":"pause_queue"}"#)
        .expect("a short record encodes")
        .into_bytes();
    let args = json!({ "lost": super::super::sends::test_support::whole(&text) });
    let record = refused(call(&fixture.client, "repeat", args, &text).await);
    assert_eq!(record["class"], "OutcomeUnknowable", "{record}");
    assert_eq!(record["run_ids"]["kind"], "no_run_exists");
}
