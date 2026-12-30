//! The calls of `attempt.app` of a queued attempt that no longer holds its
//! claim: each one writes nothing and answers `ATTEMPT_LOST_CLAIM`. A repeat of
//! a lost call answers the first copy when that one committed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::client_core::tests::{checked_on, small_config};
use crate::client::operation_tests::wire_sends_test_support::{task, task_item, whole};
use crate::client::ClientCore;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::refusal::{Refusal, RefusalCode, RefusalKind, WhyUnknown};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::operations::attempts::tests::support::{
    plain_codec, started_attempt, StartedAttempt,
};
use perennial_core_operations::operations::repeat::{FirstCall, Repeat, RepeatAnswer};
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_operations::operations::wire::families::repeat::{
    LostCallArgument, RepeatRequest,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::{CoreOperation, LostReplyRepair};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use perennial_core_store::test_support::sql;

/// The task that the calls send and cancel.
const TASK: &str = "plain_task";

/// The handle of `attempt`, which a client of its database serves.
fn serving_handle(attempt: &StartedAttempt) -> AttemptHandle {
    let client = ClientCore::create(checked_on(
        small_config(attempt.fixture.pool.url()),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    ));
    attempt.handle().serving_app(client.attempt_app())
}

/// The reply of the wire call `op`: its answer, or its refusal record.
async fn called(
    handle: &AttemptHandle,
    op: &str,
    args: Value,
    values: &[u8],
) -> Result<Value, Value> {
    let call = WireCall {
        meta: serde_json::to_vec(&json!({ "op": op, "args": args })).expect("the call writes"),
        values: values.to_vec(),
    };
    match handle.run_wire(call, ClientFamily::Rust).await {
        WireReply::Answered { meta, .. } => {
            Ok(serde_json::from_slice(&meta).expect("the answer is JSON"))
        }
        WireReply::Refused { meta } => {
            Err(serde_json::from_slice(&meta).expect("the record is JSON"))
        }
    }
}

/// A send of [`TASK`] that is not made yet.
fn prepared_send(attempt: &StartedAttempt, tag: &str) -> PreparedTaskSend {
    let item = TaskSendItem::new(
        TASK,
        attempt.fixture.period_14d_class,
        tag.as_bytes().to_vec(),
    );
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send")
}

/// Commits `prepared`, as a call of the app.
async fn send(attempt: &StartedAttempt, prepared: &PreparedTaskSend) {
    let _answer = send_task(
        &attempt.fixture.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send commits");
}

/// The task runs and the commands of the database.
async fn written_rows(attempt: &StartedAttempt) -> (i64, i64) {
    let count = |table: &str| format!("SELECT count(*) FROM perennial.{table}");
    let runs = sql::query_scalar(&count("perennial_task_runs"))
        .fetch_one(&attempt.fixture.pool)
        .await
        .expect("count the task runs");
    let commands = sql::query_scalar(&count("perennial_operator_commands"))
        .fetch_one(&attempt.fixture.pool)
        .await
        .expect("count the commands");
    (runs, commands)
}

/// The writing calls that need a task only, with `other` as the run to cancel.
fn writing_calls(other: Uuid) -> [(&'static str, Value, &'static [u8]); 3] {
    let one_item = json!({ "task": task(TASK), "items": [task_item(whole(b"{}"))] });
    [
        (
            "send_task",
            json!({ "task": task(TASK), "item": task_item(whole(b"{}")) }),
            b"{}",
        ),
        ("send_task_batch", one_item, b"{}"),
        (
            "cancel_task_run",
            json!({
                "run": other.to_string(), "scope": "STOP_IF_RUNNING", "reason": "a late call",
            }),
            b"",
        ),
    ]
}

#[tokio::test]
async fn each_writing_call_of_an_attempt_that_lost_its_claim_is_refused_and_writes_nothing() {
    let attempt = started_attempt("late-calls", plain_codec()).await;
    let other = prepared_send(&attempt, "late-calls-target");
    send(&attempt, &other).await;
    let handle = serving_handle(&attempt);
    attempt.give_newer_claim().await;
    let before = written_rows(&attempt).await;

    for (op, args, values) in writing_calls(other.task_run_id) {
        let record = called(&handle, op, args, values).await.expect_err(op);
        assert_eq!(record["code"], "ATTEMPT_LOST_CLAIM", "{op}: {record}");
        assert_eq!(record["retry"], "NEVER", "{op}: {record}");
    }

    assert_eq!(written_rows(&attempt).await, before);
}

/// The same calls in an attempt that holds its claim are answered.
#[tokio::test]
async fn each_writing_call_of_an_attempt_that_holds_its_claim_is_answered() {
    let attempt = started_attempt("calls-in-time", plain_codec()).await;
    let other = prepared_send(&attempt, "calls-in-time-target");
    send(&attempt, &other).await;
    let handle = serving_handle(&attempt);
    let (runs, commands) = written_rows(&attempt).await;

    for (op, args, values) in writing_calls(other.task_run_id) {
        let reply = called(&handle, op, args, values).await;
        assert!(reply.is_ok(), "{op}: {reply:?}");
    }

    assert_eq!(written_rows(&attempt).await, (runs + 2, commands + 1));
}

/// The repeat of the lost call `lost` by `handle`.
async fn repeated(handle: &AttemptHandle, lost: PreparedTaskSend) -> Result<RepeatAnswer, Refusal> {
    let send = SendTask::of_prepared(lost).expect("the text of the send fits");
    let LostReplyRepair::Repeat(record) = send.lost_reply() else {
        panic!("a repeat repairs a lost send");
    };
    let request = RepeatRequest {
        lost: LostCallArgument::of_text(record.text().as_str()).expect("the text reads back"),
    };
    handle.run_app::<Repeat>(request).await
}

#[tokio::test]
async fn a_late_repeat_answers_a_first_call_that_committed_and_writes_no_call_that_did_not() {
    let attempt = started_attempt("late-repeat", plain_codec()).await;
    let committed = prepared_send(&attempt, "late-repeat-committed");
    send(&attempt, &committed).await;
    let not_committed = prepared_send(&attempt, "late-repeat-not-committed");
    let handle = serving_handle(&attempt);
    attempt.give_newer_claim().await;
    let before = written_rows(&attempt).await;

    let found = repeated(&handle, committed).await;
    let refused = repeated(&handle, not_committed).await;

    assert!(
        matches!(&found, Ok(answer) if answer.first_call == FirstCall::Committed),
        "{found:?}"
    );
    // The repeat is refused because the attempt is over. The text does not say who made the first
    // call, so a first copy of it can still arrive.
    let refused = refused.expect_err("the attempt is over");
    assert!(
        matches!(
            refused.kind,
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::RepeatRefusedFirstMayArrive {
                    refusal: RefusalCode::AttemptLostClaim,
                    ..
                },
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(written_rows(&attempt).await, before);
}
