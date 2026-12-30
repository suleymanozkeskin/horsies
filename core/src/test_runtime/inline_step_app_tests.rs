//! The calls that an inline step of a test runtime makes on its app: the body
//! of the step sends a task and reads its state, the send runs for the task
//! run of the step, and a lost reply that the test arms reaches the step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{json, Value};
use uuid::Uuid;

use super::tests::{
    end_outcome, idle, runtime_on, send_args, start_flow, workflow_state, BLOCKING, ECHO,
    INLINE_FLOW,
};
use super::*;
use crate::client::operation_tests::wire_sends_test_support::run_of;
use crate::client::AttemptHandle;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::test_support::TestDatabase;

/// The answer of a wire call, or its refusal record.
type Reply = Result<Value, Value>;

/// What the body of the inline step saw: the task run of each of its attempts,
/// and the replies of its calls, in order.
#[derive(Debug, Default)]
struct SeenByStep {
    step_runs: Vec<Uuid>,
    replies: Vec<Reply>,
}

type Seen = Arc<Mutex<SeenByStep>>;

fn keep(seen: &Seen, note: impl FnOnce(&mut SeenByStep)) {
    let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    note(&mut seen);
}

fn taken(seen: &Seen) -> SeenByStep {
    std::mem::take(&mut *seen.lock().unwrap_or_else(PoisonError::into_inner))
}

async fn called(handle: &AttemptHandle, op: &str, args: Value, values: &[u8]) -> Reply {
    let call = WireCall {
        meta: serde_json::to_vec(&json!({ "op": op, "args": args })).expect("the call writes"),
        values: values.to_vec(),
    };
    match handle.run_wire(call, ClientFamily::Rust).await {
        WireReply::Answered { meta, .. } => {
            let document: Value = serde_json::from_slice(&meta).expect("the answer is JSON");
            Ok(document["answer"].clone())
        }
        WireReply::Refused { meta } => {
            Err(serde_json::from_slice(&meta).expect("the record is JSON"))
        }
    }
}

/// A body of the echo task that sends the blocking task and, when the send is
/// answered, reads the state of the new run.
fn sending_stand_in(seen: &Seen) -> AsyncStandIn {
    let seen = Arc::clone(seen);
    Arc::new(move |handle: AttemptHandle, view: AttemptView| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            keep(&seen, |seen| seen.step_runs.push(view.task_run_id));
            let sent = called(
                &handle,
                "send_task",
                send_args(BLOCKING, b"{}", None),
                b"{}",
            )
            .await;
            let new_run = sent.as_ref().ok().map(|answer| run_of(&answer["item"]));
            keep(&seen, |seen| seen.replies.push(sent));
            if let Some(run) = new_run {
                let args = json!({ "run": run.to_string(), "expected": null });
                let state = called(&handle, "read_task_state", args, &[]).await;
                keep(&seen, |seen| seen.replies.push(state));
            }
            StandInResult::Completed(b"1".to_vec())
        })
    })
}

/// The runs of the blocking task that the database holds.
async fn runs_of_the_blocking_task(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_names n ON n.task_name_id = r.task_name_id \
             WHERE n.name = $1",
            &[&BLOCKING],
        )
        .await
        .expect("count the runs")
        .get(0)
}

/// The body of an inline step sends a task and reads its state. The run that
/// it sent names the task run of the step, and the runtime runs it to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_of_a_test_runtime_sends_a_task_and_reads_its_state() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let seen = Seen::default();
    runtime
        .with_body(ECHO, sending_stand_in(&seen))
        .expect("the echo task is declared");
    let flow = start_flow(&runtime, INLINE_FLOW).await;
    idle(&runtime).await;

    let seen = taken(&seen);
    let ([step_run], [Ok(sent), Ok(state)]) = (seen.step_runs.as_slice(), seen.replies.as_slice())
    else {
        panic!("the step runs once and both of its calls are answered, got {seen:?}");
    };
    let sent = run_of(&sent["item"]);
    assert_eq!(state["run"]["task_run_id"], json!(sent.to_string()));
    let origin = &state["run"]["origin"];
    assert_eq!(origin["kind"], "sent_by_run", "{origin}");
    assert_eq!(
        origin["run"],
        json!({ "kind": "task", "id": step_run.to_string() })
    );
    assert_eq!(
        end_outcome(&database, sent).await,
        Some(1),
        "the sent run ended completed"
    );
    assert_eq!(
        workflow_state(&database, flow).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}

/// A lost reply that the test arms reaches the calls of an inline step, as it
/// reaches the calls of a queued attempt: the send commits, and the body gets
/// `OutcomeUnknown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_of_a_test_runtime_reaches_the_send_of_an_inline_step() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let seen = Seen::default();
    runtime
        .with_body(ECHO, sending_stand_in(&seen))
        .expect("the echo task is declared");
    runtime.lose_next_reply(CallName::Send);
    let _flow = start_flow(&runtime, INLINE_FLOW).await;
    idle(&runtime).await;

    let seen = taken(&seen);
    let [Err(lost)] = seen.replies.as_slice() else {
        panic!("the reply of the send is lost, got {seen:?}");
    };
    assert_eq!(lost["class"], "OutcomeUnknown", "{lost}");
    assert_eq!(runtime.lost_reply_armed(), None, "the send lost its reply");
    assert_eq!(
        runs_of_the_blocking_task(&database).await,
        1,
        "the send committed"
    );
    runtime.close().await.expect("close");
}
