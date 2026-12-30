//! The body of the core test child whose call through `attempt.app` is still in
//! the worker when its attempt ends. A thread that the body leaves behind makes
//! the call and writes the answer to a file, so the test reads what a caller
//! gets that outlives its attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use perennial_core_db::process_runtime::process_runtime;
use perennial_core_durable::host::current_attempt;
use perennial_core_durable::host::running_body::run_work::run_cancel_signal;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::operations::wire::{WireCall, WireReply};

/// The task whose thread cancels the task run `target` and writes how the call
/// ended to `seen_file`: `answered`, or the code of the refusal. Its input is
/// `{"target": "<task run>", "seen_file": "<path>", "returns_when": "<path>"}`.
/// The body returns when the file `returns_when` exists, or when its run asks it
/// to stop.
pub(crate) const LATE_CALL_TASK: &str = "app.tasks.late_call";

/// The pause between two looks for the file `returns_when`.
const LOOK_AGAIN: Duration = Duration::from_millis(20);

/// Registers the task of this module in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry) {
    registry
        .register(
            LATE_CALL_TASK,
            RegisteredTask::Async {
                task: Arc::new(LateCall),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task with a late call registers");
}

struct LateCall;

impl AsyncTaskFn for LateCall {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input: Value = serde_json::from_slice(args).expect("the input is JSON");
        Box::pin(async move {
            let attempt = current_attempt().expect("the body has an attempt in scope");
            leave_the_call_in_a_thread(attempt, &input);
            let returns_when = path_of(&input, "returns_when");
            let stop = run_cancel_signal().expect("the body runs in a run");
            tokio::select! {
                () = stop.cancelled() => RawTaskResult::StopRequested,
                () = file_exists(&returns_when) => {
                    RawTaskResult::Ok(ResultBlocks::from_vec(b"{}".to_vec()))
                }
            }
        })
    }
}

/// The path that the input names under `key`.
fn path_of(input: &Value, key: &str) -> PathBuf {
    PathBuf::from(input[key].as_str().expect("the input names the file"))
}

/// Waits until the file `path` exists. The end of the attempt bounds it.
async fn file_exists(path: &std::path::Path) {
    while !path.exists() {
        tokio::time::sleep(LOOK_AGAIN).await;
    }
}

/// Makes the call on a thread that the attempt does not wait for.
fn leave_the_call_in_a_thread(attempt: AttemptHandle, input: &Value) {
    let target = input["target"]
        .as_str()
        .expect("the input names the task run to cancel")
        .to_owned();
    let seen_file = path_of(input, "seen_file");
    let _left = std::thread::spawn(move || {
        let runtime = process_runtime().expect("the child runs on the process runtime");
        let seen = runtime.handle().block_on(cancel(&attempt, &target));
        std::fs::write(seen_file, seen).expect("write how the call ended");
    });
}

/// Cancels the task run `target` through `attempt` and says how the call ended.
async fn cancel(attempt: &AttemptHandle, target: &str) -> String {
    let call = WireCall {
        meta: serde_json::to_vec(&json!({
            "op": "cancel_task_run",
            "args": {"run": target, "scope": "STOP_IF_RUNNING", "reason": "a late call"},
        }))
        .expect("the call writes"),
        values: Vec::new(),
    };
    match attempt.run_wire(call, ClientFamily::Rust).await {
        WireReply::Answered { .. } => "answered".to_owned(),
        WireReply::Refused { meta } => {
            let record: Value = serde_json::from_slice(&meta).expect("the record is JSON");
            record["code"].as_str().unwrap_or("no code").to_owned()
        }
    }
}
