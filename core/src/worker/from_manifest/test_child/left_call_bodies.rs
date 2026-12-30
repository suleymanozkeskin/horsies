//! The body of the core test child whose first attempt leaves its attempt
//! handle in the process, as a body does that starts a thread and does not wait
//! for it. The next attempt of the run in the same child makes a call with that
//! handle, at a moment when the worker holds only the next attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt;
use serde_json::{json, Value};

use perennial_core_durable::host::current_attempt;
use perennial_core_durable::host::running_body::run_work::run_task_attempt;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks, TaskError};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::operations::wire::{WireCall, WireReply};

/// The task whose first attempt in a process leaves its handle there and fails
/// with [`TRY_AGAIN`]. Its next attempt in that process writes an output chunk
/// with the handle that it finds, and returns `{"left_call": "<how it
/// ended>"}`. Its input names the retention class of the run
/// (`{"class": n}`).
pub(in crate::worker::from_manifest) const LEFT_CALL_TASK: &str = "app.tasks.left_call";

/// The error code of the first attempt.
pub(in crate::worker::from_manifest) const TRY_AGAIN: &str = "TRY_AGAIN";

/// The chunk of the call that the first attempt left behind.
const LEFT_CHUNK: &[u8] = b"a chunk of the attempt before";

/// The handle that an attempt left in this process.
static LEFT_HANDLE: Mutex<Option<AttemptHandle>> = Mutex::new(None);

/// Registers the task of this module in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry) {
    registry
        .register(
            LEFT_CALL_TASK,
            RegisteredTask::Async {
                task: Arc::new(LeftCall),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task that leaves a call registers");
}

struct LeftCall;

impl AsyncTaskFn for LeftCall {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move {
            let own = current_attempt().expect("the body has an attempt in scope");
            match swap_left_handle(own) {
                None => RawTaskResult::Err(
                    TaskError::custom(TRY_AGAIN, "the first attempt in this process fails")
                        .expect("the code is a custom code"),
                ),
                Some(left) => {
                    let ended = left_call(&left, &input).await;
                    RawTaskResult::Ok(ResultBlocks::from_vec(
                        json!({ "left_call": ended }).to_string().into_bytes(),
                    ))
                }
            }
        })
    }
}

/// Leaves `own` in the process and gives the handle that was there.
fn swap_left_handle(own: AttemptHandle) -> Option<AttemptHandle> {
    LEFT_HANDLE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .replace(own)
}

/// Writes one output chunk with `left` and says how the call ended:
/// `answered`, `refused`, or `defect` when it raised one.
async fn left_call(left: &AttemptHandle, input: &[u8]) -> &'static str {
    let input: Value = serde_json::from_slice(input).expect("the input is JSON");
    let class = input["class"].as_i64().expect("the input names its class");
    let run = run_task_attempt()
        .expect("the body runs in a run")
        .task_id()
        .to_string();
    let call = WireCall {
        meta: serde_json::to_vec(&json!({
            "op": "write_output",
            "args": {
                "run": {"id": run, "retention_class": class},
                "chunk": {"offset": 0, "length": LEFT_CHUNK.len()},
            },
        }))
        .expect("the call writes"),
        values: LEFT_CHUNK.to_vec(),
    };
    match AssertUnwindSafe(left.run_wire(call, ClientFamily::Rust))
        .catch_unwind()
        .await
    {
        Ok(WireReply::Answered { .. }) => "answered",
        Ok(WireReply::Refused { .. }) => "refused",
        Err(_defect) => "defect",
    }
}
