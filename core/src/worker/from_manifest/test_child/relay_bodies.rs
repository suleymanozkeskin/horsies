//! The bodies of the core test child that call the attempt relay: each one
//! writes two output chunks, publishes a value and reads it back through the
//! relay of its child, and returns what it saw and how many database
//! connections its process opened.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::client_calls::attempt::AttemptHandle;
use crate::host::current_attempt;
use crate::host::running_body::run_work::run_task_attempt;
use crate::operations::wire::{WireCall, WireReply};
use perennial_core_db::process_runtime::process_runtime;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};

/// The async task that calls the relay: its input names the retention class
/// of its run (`{"class": n, "name": "<published value name>"}`).
pub(in crate::worker::from_manifest) const RELAY_TASK: &str = "app.tasks.relay";

/// The blocking task with the script of [`RELAY_TASK`].
pub(in crate::worker::from_manifest) const RELAY_BLOCKING_TASK: &str = "app.tasks.relay_blocking";

/// The first output chunk that the script writes.
pub(in crate::worker::from_manifest) const FIRST_CHUNK: &[u8] = b"first chunk";

/// The second output chunk that the script writes.
pub(in crate::worker::from_manifest) const SECOND_CHUNK: &[u8] = &[0xff, 0x00, b'{', 0xfe];

/// The value that the script publishes.
pub(in crate::worker::from_manifest) const PUBLISHED: &[u8] = br#"{"pct":40}"#;

/// Registers the tasks of this module in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry) {
    registry
        .register(
            RELAY_TASK,
            RegisteredTask::Async {
                task: Arc::new(RelayAsync),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the relay task registers");
    registry
        .register(
            RELAY_BLOCKING_TASK,
            RegisteredTask::Blocking {
                task: Arc::new(RelayBlocking),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the blocking relay task registers");
}

struct RelayAsync;

impl AsyncTaskFn for RelayAsync {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move { script(&input).await })
    }
}

struct RelayBlocking;

impl BlockingTaskFn for RelayBlocking {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let runtime = process_runtime().expect("the child runs on the process runtime");
        runtime.handle().block_on(script(args))
    }
}

/// The wire call `op` with `args` and the value bytes `values`.
fn call(op: &str, args: &Value, values: &[u8]) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("the call writes"),
        values: values.to_vec(),
    }
}

/// The answer of a reply, or the text of its refusal.
fn answer_of(reply: WireReply) -> Result<(Value, Vec<u8>), String> {
    match reply {
        WireReply::Answered { meta, values } => {
            let document: Value = serde_json::from_slice(&meta).map_err(|e| e.to_string())?;
            Ok((document["answer"].clone(), values))
        }
        WireReply::Refused { meta } => Err(String::from_utf8_lossy(&meta).into_owned()),
    }
}

/// The slot of `length` bytes at `offset` of the value area.
fn slot(offset: usize, length: usize) -> Value {
    json!({"offset": offset, "length": length})
}

async fn make(handle: &AttemptHandle, call: WireCall) -> Result<(Value, Vec<u8>), String> {
    answer_of(handle.run_wire(call, ClientFamily::Rust).await)
}

/// The script: two chunks, a publish, a read. Returns the JSON text of what
/// the body saw.
async fn script(input: &[u8]) -> RawTaskResult {
    let input: Value = serde_json::from_slice(input).expect("the input is JSON");
    let class = input["class"].as_i64().expect("the input names its class");
    let name = input["name"].as_str().expect("the input names its value");
    let task_id = run_task_attempt()
        .expect("the body runs in a run")
        .task_id();
    let handle = current_attempt().expect("the body has an attempt in scope");
    let run = json!({"id": task_id.to_string(), "retention_class": class});
    let outcome = async {
        for chunk in [FIRST_CHUNK, SECOND_CHUNK] {
            make(
                &handle,
                call(
                    "write_output",
                    &json!({"run": run, "chunk": slot(0, chunk.len())}),
                    chunk,
                ),
            )
            .await?;
        }
        make(
            &handle,
            call(
                "publish_from_attempt",
                &json!({"run": run, "name": name, "value": slot(0, PUBLISHED.len())}),
                PUBLISHED,
            ),
        )
        .await?;
        let (read, values) = make(
            &handle,
            call(
                "read_published_from_attempt",
                &json!({"run": run, "name": name}),
                &[],
            ),
        )
        .await?;
        let offset = read["value"]["offset"].as_u64().ok_or("no value slot")? as usize;
        let length = read["value"]["length"].as_u64().ok_or("no value slot")? as usize;
        Ok::<Vec<u8>, String>(values[offset..offset + length].to_vec())
    }
    .await;
    let report = match outcome {
        Ok(read) => json!({
            "read": String::from_utf8_lossy(&read),
            "connections_opened": perennial_core_db::db::connections_opened_in_this_process(),
            "pid": std::process::id(),
        }),
        Err(refusal) => json!({"refused": refusal}),
    };
    RawTaskResult::Ok(ResultBlocks::from_vec(
        serde_json::to_vec(&report).expect("the report writes"),
    ))
}
