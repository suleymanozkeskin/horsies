//! The bodies of the core test child that call `attempt.app`: each one sends a
//! delayed task, starts a delayed workflow, reads its own run, tries a command
//! on its own run, cancels the task that it sent, and returns what it saw and
//! how many database connections its process opened. A queued attempt makes the
//! calls through the relay. The durable function of this module runs the same
//! bodies as inline steps, which make the calls on the pool of their child.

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

use super::{code_raised, register_test_durable, succeeded, LEAF_FLOW};
use perennial_core_db::process_runtime::process_runtime;
use perennial_core_durable::durable::{DurableBodyResult, InlineStepConfig};
use perennial_core_durable::host::running_body::run_work::run_task_attempt;
use perennial_core_durable::host::{
    current_attempt, DurableBody, DurableBodyFuture, DurableContextHandle, InlineStepCall,
    WorkflowCode,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::operations::wire::{WireCall, WireReply};

/// The async task that calls `attempt.app`.
pub(crate) const APP_RELAY_TASK: &str = "app.tasks.app_relay";

/// The blocking task with the script of [`APP_RELAY_TASK`].
pub(crate) const APP_RELAY_BLOCKING_TASK: &str = "app.tasks.app_relay_blocking";

/// The durable function that runs the task `step` of its input as one inline
/// step, with its own input (`{"step": name, "target": name}`), and returns
/// what the body of the step returned.
pub(crate) const APP_RELAY_FLOW: &str = "app.flows.app_relay";

/// How long the task and the workflow that the script creates wait before they
/// are due: no worker runs them while the test reads.
const DELAY_MICROS: i64 = 3_600_000_000;

/// Registers the tasks and the durable function of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry, workflows: &mut WorkflowCode) {
    register_test_durable(workflows, APP_RELAY_FLOW, app_relay_flow());
    registry
        .register(
            APP_RELAY_TASK,
            RegisteredTask::Async {
                task: Arc::new(AppRelayAsync),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the app relay task registers");
    registry
        .register(
            APP_RELAY_BLOCKING_TASK,
            RegisteredTask::Blocking {
                task: Arc::new(AppRelayBlocking),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the blocking app relay task registers");
}

/// The durable function of [`APP_RELAY_FLOW`].
fn app_relay_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let task_name = serde_json::from_slice::<Value>(&input)
                .ok()
                .and_then(|named| named["step"].as_str().map(str::to_owned))
                .ok_or_else(|| code_raised("the input names no step"))?;
            let outcome = ctx
                .run_inline_step(InlineStepCall {
                    task_name,
                    plain_input: input.into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            let report = succeeded("the inline step", outcome)?;
            Ok(DurableBodyResult::Completed(report))
        })
    })
}

struct AppRelayAsync;

impl AsyncTaskFn for AppRelayAsync {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move { script(&input).await })
    }
}

struct AppRelayBlocking;

impl BlockingTaskFn for AppRelayBlocking {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let runtime = process_runtime().expect("the child runs on the process runtime");
        runtime.handle().block_on(script(args))
    }
}

/// One call, as the host encoder writes it: `args` and the value bytes.
fn call(op: &str, args: &Value, values: &[u8]) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("the call writes"),
        values: values.to_vec(),
    }
}

/// What a call came back with: the answer, or the refusal record.
async fn made(handle: &AttemptHandle, call: WireCall) -> Result<Value, Value> {
    match handle.run_wire(call, ClientFamily::Rust).await {
        WireReply::Answered { meta, .. } => {
            let document: Value = serde_json::from_slice(&meta).expect("the answer is JSON");
            Ok(document["answer"].clone())
        }
        WireReply::Refused { meta } => Err(serde_json::from_slice(&meta).expect("a record")),
    }
}

/// The class and the code of a refusal record.
fn class_of(refused: &Value) -> String {
    format!(
        "{}:{}:{}",
        refused["class"].as_str().unwrap_or(""),
        refused["code"].as_str().unwrap_or(""),
        refused["detail"].as_str().unwrap_or("")
    )
}

fn cancel_args(run: &str) -> Value {
    json!({"run": run, "scope": "STOP_IF_RUNNING", "reason": "the body cancels"})
}

/// The send of the delayed task `target`.
fn send_call(target: &str) -> WireCall {
    call(
        "send_task",
        &json!({
            "task": {"name": target},
            "item": {
                "input": {"offset": 0, "length": 2},
                "priority": 50,
                "retention": {"kind": "days", "days": 14},
                "due": {"kind": "after", "delay": DELAY_MICROS},
            },
        }),
        b"{}",
    )
}

/// The start of the delayed workflow.
fn start_call() -> WireCall {
    call(
        "start_workflow",
        &json!({
            "workflow": {"name": LEAF_FLOW, "version": 1, "form": { "kind": "graph" }},
            "item": {
                "input": {"offset": 0, "length": 2},
                "retention": {"kind": "days", "days": 14},
                "due": {"kind": "after", "delay": DELAY_MICROS},
                "deadline": {"kind": "of_version"},
            },
        }),
        b"{}",
    )
}

/// The script. Its input names the task that it sends, `{"target": name}`.
/// Returns the JSON text of what the body saw.
async fn script(input: &[u8]) -> RawTaskResult {
    let input: Value = serde_json::from_slice(input).expect("the input is JSON");
    let target = input["target"]
        .as_str()
        .expect("the input names the task to send")
        .to_owned();
    let own = run_task_attempt()
        .expect("the body runs in a run")
        .task_id()
        .to_string();
    let handle = current_attempt().expect("the body has an attempt in scope");
    let sent = made(&handle, send_call(&target)).await;
    let started = made(&handle, start_call()).await;
    let state = made(
        &handle,
        call(
            "read_task_state",
            &json!({"run": own, "expected": null}),
            &[],
        ),
    )
    .await;
    let on_own_run = made(&handle, call("cancel_task_run", &cancel_args(&own), &[])).await;
    let sent_run = sent
        .as_ref()
        .ok()
        .and_then(|answer| answer["item"]["run"].as_str().map(str::to_owned));
    let on_sent_run = match &sent_run {
        Some(run) => made(&handle, call("cancel_task_run", &cancel_args(run), &[])).await,
        None => Err(json!({"class": "the send did not answer a run"})),
    };
    let report = json!({
        "sent_run": sent_run,
        "send": sent.as_ref().map(|_| "answered").map_err(class_of),
        "start": started.as_ref().map(|_| "answered").map_err(class_of),
        "state": state.as_ref().map(|_| "answered").map_err(class_of),
        "own_cancel": on_own_run.as_ref().map(|_| "answered").map_err(class_of),
        "sent_cancel": on_sent_run.as_ref().map(|_| "answered").map_err(class_of),
        "connections_opened": perennial_core_db::db::connections_opened_in_this_process(),
        "pid": std::process::id(),
    });
    RawTaskResult::Ok(ResultBlocks::from_vec(
        serde_json::to_vec(&report).expect("the report writes"),
    ))
}
