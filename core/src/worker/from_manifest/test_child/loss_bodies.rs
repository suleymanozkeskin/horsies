//! The bodies of the core test child that end their child process or run
//! past their time, for the loss tests of the worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fs::OpenOptions;
use std::future::Future;
use std::io::Write;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::worker::from_manifest::test_child::register_test_durable;
use perennial_core_durable::durable::{
    DurableBodyResult, DurableStepOutcome, DurableTaskRequest, InlineStepConfig, StepRetry,
};
use perennial_core_durable::host::running_body::run_work::{
    run_cancel_signal, run_cancel_state, RunCancelState,
};
use perennial_core_durable::host::WorkflowCode;
use perennial_core_durable::host::{
    DurableBody, DurableBodyFuture, DurableContextHandle, InlineStepCall,
};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};

use super::{input_value, pause_of, succeeded, ABORT_ONCE_TASK, FLOW_OUTPUT};

/// The blocking task: it blocks its thread for the microseconds that its
/// input names (`{"micros": n}`), with no way to stop it from outside, then
/// returns its input.
pub(in crate::worker::from_manifest) const BLOCKING_TASK: &str = "app.tasks.blocking";

/// The durable function that runs a [`BLOCKING_TASK`] step with its own
/// input, waits for it, and returns [`FLOW_OUTPUT`] when the step
/// succeeded.
pub(in crate::worker::from_manifest) const BLOCKING_STEP_FLOW: &str = "app.flows.blocking_step";

/// A second blocking task, with the body of [`BLOCKING_TASK`], for a
/// neighbour with another timeout on the same thread child.
pub(in crate::worker::from_manifest) const NEIGHBOUR_BLOCKING_TASK: &str =
    "app.tasks.blocking_neighbour";

/// The task that outlives its timeout once: while the file that its input
/// names exists (`{"micros": n, "timeout_flag": "<path>"}`), it removes the
/// file and pauses for `ms`; else it returns its input at once.
pub(in crate::worker::from_manifest) const TIMEOUT_ONCE_TASK: &str = "app.tasks.timeout_once";

/// The task that shows the stop request of its run. With the input
/// `{"seen_file": "<path>", "waits": true}` it waits for that request. Then it
/// appends its process id and the cancel state of its run to the file, and
/// returns the request; with no request it returns its input.
pub(in crate::worker::from_manifest) const SHOWS_ITS_STOP_TASK: &str = "app.tasks.shows_its_stop";

/// The durable function that runs a [`TIMEOUT_ONCE_TASK`] step with its own
/// input and returns [`FLOW_OUTPUT`] when the step succeeded.
pub(in crate::worker::from_manifest) const TIMEOUT_ONCE_STEP_FLOW: &str =
    "app.flows.timeout_once_step";

/// The durable function that runs an `ABORT_ONCE_TASK` step with its own
/// input and returns [`FLOW_OUTPUT`] when the step succeeded.
pub(in crate::worker::from_manifest) const ABORT_ONCE_STEP_FLOW: &str = "app.flows.abort_once_step";

/// The task of the inline step of [`INLINE_ABORT_ONCE_FLOW`]: the flow
/// runs its body inline, on the seat of its wake-up.
pub(in crate::worker::from_manifest) const INLINE_TASK: &str = "app.tasks.inline_abort_once";

/// The durable function that runs one inline step of [`INLINE_TASK`] of two
/// attempts: while the file that its input names exists
/// (`{"abort_flag": "<path>"}`), the body removes it and ends the process;
/// else it returns its input. The function returns `{"step": "succeeded"}`
/// or `{"step": "<error code>"}`.
pub(in crate::worker::from_manifest) const INLINE_ABORT_ONCE_FLOW: &str =
    "app.flows.inline_abort_once";

/// The durable function that is stuck once: while the file that its input
/// names exists (`{"micros": n, "stuck_flag": "<path>"}`), its body removes the
/// file and blocks its thread for `ms`, with no way to stop it from
/// outside; else it returns [`FLOW_OUTPUT`].
pub(in crate::worker::from_manifest) const STUCK_ONCE_FLOW: &str = "app.flows.stuck_once";

/// The blocking task that is stuck once, as [`STUCK_ONCE_FLOW`] is; else it
/// returns its input.
pub(in crate::worker::from_manifest) const STUCK_ONCE_TASK: &str = "app.tasks.stuck_once";

/// The durable function that runs one inline step of [`STUCK_ONCE_TASK`], of
/// two attempts, with its own input. It returns what
/// [`INLINE_ABORT_ONCE_FLOW`] returns.
pub(in crate::worker::from_manifest) const INLINE_STUCK_ONCE_FLOW: &str =
    "app.flows.inline_stuck_once";

/// The stored options whose retry policy gives the inline step of
/// [`INLINE_STUCK_ONCE_FLOW`] two attempts, for a loss at the shutdown of its
/// worker.
pub(in crate::worker::from_manifest) const RETRIES_A_LOSS_AT_THE_SHUTDOWN: &[u8] = br#"{"timeout_micros":30000000,"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_AT_WORKER_SHUTDOWN"]}}"#;

/// The stored options whose retry policy gives the inline step of
/// [`INLINE_ABORT_ONCE_FLOW`] two attempts.
const INLINE_STEP_OPTIONS: &[u8] = br#"{"retry_policy":{"max_retries":1,"intervals_micros":[1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"]}}"#;

/// Registers the tasks and the workflow bodies of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry, workflows: &mut WorkflowCode) {
    let blocking: [(&str, Arc<dyn BlockingTaskFn>); 3] = [
        (BLOCKING_TASK, Arc::new(Blocking)),
        (NEIGHBOUR_BLOCKING_TASK, Arc::new(Blocking)),
        (STUCK_ONCE_TASK, Arc::new(StuckOnce)),
    ];
    for (name, task) in blocking {
        registry
            .register(
                name,
                RegisteredTask::Blocking {
                    task,
                    metadata: TaskMetadata::default(),
                },
            )
            .expect("the blocking task registers");
    }
    let on_the_loop: [(&str, Arc<dyn AsyncTaskFn>); 2] = [
        (TIMEOUT_ONCE_TASK, Arc::new(TimeoutOnce)),
        (SHOWS_ITS_STOP_TASK, Arc::new(ShowsItsStop)),
    ];
    for (name, task) in on_the_loop {
        registry
            .register(
                name,
                RegisteredTask::Async {
                    task,
                    metadata: TaskMetadata::default(),
                },
            )
            .expect("the async task registers");
    }
    let bodies = [
        (BLOCKING_STEP_FLOW, blocking_step_flow()),
        (TIMEOUT_ONCE_STEP_FLOW, retried_step_flow(TIMEOUT_ONCE_TASK)),
        (ABORT_ONCE_STEP_FLOW, retried_step_flow(ABORT_ONCE_TASK)),
        (INLINE_ABORT_ONCE_FLOW, inline_abort_once_flow()),
        (INLINE_STUCK_ONCE_FLOW, inline_stuck_once_flow()),
        (STUCK_ONCE_FLOW, stuck_once_flow()),
    ];
    for (name, body) in bodies {
        register_test_durable(workflows, name, body);
    }
}

/// A durable function that runs `task` as a queued step with the run's
/// input and returns [`FLOW_OUTPUT`] when the step succeeded. The attempts of
/// the step come from the task's stored options.
fn retried_step_flow(task: &'static str) -> Arc<dyn DurableBody> {
    Arc::new(move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let request = DurableTaskRequest::new(task, ctx.facts().input.clone());
            let step = ctx.run_step(request).await?;
            let _output = succeeded("the retried step", step)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The file that the input names under `key`, when it names one.
fn flag_of(input: &[u8], key: &str) -> Option<PathBuf> {
    input_value(input)
        .get(key)
        .and_then(Value::as_str)
        .map(PathBuf::from)
}

/// The timeout-once task of [`TIMEOUT_ONCE_TASK`].
struct TimeoutOnce;

impl AsyncTaskFn for TimeoutOnce {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move {
            let flag = flag_of(&output, "timeout_flag");
            if let Some(flag) = flag {
                if std::fs::remove_file(&flag).is_ok() {
                    tokio::time::sleep(pause_of(&output)).await;
                }
            }
            RawTaskResult::Ok(ResultBlocks::from_vec(output))
        })
    }
}

/// The task of [`SHOWS_ITS_STOP_TASK`].
struct ShowsItsStop;

impl AsyncTaskFn for ShowsItsStop {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move {
            let waits = input_value(&input).get("waits").and_then(Value::as_bool);
            if waits == Some(true) {
                let signal = run_cancel_signal().expect("the body runs in a run");
                signal.cancelled().await;
            }
            let state = run_cancel_state();
            let seen_file = flag_of(&input, "seen_file").expect("the input names a file");
            let mut seen = OpenOptions::new()
                .create(true)
                .append(true)
                .open(seen_file)
                .expect("open the file of the test");
            writeln!(seen, "{} {state:?}", std::process::id()).expect("write what the body saw");
            match state {
                RunCancelState::Requested { .. } => RawTaskResult::StopRequested,
                RunCancelState::NotRequested | RunCancelState::NotInARun => {
                    RawTaskResult::Ok(ResultBlocks::from_vec(input))
                }
            }
        })
    }
}

/// The durable function of [`INLINE_ABORT_ONCE_FLOW`].
fn inline_abort_once_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(INLINE_STEP_OPTIONS),
                ..InlineStepConfig::default()
            };
            let step = ctx
                .inline_step(
                    INLINE_TASK.to_owned(),
                    input,
                    config,
                    Vec::new(),
                    |input| async move {
                        if let Some(flag) = flag_of(&input, "abort_flag") {
                            if std::fs::remove_file(&flag).is_ok() {
                                std::process::abort();
                            }
                        }
                        Ok(input)
                    },
                )
                .await?;
            Ok(end_of_the_step(step))
        })
    })
}

/// The result of a function that returns how its one step ended:
/// `{"step": "succeeded"}` or `{"step": "<error code>"}`. Pure.
fn end_of_the_step(step: DurableStepOutcome) -> DurableBodyResult {
    let ended = match step {
        DurableStepOutcome::Succeeded(_) => "succeeded".to_owned(),
        DurableStepOutcome::Failed { error_code, .. } => error_code,
        other @ (DurableStepOutcome::Cancelled { .. } | DurableStepOutcome::KeptRunning { .. }) => {
            format!("{other:?}")
        }
    };
    DurableBodyResult::Completed(json!({ "step": ended }).to_string().into_bytes())
}

/// The durable function of [`INLINE_STUCK_ONCE_FLOW`].
fn inline_stuck_once_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let call = InlineStepCall {
                task_name: STUCK_ONCE_TASK.to_owned(),
                plain_input: ctx.facts().input.clone().into(),
                config: InlineStepConfig {
                    retry: StepRetry::from_stored_options(RETRIES_A_LOSS_AT_THE_SHUTDOWN),
                    ..InlineStepConfig::default()
                },
                end_hooks: Vec::new(),
            };
            Ok(end_of_the_step(ctx.run_inline_step(call).await?))
        })
    })
}

/// The durable function of [`STUCK_ONCE_FLOW`].
fn stuck_once_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            hold_the_thread_once(&ctx.facts().input);
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// Blocks the calling thread for the time that `input` names, while the file
/// that it names as its `stuck_flag` exists; removes that file first.
fn hold_the_thread_once(input: &[u8]) {
    if let Some(flag) = flag_of(input, "stuck_flag") {
        if std::fs::remove_file(&flag).is_ok() {
            std::thread::sleep(pause_of(input));
        }
    }
}

/// The durable function of [`BLOCKING_STEP_FLOW`].
fn blocking_step_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let step = ctx
                .run_step(DurableTaskRequest::new(BLOCKING_TASK, input))
                .await?;
            let _output = succeeded("the blocking step", step)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The blocking task of [`STUCK_ONCE_TASK`].
struct StuckOnce;

impl BlockingTaskFn for StuckOnce {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        hold_the_thread_once(args);
        RawTaskResult::Ok(ResultBlocks::from_vec(args.to_vec()))
    }
}

/// The blocking task of [`BLOCKING_TASK`].
struct Blocking;

impl BlockingTaskFn for Blocking {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        std::thread::sleep(pause_of(args));
        RawTaskResult::Ok(ResultBlocks::from_vec(args.to_vec()))
    }
}
