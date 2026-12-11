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

use std::sync::Arc;

use crate::core::registry::task::TaskRegistry;
use crate::core::task::fn_trait::{BlockingTaskFn, TaskMetadata};
use crate::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use crate::worker::executor::child_host::{ChildWorkflows, DurableBody, DurableBodyFuture};
use crate::workflow_engine::durable::{DurableBodyResult, DurableContext, DurableTaskRequest};

use super::{pause_of, succeeded, FLOW_OUTPUT};

/// The blocking task: it blocks its thread for the milliseconds that its
/// input names (`{"ms": n}`), with no way to stop it from outside, then
/// returns its input.
pub(in crate::worker::from_manifest) const BLOCKING_TASK: &str = "app.tasks.blocking";

/// The durable function that runs a [`BLOCKING_TASK`] step with its own
/// input, waits for it, and returns [`FLOW_OUTPUT`] when the step
/// succeeded.
pub(in crate::worker::from_manifest) const BLOCKING_STEP_FLOW: &str = "app.flows.blocking_step";

/// Registers the tasks and the workflow bodies of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry, workflows: &mut ChildWorkflows) {
    registry
        .register(
            BLOCKING_TASK,
            RegisteredTask::Blocking {
                task: Arc::new(Blocking),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the blocking task registers");
    workflows
        .register_durable(BLOCKING_STEP_FLOW, 1, blocking_step_flow())
        .expect("the durable function registers");
}

/// The durable function of [`BLOCKING_STEP_FLOW`].
fn blocking_step_flow() -> DurableBody {
    Arc::new(|ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
        Box::pin(async move {
            let input = ctx.input().to_vec();
            let step = ctx
                .run_task(DurableTaskRequest::new(BLOCKING_TASK, input))
                .await?;
            let _output = succeeded("the blocking step", step)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The blocking task of [`BLOCKING_TASK`].
struct Blocking;

impl BlockingTaskFn for Blocking {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        std::thread::sleep(pause_of(args));
        RawTaskResult::Ok(ResultBlocks::from_vec(args.to_vec()))
    }
}
