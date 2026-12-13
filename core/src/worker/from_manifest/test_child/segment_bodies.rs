//! The bodies of the core test child for the segment limit tests of the
//! worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::ffi::OsString;
use std::path::Path;
use std::sync::Arc;

use serde_json::Value;

use crate::broker::registries::{SegmentStepLimit, TEST_DURABLE_SEGMENT_STEPS};
use crate::core::registry::task::TaskRegistry;
use crate::host::{DurableBody, DurableBodyFuture, DurableContextHandle};
use crate::worker::executor::child_host::ChildWorkflows;
use crate::worker::executor::supervisor::ChildCommand;
use crate::workflow_engine::durable::DurableBodyResult;

use super::{core_test_child_command, FLOW_OUTPUT};

/// The durable function that records as many values as its input names
/// (`{"records": n}`) and returns [`FLOW_OUTPUT`]: each record is one step
/// of its segment.
pub(in crate::worker::from_manifest) const SEGMENT_FLOW: &str = "app.flows.segments";

/// The argument before the segment step limit that the child registers
/// [`SEGMENT_FLOW`] with.
const SEGMENT_LIMIT_ARGUMENT: &str = "--horsies-test-child-segment-limit";

/// The command of a core test child whose [`SEGMENT_FLOW`] has the segment
/// limit `limit`, and whose processes record their pids in `pid_directory`.
pub(in crate::worker::from_manifest) fn segment_child_command(
    pid_directory: &Path,
    limit: SegmentStepLimit,
) -> ChildCommand {
    let mut command = core_test_child_command(pid_directory);
    let child_mode = command
        .args
        .pop()
        .expect("the child command ends with the child mode argument");
    command.args.push(SEGMENT_LIMIT_ARGUMENT.into());
    command.args.push(limit.get().to_string().into());
    command.args.push(child_mode);
    command
}

/// The segment limit that the arguments of this child name; the limit of
/// the tests of the core when they name none.
///
/// # Panics
///
/// When the argument names a limit that is no segment limit: the command of
/// the test is built by [`segment_child_command`].
fn segment_limit_of(arguments: &[OsString]) -> SegmentStepLimit {
    let Some(at) = arguments
        .iter()
        .position(|argument| argument == SEGMENT_LIMIT_ARGUMENT)
    else {
        return TEST_DURABLE_SEGMENT_STEPS;
    };
    let text = arguments[at + 1].to_string_lossy().into_owned();
    let limit: u32 = text
        .parse()
        .expect("the segment limit argument is a number");
    SegmentStepLimit::new(limit).expect("the segment limit argument is a segment limit")
}

/// Registers the tasks and the workflow bodies of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(_registry: &mut TaskRegistry, workflows: &mut ChildWorkflows) {
    let arguments: Vec<OsString> = std::env::args_os().collect();
    workflows
        .register_durable(
            SEGMENT_FLOW,
            1,
            segment_limit_of(&arguments),
            records_flow(),
        )
        .expect("the durable function registers");
}

/// The number of values that the run input `input` names.
///
/// # Panics
///
/// When the input is not `{"records": n}`: a defect of the test.
fn records_of(input: &[u8]) -> u64 {
    let value: Value = serde_json::from_slice(input).expect("the input is JSON");
    value["records"]
        .as_u64()
        .expect("the input names its records")
}

/// The body of [`SEGMENT_FLOW`].
fn records_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            for _record in 0..records_of(&ctx.facts().input) {
                let _step = ctx.record(|| b"1".to_vec()).await?;
            }
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}
