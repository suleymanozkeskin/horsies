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

use std::path::Path;
use std::sync::Arc;

use serde_json::Value;

use crate::worker::from_manifest::test_child::register_test_durable;
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::host::WorkflowCode;
use perennial_core_durable::host::{DurableBody, DurableBodyFuture, DurableContextHandle};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::registry::task::TaskRegistry;

use super::{core_test_child_command, FLOW_OUTPUT};

/// The durable function that records as many values as its input names
/// (`{"records": n}`) and returns [`FLOW_OUTPUT`]: each record is one step
/// of its segment.
pub(in crate::worker::from_manifest) const SEGMENT_FLOW: &str = "app.flows.segments";

/// The command of a core test child whose processes record their pids in
/// `pid_directory`.
pub(in crate::worker::from_manifest) fn segment_child_command(
    pid_directory: &Path,
) -> ChildCommand {
    core_test_child_command(pid_directory)
}

/// Registers the tasks and the workflow bodies of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(_registry: &mut TaskRegistry, workflows: &mut WorkflowCode) {
    register_test_durable(workflows, SEGMENT_FLOW, records_flow());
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
