//! The bodies of the core test child for the timer tests of the worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use crate::core::registry::task::TaskRegistry;
use crate::host::WorkflowCode;
use crate::host::{DurableBody, DurableBodyFuture, DurableContextHandle};
use crate::worker::from_manifest::test_child::register_test_durable;
use crate::workflow_engine::durable::{DurableBodyResult, DurableSleepRequest};

use super::FLOW_OUTPUT;

/// The durable function that sleeps for [`SLEEP_LENGTH`] and returns
/// [`FLOW_OUTPUT`].
pub(in crate::worker::from_manifest) const SLEEP_FLOW: &str = "app.flows.sleep_once";

/// The length of the sleep of [`SLEEP_FLOW`].
pub(in crate::worker::from_manifest) const SLEEP_LENGTH: Duration = Duration::from_secs(3);

/// Registers the workflow bodies of this module in the app of the core test
/// child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(_registry: &mut TaskRegistry, workflows: &mut WorkflowCode) {
    register_test_durable(
        workflows,
        SLEEP_FLOW,
        crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS,
        sleep_flow(),
    );
}

fn sleep_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(SLEEP_LENGTH)).await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}
