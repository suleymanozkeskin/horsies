//! The durable functions of the core test child that wait for a child run and for a
//! signal: the waits at which a wake-up lingers beside a queued step.

use std::sync::Arc;
use std::time::Duration;

use super::{register_test_durable, succeeded, FLOW_OUTPUT, LEAF_FLOW};
use perennial_core_durable::host::{
    DurableBody, DurableBodyError, DurableBodyFuture, DurableBodyResult, DurableChildRequest,
    DurableContextHandle, GraphTimerTarget, SignalArrival, SignalMatchKey, WaitFirstAnswer,
    WaitMember, WaitUntil, WorkflowCode,
};

/// The durable function that runs [`LEAF_FLOW`] as its child, waits for it at once,
/// and returns [`FLOW_OUTPUT`].
pub(in crate::worker::from_manifest) const CHILD_WAIT_FLOW: &str = "app.flows.child_wait";
/// The durable function that waits for [`WAITED_SIGNAL`] and returns its payload.
pub(in crate::worker::from_manifest) const SIGNAL_WAIT_FLOW: &str = "app.flows.signal_wait";
/// The signal of [`SIGNAL_WAIT_FLOW`].
pub(in crate::worker::from_manifest) const WAITED_SIGNAL: &str = "waited";
/// The bound that a wait for a signal must have: longer than each test.
const SIGNAL_WAIT: Duration = Duration::from_secs(3_600);

/// Registers the workflow bodies of this module in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(workflows: &mut WorkflowCode) {
    register_test_durable(workflows, CHILD_WAIT_FLOW, child_wait_flow());
    register_test_durable(workflows, SIGNAL_WAIT_FLOW, signal_wait_flow());
}

fn child_wait_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let child = DurableChildRequest::new(LEAF_FLOW, b"{}".to_vec());
            let _output = succeeded("the child run", ctx.run_child(child).await?)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

fn signal_wait_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            payload_of_the_signal(&ctx)
                .await
                .map(DurableBodyResult::Completed)
        })
    })
}

async fn payload_of_the_signal(ctx: &DurableContextHandle) -> Result<Vec<u8>, DurableBodyError> {
    let signal = WaitMember::Signal(SignalArrival::Declared {
        name: WAITED_SIGNAL.to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let until = WaitUntil::Bound(GraphTimerTarget::after_duration(SIGNAL_WAIT));
    match ctx.wait_first(vec![signal], until).await? {
        WaitFirstAnswer::SignalReceived { signal, .. } => Ok(signal.payload.clone()),
        other @ (WaitFirstAnswer::StepEnded { .. }
        | WaitFirstAnswer::EndRequested { .. }
        | WaitFirstAnswer::Changed { .. }
        | WaitFirstAnswer::TimeReached { .. }) => {
            panic!("the wait ended without the signal: {other:?}")
        }
    }
}
