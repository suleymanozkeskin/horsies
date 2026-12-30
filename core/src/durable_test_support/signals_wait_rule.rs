//! Helpers of the tests of `workflow_engine::signals::wait_rule_tests`.

use crate::durable::frontier::DurableContext;
use crate::durable::waits::SignalArrival;
use crate::durable::DurableTurnOutcome;
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::signals::{request, send, turn, BodyFuture};
use perennial_core_store::workflow_engine::signals::{
    SignalDelivery, SignalMatchKey, SignalSendAnswer, SignalSendError,
};
use uuid::Uuid;

/// The durable function whose waits these tests answer: it takes `approval`
/// (a buffer of two) and `ask`.
pub(crate) const WAITER: &str = "dur.sig";

/// The payloads of the approvals, in the order in which a test sends them.
pub(crate) const FIRST_APPROVAL: &[u8] = b"\"first\"";

pub(crate) fn early_approval() -> SignalArrival {
    SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    }
}

/// Runs the next due wake-up, whose code stops at an open wait.
pub(crate) async fn suspends<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let report = turn(h, body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected an open wait, got {:?}",
        report.outcome
    );
}

pub(crate) async fn send_approval(
    h: &GraphTestHarness,
    run: Uuid,
    payload: &[u8],
) -> Result<SignalSendAnswer, SignalSendError> {
    send(h, request(h, run, WAITER, "approval", payload)).await
}

/// What the sender of an accepted approval was told: its delivery, and the
/// approvals that wait in the buffer.
pub(crate) async fn told(h: &GraphTestHarness, run: Uuid, payload: &[u8]) -> (SignalDelivery, u32) {
    let answer = send_approval(h, run, payload)
        .await
        .expect("the approval is accepted");
    let SignalSendAnswer::Accepted {
        delivery, buffered, ..
    } = answer
    else {
        panic!("expected an accepted approval, got {answer:?}");
    };
    (delivery, buffered)
}
