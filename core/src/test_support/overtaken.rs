//! A read that another session overtakes: work runs between two statements of the read.

use std::future::Future;

use tokio::sync::mpsc;

use crate::db::step_gate::{with_step_gate, SessionIndex, StepArrival, StepGate};

/// The one gated session: the read.
const READER: SessionIndex = SessionIndex(0);

fn release(arrival: StepArrival) {
    arrival
        .release
        .send(())
        .expect("the read waits at its gate");
}

/// Runs `read`, and `meanwhile` before the statement `statement` of `read`.
/// Gives the answer of `read`.
pub(crate) async fn overtaken_before<T>(
    statement: &'static str,
    read: impl Future<Output = T>,
    meanwhile: impl Future<Output = ()>,
) -> T {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(READER, arrivals), read);
    let (answer, ()) = tokio::join!(gated, async {
        let at_statement = loop {
            let next = arrived
                .recv()
                .await
                .unwrap_or_else(|| panic!("the read ended before its statement {statement}"));
            match next.statement == statement {
                true => break next,
                false => release(next),
            }
        };
        meanwhile.await;
        release(at_statement);
        while let Some(next) = arrived.recv().await {
            release(next);
        }
    });
    answer
}
