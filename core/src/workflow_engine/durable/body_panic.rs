//! The panic of a durable function body: the body raised. The engine catches
//! it in the poll that panicked and quarantines the run with
//! `WORKFLOW_CODE_RAISED` (where: the durable function body), in the
//! engine's own transaction, as for any other error that the body raised.
//! The wake-up ends with the quarantine (seat end 5); it never ends as a
//! crash of its child process, which no exit facts back.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail};

/// The future of one run of a durable function body.
pub(super) type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// A durable function body whose panic is caught in the poll that panicked.
/// The body is not polled after its panic.
pub(super) struct CaughtBody<'a> {
    body: BodyFuture<'a>,
}

impl<'a> CaughtBody<'a> {
    pub(super) fn new(body: BodyFuture<'a>) -> Self {
        Self { body }
    }
}

impl Future for CaughtBody<'_> {
    type Output = Result<DurableBodyResult, DurableBodyError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let body = self.body.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| body.poll(cx))) {
            Ok(polled) => polled,
            // A crash of a test runtime is no panic of the body: it goes on
            // unwinding to the step boundary of the runtime.
            Err(payload) if crate::test_runtime::is_crash_payload(payload.as_ref()) => {
                std::panic::resume_unwind(payload)
            }
            Err(payload) => Poll::Ready(Err(DurableBodyError::Quarantine(body_panicked(
                payload.as_ref(),
            )))),
        }
    }
}

/// The quarantine detail of a body that panicked with `payload`: the code
/// raised in the durable function body, with the panic's text. Pure.
fn body_panicked(payload: &(dyn Any + Send)) -> QuarantineDetail {
    let text = match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "the panic payload is not text".to_owned(),
    };
    QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        &format!("the durable function body panicked: {text}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A body that panics ends with the quarantine of code raised in the
    /// body, with its text; a body that returns gives its result. The panic
    /// is raised with `resume_unwind`, which runs no panic hook, so the test
    /// prints nothing.
    #[tokio::test]
    async fn a_panicking_body_ends_as_code_raised_and_a_returning_body_as_its_result() {
        let panicking: BodyFuture<'static> = Box::pin(async {
            tokio::task::yield_now().await;
            if std::hint::black_box(true) {
                std::panic::resume_unwind(Box::new("the input was 7"));
            }
            Ok(DurableBodyResult::Completed(Vec::new()))
        });
        match CaughtBody::new(panicking).await {
            Err(DurableBodyError::Quarantine(detail)) => {
                let rendered =
                    crate::workflow_engine::quarantine::render_quarantine_detail(&detail);
                assert!(rendered.contains("the input was 7"), "{rendered}");
                assert_eq!(
                    detail.reason(),
                    crate::catalog::QuarantineReason::WorkflowCodeRaised
                );
            }
            other => panic!("the panic quarantines: {other:?}"),
        }
        let returning: BodyFuture<'static> =
            Box::pin(async { Ok(DurableBodyResult::Completed(b"1".to_vec())) });
        assert!(matches!(
            CaughtBody::new(returning).await,
            Ok(DurableBodyResult::Completed(_))
        ));
    }
}
