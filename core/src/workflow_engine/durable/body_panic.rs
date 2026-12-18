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

use crate::host::{DurableContextHandle, DurableSuspendToken, HostBodyEnd};
use crate::refusal::BoundedText;
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail};

/// The future of one run of a durable function body.
pub(super) type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// How a body ended, before the engine's rule decides what the end means.
#[derive(Debug)]
pub(super) enum RawBodyEnd {
    /// The body's future finished with this result.
    Finished(Result<DurableBodyResult, DurableBodyError>),
    /// The body unwound with the [`DurableSuspendToken`].
    SuspendToken,
    /// The body's future stayed pending while the context was sealed and no
    /// call was in flight.
    SealedPending,
    /// The body panicked with another payload; the text is the panic's.
    Panicked(String),
}

/// A durable function body whose panic is caught in the poll that panicked.
/// The body is not polled after its panic.
pub(super) struct CaughtBody<Body> {
    body: Pin<Box<Body>>,
    watched: Option<DurableContextHandle>,
}

impl<Body> CaughtBody<Body> {
    /// A body that ends only by finishing or by panicking.
    pub(super) fn new(body: Body) -> Self {
        Self {
            body: Box::pin(body),
            watched: None,
        }
    }

    /// A body whose context is `handle`: a poll that returns `Pending` while
    /// the handle is sealed and no call is in flight ends the body
    /// ([`RawBodyEnd::SealedPending`]); the engine then drops it.
    pub(super) fn watching(body: Body, handle: DurableContextHandle) -> Self {
        Self {
            body: Box::pin(body),
            watched: Some(handle),
        }
    }
}

impl<Body> Future for CaughtBody<Body>
where
    Body: Future<Output = Result<DurableBodyResult, DurableBodyError>>,
{
    type Output = RawBodyEnd;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let body = this.body.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| body.poll(cx))) {
            Ok(Poll::Ready(result)) => Poll::Ready(RawBodyEnd::Finished(result)),
            Ok(Poll::Pending) => match &this.watched {
                Some(handle) if handle.is_sealed_and_idle() => {
                    Poll::Ready(RawBodyEnd::SealedPending)
                }
                Some(_) | None => Poll::Pending,
            },
            // A crash of a test runtime is no panic of the body: it goes on
            // unwinding to the step boundary of the runtime.
            Err(payload) if crate::test_runtime::is_crash_payload(payload.as_ref()) => {
                std::panic::resume_unwind(payload)
            }
            Err(payload) if payload.is::<DurableSuspendToken>() => {
                Poll::Ready(RawBodyEnd::SuspendToken)
            }
            Err(payload) => Poll::Ready(RawBodyEnd::Panicked(panic_text(payload.as_ref()))),
        }
    }
}

/// The text of a panic payload. Pure.
fn panic_text(payload: &(dyn Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "the panic payload is not text".to_owned(),
    }
}

/// The meaning of how a body ended, by the one rule of the engine
/// ([`DurableContextHandle::settle_body_end`]). A body that finished with an
/// error gives that error: the error is the answer of a call of the body.
pub(super) async fn settle_raw_body_end(
    handle: &DurableContextHandle,
    end: RawBodyEnd,
) -> Result<DurableBodyResult, DurableBodyError> {
    handle.raise_recorded_crash();
    match end {
        RawBodyEnd::Finished(Ok(result)) => {
            handle.settle_body_end(HostBodyEnd::Returned(result)).await
        }
        RawBodyEnd::Finished(Err(error)) => Err(error),
        RawBodyEnd::SuspendToken | RawBodyEnd::SealedPending => {
            handle.settle_body_end(HostBodyEnd::Suspended).await
        }
        RawBodyEnd::Panicked(text) => {
            handle
                .settle_body_end(HostBodyEnd::Raised {
                    error_type: BoundedText::new("the durable function body panicked"),
                    message: BoundedText::new(&text),
                })
                .await
        }
    }
}

/// The result of a body that ended for a host with no settle rule: a dry
/// replay. A panic is the quarantine of code raised in the body; the suspend
/// token and a sealed pending body do not occur there.
pub(super) fn legacy_result(end: RawBodyEnd) -> Result<DurableBodyResult, DurableBodyError> {
    match end {
        RawBodyEnd::Finished(result) => result,
        RawBodyEnd::Panicked(text) => Err(DurableBodyError::Quarantine(body_panicked(&text))),
        RawBodyEnd::SuspendToken | RawBodyEnd::SealedPending => Err(DurableBodyError::Quarantine(
            body_panicked("the body ended as a suspend where the host has no suspend rule"),
        )),
    }
}

/// The quarantine detail of a body that panicked with `text`: the code
/// raised in the durable function body, with the panic's text. Pure.
pub(super) fn body_panicked(text: &str) -> QuarantineDetail {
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
        match legacy_result(CaughtBody::new(panicking).await) {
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
            legacy_result(CaughtBody::new(returning).await),
            Ok(DurableBodyResult::Completed(_))
        ));
    }
}
