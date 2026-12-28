//! A future whose panic is caught in the poll that panicked.
//!
//! [`caught`] wraps a future that a supervisor awaits. A panic of the future
//! does not unwind into the supervisor's task: the await gives the text of
//! the panic ([`Panicked`]), and the future is not polled again.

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
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::refusal::PerennialDefect;

/// The panic of a future: the text of its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Panicked(pub(crate) String);

impl Panicked {
    /// The panic of `payload`: its text when it is text, the text of its cause
    /// when it is a Perennial defect, else a fixed text that says it is not. Pure.
    pub(crate) fn of_payload(payload: &(dyn Any + Send)) -> Self {
        let text = match (
            payload.downcast_ref::<&str>(),
            payload.downcast_ref::<String>(),
            payload.downcast_ref::<PerennialDefect>(),
        ) {
            (Some(text), _, _) => (*text).to_owned(),
            (None, Some(text), _) => text.clone(),
            (None, None, Some(defect)) => format!("defect: {}", defect.cause.text()),
            (None, None, None) => "the panic payload is not text".to_owned(),
        };
        Self(text)
    }
}

/// A future `F` whose panic is caught ([`caught`]).
pub(crate) struct Caught<F: Future> {
    future: Pin<Box<F>>,
}

/// `future`, with its panic caught in the poll that panicked.
pub(crate) fn caught<F: Future>(future: F) -> Caught<F> {
    Caught {
        future: Box::pin(future),
    }
}

impl<F: Future> Future for Caught<F> {
    type Output = Result<F::Output, Panicked>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = self.future.as_mut();
        match catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(Panicked::of_payload(payload.as_ref()))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic is an `Err` with its text; a return is an `Ok`. The panic is
    /// raised with `resume_unwind`, which runs no panic hook.
    #[tokio::test]
    async fn a_panicking_future_gives_its_text_and_a_returning_future_its_output() {
        let panicking = caught(async {
            tokio::task::yield_now().await;
            if std::hint::black_box(true) {
                std::panic::resume_unwind(Box::new("the loop broke"));
            }
            7_u32
        });
        assert_eq!(panicking.await, Err(Panicked("the loop broke".to_owned())));
        assert_eq!(caught(async { 7_u32 }).await, Ok(7));
    }
}
