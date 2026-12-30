//! The run of a durable function body to its end, and the panic of a body.
//!
//! - The body runs as the code of its wake-up ([`run_body_to_its_end`]): the
//!   work that it leaves belongs to the wake-up, and code that it left behind
//!   does not use its context any more.
//! - A panic says that the body raised. The engine catches it in the poll that
//!   panicked, or in the drop of a body that the engine ends (a destructor of
//!   the body panicked). It quarantines the run with `WORKFLOW_CODE_RAISED`
//!   (where: the durable function body), in the engine's own transaction, as for
//!   any other error that the body raised. The wake-up ends with the quarantine
//!   (seat end 5); it never ends as a crash of its child process, which no exit
//!   facts back.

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

use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::host::running_body::wake_up_body_scope::WakeUpBodyScope;
use crate::host::{DurableContextHandle, DurableSuspendToken, HostBodyEnd};
use perennial_core_model::refusal::BoundedText;
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};

/// The future of one run of a durable function body.
pub(super) type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// The start of a durable function body over the handle of its context. One type for all bodies:
/// what drives a body is compiled once, and not once for each body.
pub(super) type BodyStart<'a> = Box<dyn FnOnce(DurableContextHandle) -> BodyFuture<'a> + Send + 'a>;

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

/// How the drop of a body went. The drop runs the destructors of the values
/// that the body holds, which are code of the app.
#[derive(Debug)]
enum BodyDrop {
    Done,
    /// A destructor panicked; the text is the panic's.
    Panicked(String),
}

/// How a body ended, and how its drop went.
#[derive(Debug)]
pub(super) struct EndedBody {
    end: RawBodyEnd,
    drop: BodyDrop,
}

/// A durable function body whose panic is caught, in the poll or in the drop
/// that panicked. The body is not polled after its panic.
pub(super) struct CaughtBody<'body> {
    body: BodyFuture<'body>,
    watched: Option<DurableContextHandle>,
}

impl<'body> CaughtBody<'body> {
    /// A body that ends only by finishing or by panicking.
    pub(super) fn new(body: BodyFuture<'body>) -> Self {
        Self {
            body,
            watched: None,
        }
    }

    /// The body that `start` makes, whose context is `handle`. The start runs in the first
    /// poll, so its panic is caught as one of the body. A poll that returns `Pending` while
    /// the handle is sealed and no call is in flight ends the body
    /// ([`RawBodyEnd::SealedPending`]); the engine then drops it.
    pub(super) fn watching(start: BodyStart<'body>, handle: DurableContextHandle) -> Self {
        let started_with = handle.clone();
        Self {
            body: Box::pin(async move { start(started_with).await }),
            watched: Some(handle),
        }
    }

    /// Drops the body, which ended with `end`.
    fn dropped(self, end: RawBodyEnd) -> EndedBody {
        let Self { body, watched: _ } = self;
        let drop = match std::panic::catch_unwind(AssertUnwindSafe(|| std::mem::drop(body))) {
            Ok(()) => BodyDrop::Done,
            Err(payload)
                if perennial_core_model::core::crash_points::is_crash_payload(payload.as_ref()) =>
            {
                std::panic::resume_unwind(payload)
            }
            Err(payload) => BodyDrop::Panicked(panic_text(payload.as_ref())),
        };
        EndedBody { end, drop }
    }

    /// Runs the body to its end and drops it, outside of a wake-up (a dry
    /// replay).
    pub(super) async fn run_and_drop(mut self) -> EndedBody {
        let end = (&mut self).await;
        self.dropped(end)
    }
}

/// Runs `body`, the durable body over the context `handle`, as the code of the
/// wake-up of the scope `work`, and drops it.
///
/// - A body that gave its end closes the context: code that it left behind
///   records nothing from then on. The call that still runs (the body dropped
///   its awaitable) goes on to its end first. The work that the body left has
///   its cancel grace.
/// - A body that a suspend, a stop or a failure ended was stopped: its work is
///   asked to stop, and then the body is dropped.
/// - A body that the engine finds pending on a sealed context gave no end. The
///   code of a host program can go on after its suspend, and the context answers
///   its calls as calls after the suspend. So the engine waits for that code
///   before it decides the end, but not for code that does not stop after its
///   cancel rounds.
///
/// Not done: the wait for the work of a body that gave its end
/// ([`WakeUpBodyScope::all_ended`]).
pub(super) async fn run_body_to_its_end(
    mut body: CaughtBody<'_>,
    handle: &DurableContextHandle,
    work: &WakeUpBodyScope,
) -> EndedBody {
    let end = work
        .run_body(async {
            let end = (&mut body).await;
            // The crash of a test runtime is the death of its process: nothing
            // waits after it.
            handle.raise_recorded_crash();
            if end.is_given_by_the_body() {
                handle.close().await;
            }
            end
        })
        .await;
    if handle.suspend_is_armed() {
        work.body_was_stopped();
    }
    let is_given = end.is_given_by_the_body();
    let ended = work.run_now(|| body.dropped(end));
    if !is_given {
        work.rounds_over().await;
    }
    ended
}

impl RawBodyEnd {
    /// Whether the body gave this end: it returned, raised or panicked. A body
    /// that is pending on a sealed context gave none. Pure.
    fn is_given_by_the_body(&self) -> bool {
        match self {
            Self::Finished(_) | Self::SuspendToken | Self::Panicked(_) => true,
            Self::SealedPending => false,
        }
    }
}

impl Future for CaughtBody<'_> {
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
            Err(payload)
                if perennial_core_model::core::crash_points::is_crash_payload(payload.as_ref()) =>
            {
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
///
/// A panic in the drop of the body quarantines the run, as a panic of the body
/// does. A failure or a stop that ended the wake-up before it stays its end.
pub(super) async fn settle_ended_body(
    handle: &DurableContextHandle,
    ended: EndedBody,
) -> Result<DurableBodyResult, DurableBodyError> {
    let EndedBody { end, drop } = ended;
    let settled = settle_raw_body_end(handle, end).await;
    match drop {
        BodyDrop::Done => settled,
        BodyDrop::Panicked(text) => after_a_panic_in_the_drop(settled, &text),
    }
}

/// The end of a body that settled as `settled`, and whose drop panicked with
/// `text`. Pure.
fn after_a_panic_in_the_drop(
    settled: Result<DurableBodyResult, DurableBodyError>,
    text: &str,
) -> Result<DurableBodyResult, DurableBodyError> {
    match settled {
        Ok(_) | Err(DurableBodyError::Suspend(_) | DurableBodyError::WorkflowFailed { .. }) => {
            Err(DurableBodyError::Quarantine(body_panicked(text)))
        }
        Err(
            earlier @ (DurableBodyError::Quarantine(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::LostClaim
            | DurableBodyError::RunNotActive { .. }
            | DurableBodyError::RunAbsent
            | DurableBodyError::CallDeferred { .. }
            | DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::Broker(_)
            | DurableBodyError::DatabaseFailureOfCall { .. }),
        ) => Err(earlier),
    }
}

/// The meaning of the end `end` of a body, without its drop
/// ([`settle_ended_body`]).
///
/// A database failure that a call showed to the body holds its text only. A
/// body that passes it on ends as one that raised it: the seal of the context
/// has the original, and the wake-up ends with that.
async fn settle_raw_body_end(
    handle: &DurableContextHandle,
    end: RawBodyEnd,
) -> Result<DurableBodyResult, DurableBodyError> {
    handle.raise_recorded_crash();
    match end {
        RawBodyEnd::Finished(Ok(result)) => {
            handle.settle_body_end(HostBodyEnd::Returned(result)).await
        }
        RawBodyEnd::Finished(Err(DurableBodyError::DatabaseFailureOfCall { detail })) => {
            handle
                .settle_body_end(HostBodyEnd::Raised {
                    error_type: BoundedText::new("the durable function body passed on"),
                    message: detail,
                })
                .await
        }
        // A replay test shows a suspend to the body in place of what it found. A body
        // that passes it on ends as one that suspends, and the seal has the finding.
        RawBodyEnd::Finished(Err(DurableBodyError::Suspend(_))) if handle.is_replay_test() => {
            handle.settle_body_end(HostBodyEnd::Suspended).await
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
                    perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(
                        &detail,
                    );
                assert!(rendered.contains("the input was 7"), "{rendered}");
                assert_eq!(
                    detail.reason(),
                    perennial_core_model::catalog::QuarantineReason::WorkflowCodeRaised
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

    /// A value whose destructor panics with its text, with no panic hook.
    struct PanicsInItsDrop;

    impl Drop for PanicsInItsDrop {
        fn drop(&mut self) {
            std::panic::resume_unwind(Box::new("the file did not close"));
        }
    }

    /// The panic of a destructor is caught in the drop of the body, and is the
    /// error of a body that suspended or returned. A failure that ended the
    /// wake-up before it stays the end.
    #[tokio::test]
    async fn a_panic_in_the_drop_of_a_body_is_a_panic_of_the_body() {
        let held = PanicsInItsDrop;
        let pending = CaughtBody::new(Box::pin(async move {
            let _held = held;
            std::future::pending::<Result<DurableBodyResult, DurableBodyError>>().await
        }));
        let text = match pending.dropped(RawBodyEnd::SealedPending).drop {
            BodyDrop::Panicked(text) => text,
            BodyDrop::Done => panic!("the destructor of the body panics"),
        };
        assert_eq!(text, "the file did not close");

        let returned = Ok(DurableBodyResult::Completed(b"1".to_vec()));
        match after_a_panic_in_the_drop(returned, &text) {
            Err(DurableBodyError::Quarantine(detail)) => {
                let rendered =
                    perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(
                        &detail,
                    );
                assert!(rendered.contains("the file did not close"), "{rendered}");
            }
            other => panic!("the panic quarantines: {other:?}"),
        }
        assert!(matches!(
            after_a_panic_in_the_drop(Err(DurableBodyError::LostClaim), &text),
            Err(DurableBodyError::LostClaim)
        ));
    }
}
