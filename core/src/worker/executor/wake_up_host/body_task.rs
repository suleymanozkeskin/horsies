//! The engine task of one run of a wake-up body, as a task of the runtime
//! or on a blocking thread of the runtime.
//!
//! - A body on a shared thread seat is a blocking function: it runs on a
//!   blocking thread, so a body that blocks its thread holds no thread of
//!   the runtime. A body that blocked a runtime thread can hold the thread
//!   that last turned the timer and I/O driver of the runtime while the
//!   other runtime threads sleep, so the host's time limit and cancel grace
//!   would not fire and the child would send no `wake_up_stuck`.
//! - Every other body runs as a task of the runtime.
//! - [`BodyTask::abort`] drops the body at its next await in both places. A
//!   thread cannot be stopped from outside, so a body on a blocking thread
//!   is dropped by its own select on the abort token when its thread comes
//!   back to the runtime.
//! - Effects: it starts one task or one blocking thread per run of a body;
//!   it writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

use super::WakeUpBodyDecision;

/// Where the engine of a wake-up body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpBodyPlace {
    /// A task of the runtime: an isolated seat, or a shared async seat.
    RuntimeTask,
    /// A blocking thread of the runtime: a shared thread seat.
    BlockingThread,
}

/// How a run of a body ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BodyEnd {
    Decided(WakeUpBodyDecision),
    /// The engine panicked with this message, or a fixed text for a payload
    /// that is not text.
    Panicked(String),
    /// The body was dropped at an abort.
    Aborted,
}

/// The join of the engine of one run of a body.
enum BodyJoin {
    Runtime(JoinHandle<WakeUpBodyDecision>),
    /// `None`: the body was dropped at the abort token.
    Blocking {
        join: JoinHandle<Option<WakeUpBodyDecision>>,
        abort: CancellationToken,
    },
}

/// The engine task of one run of a wake-up body.
pub(super) struct BodyTask {
    join: BodyJoin,
}

impl BodyTask {
    /// Starts `body` at `place`. Must run inside the child's runtime.
    pub(super) fn start<F>(place: WakeUpBodyPlace, body: F) -> Self
    where
        F: Future<Output = WakeUpBodyDecision> + Send + 'static,
    {
        let join = match place {
            WakeUpBodyPlace::RuntimeTask => BodyJoin::Runtime(tokio::spawn(body)),
            WakeUpBodyPlace::BlockingThread => {
                let runtime = tokio::runtime::Handle::current();
                let abort = CancellationToken::new();
                let dropped_at = abort.clone();
                let join = tokio::task::spawn_blocking(move || {
                    runtime.block_on(async move {
                        tokio::select! {
                            biased;
                            () = dropped_at.cancelled() => None,
                            decision = body => Some(decision),
                        }
                    })
                });
                BodyJoin::Blocking { join, abort }
            }
        };
        Self { join }
    }

    /// Asks the body to be dropped at its next await.
    pub(super) fn abort(&self) {
        match &self.join {
            BodyJoin::Runtime(join) => join.abort(),
            BodyJoin::Blocking { abort, .. } => abort.cancel(),
        }
    }
}

impl Future for BodyTask {
    type Output = BodyEnd;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<BodyEnd> {
        match &mut self.get_mut().join {
            BodyJoin::Runtime(join) => Pin::new(join).poll(cx).map(|joined| match joined {
                Ok(decision) => BodyEnd::Decided(decision),
                Err(failed) => end_of_failed_join(failed),
            }),
            BodyJoin::Blocking { join, .. } => Pin::new(join).poll(cx).map(|joined| match joined {
                Ok(Some(decision)) => BodyEnd::Decided(decision),
                Ok(None) => BodyEnd::Aborted,
                Err(failed) => end_of_failed_join(failed),
            }),
        }
    }
}

/// The end of a join that failed: a panic of the engine, or a cancel (an
/// abort, or the stop of the runtime). Pure.
fn end_of_failed_join(failed: JoinError) -> BodyEnd {
    match failed.try_into_panic() {
        Ok(payload) => BodyEnd::Panicked(
            match (
                payload.downcast_ref::<&str>(),
                payload.downcast_ref::<String>(),
            ) {
                (Some(text), _) => (*text).to_owned(),
                (None, Some(text)) => text.clone(),
                (None, None) => "the panic payload is not text".to_owned(),
            },
        ),
        Err(_cancelled) => BodyEnd::Aborted,
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    /// A body that awaits, blocks its thread for `held`, then awaits again
    /// (as the engine does after a body returns) and yields.
    async fn blocking_body(held: Duration) -> WakeUpBodyDecision {
        tokio::time::sleep(Duration::from_millis(20)).await;
        std::thread::sleep(held);
        tokio::time::sleep(Duration::from_millis(1)).await;
        WakeUpBodyDecision::Yield { steps_recorded: 0 }
    }

    /// A body whose engine panics.
    async fn panicking_body() -> WakeUpBodyDecision {
        panic!("engine defect")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timer_of_the_host_fires_while_a_body_on_a_blocking_thread_blocks_it() {
        let started = Instant::now();
        let body = BodyTask::start(
            WakeUpBodyPlace::BlockingThread,
            blocking_body(Duration::from_secs(4)),
        );
        tokio::pin!(body);
        let fired_first = tokio::select! {
            biased;
            _ended = &mut body => false,
            () = tokio::time::sleep(Duration::from_millis(500)) => true,
        };
        assert!(fired_first, "the body ended before the timer");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        body.abort();
        assert_eq!(
            body.await,
            BodyEnd::Aborted,
            "dropped when its thread came back"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_body_on_either_place_gives_its_decision_and_a_panic_gives_its_text() {
        for place in [
            WakeUpBodyPlace::RuntimeTask,
            WakeUpBodyPlace::BlockingThread,
        ] {
            let decided = BodyTask::start(place, blocking_body(Duration::ZERO)).await;
            assert_eq!(
                decided,
                BodyEnd::Decided(WakeUpBodyDecision::Yield { steps_recorded: 0 })
            );
            let panicked = BodyTask::start(place, panicking_body()).await;
            assert_eq!(panicked, BodyEnd::Panicked("engine defect".to_owned()));
        }
    }
}
