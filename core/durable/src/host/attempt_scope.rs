//! The attempt that a running body can reach: the scope around an inline step
//! body, and the reads of the body.
//!
//! The core runs a registered task body (`AsyncTaskFn::execute`,
//! `BlockingTaskFn::execute`), which takes the input bytes only. The attempt
//! of the run (its fence and its path to the operations) reaches the body as a
//! scope: the core sets it around the body, and the client's body wrapper
//! reads it with [`current_attempt`]. The scope of a blocking body holds the
//! runtime of the attempt too ([`runtime_of_blocking_attempt`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cell::RefCell;
use std::future::Future;

use tokio::runtime::Handle;

use perennial_core_operations::client_calls::attempt::AttemptHandle;

tokio::task_local! {
    static ASYNC_ATTEMPT: AttemptHandle;
}

/// The scope of a blocking body.
#[derive(Clone)]
struct BlockingAttempt {
    attempt: AttemptHandle,
    /// The runtime that drives the calls of the attempt and its connections.
    runtime: Handle,
}

thread_local! {
    static BLOCKING_ATTEMPT: RefCell<Option<BlockingAttempt>> = const { RefCell::new(None) };
}

/// A read of the attempt outside any scope of a body that has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no attempt is in scope: the code does not run inside the body of a task attempt")]
pub struct NoAttemptInScope;

/// The attempt of the running body.
///
/// Errors: [`NoAttemptInScope`] outside the scope of a body with an attempt.
pub fn current_attempt() -> Result<AttemptHandle, NoAttemptInScope> {
    let of_async = ASYNC_ATTEMPT.try_with(AttemptHandle::clone).ok();
    let of_blocking = BLOCKING_ATTEMPT.with(|slot| {
        let scope = slot.borrow();
        scope.as_ref().map(|open| open.attempt.clone())
    });
    of_async.or(of_blocking).ok_or(NoAttemptInScope)
}

/// The runtime of the process that runs the blocking body on this thread. The
/// thread of a seat belongs to no runtime, so the body cannot read it from
/// tokio.
///
/// Errors: [`NoAttemptInScope`] outside the scope of a blocking body.
pub fn runtime_of_blocking_attempt() -> Result<Handle, NoAttemptInScope> {
    BLOCKING_ATTEMPT
        .with(|slot| {
            let scope = slot.borrow();
            scope.as_ref().map(|open| open.runtime.clone())
        })
        .ok_or(NoAttemptInScope)
}

/// Runs `body` with `attempt` in the scope of an async body.
pub async fn with_async_attempt<F: Future>(attempt: AttemptHandle, body: F) -> F::Output {
    ASYNC_ATTEMPT.scope(attempt, body).await
}

/// Runs `body` on this thread with `attempt` and `runtime`, the runtime of the
/// process that runs the body, in the scope of a blocking body. The scope ends
/// when `body` returns or unwinds.
pub fn with_blocking_attempt<R>(
    attempt: AttemptHandle,
    runtime: Handle,
    body: impl FnOnce() -> R,
) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BLOCKING_ATTEMPT.with(|slot| *slot.borrow_mut() = None);
        }
    }
    BLOCKING_ATTEMPT.with(|slot| *slot.borrow_mut() = Some(BlockingAttempt { attempt, runtime }));
    let _reset = Reset;
    body()
}
