//! The bound of a host callback that a core thread waits for.
//!
//! The core calls the host from a core thread (a value codec call) and waits
//! for the answer. The wait has a bound, [`HOST_CALLBACK_BOUND`]. A wait past
//! the bound is the defect `HostCallbackTimedOut`. Only a limited number of
//! callbacks wait at once ([`HostCallbackGate`]), so one thread of the runtime
//! always stays free to run the work that the host waits for.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use perennial_core_model::refusal::{CoreComponent, DefectCause, DefectSubject, PerennialDefect};

/// The longest that a core thread waits for one host callback. It is above the
/// sum of the two waits of the loop watch of a child (5 s and 5 s), so in a
/// child the loop watch acts first on a blocked loop.
pub const HOST_CALLBACK_BOUND: Duration = Duration::from_secs(15);

/// The wait for a host callback ended without the host's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HostCallbackTimedOut {
    /// All permits of the gate were held for the whole bound: the callback was
    /// not posted to the host.
    #[error("no host callback permit became free within {0:?}")]
    NoPermit(Duration),
    /// The host did not answer within the bound after the callback was posted.
    #[error("the host did not answer a callback within {0:?}")]
    NoAnswer(Duration),
}

impl HostCallbackTimedOut {
    /// The defect of a wait past the bound. Pure.
    pub fn defect(self) -> PerennialDefect {
        PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::HostCallback),
            cause: DefectCause::HostCallbackTimedOut,
        }
    }
}

/// The host dropped its reply sender without an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the host dropped a callback without an answer")]
pub struct HostCallbackDropped;

/// Why a host callback gave no answer. Each variant is a different cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HostCallbackFailure {
    #[error(transparent)]
    TimedOut(#[from] HostCallbackTimedOut),
    #[error(transparent)]
    Dropped(#[from] HostCallbackDropped),
}

/// How many host callbacks wait at once.
#[derive(Debug)]
pub struct HostCallbackGate {
    permits: Mutex<usize>,
    freed: Condvar,
}

impl HostCallbackGate {
    /// A gate with `permits` permits.
    pub fn new(permits: NonZeroUsize) -> Arc<HostCallbackGate> {
        Arc::new(HostCallbackGate {
            permits: Mutex::new(permits.get()),
            freed: Condvar::new(),
        })
    }

    /// A gate for a runtime with `worker_threads` threads: one permit less than
    /// the threads, so one thread stays free. A runtime of one thread has one
    /// permit: it has no thread to keep free, and a gate with no permit would
    /// never open.
    pub fn for_worker_threads(worker_threads: NonZeroUsize) -> Arc<HostCallbackGate> {
        let permits = worker_threads.get().saturating_sub(1).max(1);
        HostCallbackGate::new(NonZeroUsize::MIN.saturating_add(permits - 1))
    }

    fn take(self: &Arc<Self>, until: Instant) -> Option<Permit> {
        let mut free = self.permits.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if *free > 0 {
                *free -= 1;
                return Some(Permit {
                    gate: Arc::clone(self),
                });
            }
            let remaining = until.checked_duration_since(Instant::now())?;
            let (guard, _timeout) = self
                .freed
                .wait_timeout(free, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            free = guard;
        }
    }

    /// The permits that no callback holds.
    pub fn free_permits(&self) -> usize {
        *self.permits.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One permit of a gate. Dropping it frees the permit.
struct Permit {
    gate: Arc<HostCallbackGate>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut free = self
            .gate
            .permits
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *free += 1;
        drop(free);
        self.gate.freed.notify_one();
    }
}

/// The sender with which the host answers one callback.
#[derive(Debug)]
pub struct HostReply<T>(SyncSender<T>);

impl<T> HostReply<T> {
    /// Gives the answer. The wait may have ended already; then the answer is
    /// dropped, and the core has raised its defect.
    pub fn answer(self, value: T) {
        // A send fails only when the waiting side ended; the answer is no
        // longer wanted.
        drop(self.0.try_send(value));
    }
}

/// Posts one callback to the host with `post` and waits for its answer, for at
/// most `bound` in total (the wait for a permit counts).
///
/// On a multi-thread tokio runtime the wait runs inside `block_in_place`; on a
/// current-thread runtime, or on a thread with no runtime, it is a plain
/// blocking wait.
///
/// Errors: [`HostCallbackFailure::TimedOut`] when no permit became free or the
/// host did not answer within `bound`; [`HostCallbackFailure::Dropped`] when the
/// host dropped its reply sender. The callback may have run in the host in
/// each case.
pub fn run_bounded_host_callback<T: Send>(
    gate: &Arc<HostCallbackGate>,
    bound: Duration,
    post: impl FnOnce(HostReply<T>),
) -> Result<T, HostCallbackFailure> {
    let started = Instant::now();
    let until = started + bound;
    let wait = move || -> Result<T, HostCallbackFailure> {
        let _permit = gate
            .take(until)
            .ok_or(HostCallbackTimedOut::NoPermit(bound))?;
        let (sender, receiver) = mpsc::sync_channel(1);
        post(HostReply(sender));
        let remaining = until.saturating_duration_since(Instant::now());
        match receiver.recv_timeout(remaining) {
            Ok(value) => Ok(value),
            Err(RecvTimeoutError::Timeout) => Err(HostCallbackTimedOut::NoAnswer(bound).into()),
            Err(RecvTimeoutError::Disconnected) => Err(HostCallbackDropped.into()),
        }
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        Ok(_) | Err(_) => wait(),
    }
}

#[cfg(test)]
mod tests;
