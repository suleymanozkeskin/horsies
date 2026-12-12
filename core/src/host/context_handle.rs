//! The handle of the context of one durable wake-up.
//!
//! [`DurableContextHandle`] is the type that a durable body holds. Cloning it
//! shares the context. Its invariants live here: one context call at a time
//! ([`CallLatch`], [`CallInFlight`]) and the suspend flag that the engine reads
//! after a pending poll ([`SuspendFlag`]). The context calls themselves are
//! methods that a later package adds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::refusal::{CoreComponent, DefectCause, DefectSubject, HorsiesDefect};
use crate::workflow_engine::durable::DurableContext;

/// A context call began while another call of the same body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a durable context call began while another call of the body runs")]
pub struct CallWhileAnotherRuns;

impl CallWhileAnotherRuns {
    /// The defect that the body meets: the run quarantines with
    /// `WORKFLOW_CODE_RAISED` and this text.
    pub fn defect(self) -> HorsiesDefect {
        HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::DurableContext),
            cause: DefectCause::DurableContextCallWhileAnotherRuns,
        }
    }
}

/// The latch of the one context call in flight of a body.
#[derive(Debug, Default)]
pub struct CallLatch {
    held: AtomicBool,
}

impl CallLatch {
    /// A latch that no call holds.
    pub fn new() -> Arc<CallLatch> {
        Arc::new(CallLatch::default())
    }

    /// Takes the latch of a context call. Dropping the guard releases it.
    ///
    /// Errors: [`CallWhileAnotherRuns`] when a call holds it.
    pub fn begin_call(self: &Arc<Self>) -> Result<CallInFlight, CallWhileAnotherRuns> {
        match self
            .held
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Ok(CallInFlight {
                latch: Arc::clone(self),
            }),
            Err(_) => Err(CallWhileAnotherRuns),
        }
    }

    /// Whether a call holds the latch.
    pub fn is_held(&self) -> bool {
        self.held.load(Ordering::Acquire)
    }
}

/// The one context call in flight of a body. Dropping it releases the latch.
#[must_use = "dropping the guard releases the latch of the context"]
#[derive(Debug)]
pub struct CallInFlight {
    latch: Arc<CallLatch>,
}

impl Drop for CallInFlight {
    fn drop(&mut self) {
        self.latch.held.store(false, Ordering::Release);
    }
}

/// Whether the body is armed to suspend. The engine reads it after a pending
/// poll of the body, with no call in flight.
#[derive(Debug, Default)]
pub struct SuspendFlag {
    armed: AtomicBool,
}

impl SuspendFlag {
    /// A flag that is not armed.
    pub fn new() -> Self {
        Self::default()
    }

    /// Arms the suspend.
    pub fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    /// Whether the suspend is armed.
    pub fn is_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }
}

/// The shared state of the context of one wake-up.
pub struct ContextCell {
    context: Mutex<DurableContext>,
    latch: Arc<CallLatch>,
    suspend: SuspendFlag,
}

/// The context of one durable wake-up. Cloning shares it.
#[derive(Clone)]
pub struct DurableContextHandle {
    inner: Arc<ContextCell>,
}

impl DurableContextHandle {
    /// The handle of `context`, with no call in flight and no suspend armed.
    pub fn new(context: DurableContext) -> DurableContextHandle {
        DurableContextHandle {
            inner: Arc::new(ContextCell {
                context: Mutex::new(context),
                latch: CallLatch::new(),
                suspend: SuspendFlag::new(),
            }),
        }
    }

    /// Takes the latch of a context call.
    ///
    /// Errors: [`CallWhileAnotherRuns`] when a call holds it.
    pub fn begin_call(&self) -> Result<CallInFlight, CallWhileAnotherRuns> {
        self.inner.latch.begin_call()
    }

    /// Whether a context call is in flight.
    pub fn call_is_in_flight(&self) -> bool {
        self.inner.latch.is_held()
    }

    /// Arms the suspend: the next poll of the body that returns `Pending`
    /// with no call in flight ends the wake-up as a suspend.
    pub fn arm_suspend(&self) {
        self.inner.suspend.arm();
    }

    /// Whether a suspend is armed.
    pub fn suspend_is_armed(&self) -> bool {
        self.inner.suspend.is_armed()
    }

    /// The context, behind its lock. The methods of the context calls use it.
    pub(crate) fn context(&self) -> &Mutex<DurableContext> {
        &self.inner.context
    }
}
