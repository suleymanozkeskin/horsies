//! The seams of a test runtime on a client: the crash plan, the lost reply
//! and the recovery, and the clock of the run ids.
//!
//! A production client runs [`FaultSeam::Production`]. A test runtime builds the
//! same client with [`FaultSeam::TestRuntime`]. Every call passes the one
//! seam in [`dispatch`](perennial_core_operations::operations::dispatch), so every call is lossable
//! and crashable by construction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::core::call_name::CallName;
use crate::core::crash_points::CrashPoint;
use crate::core::operation_form::{sealed, OperationFuture};

/// An answer with its type erased. No hook of [`TestFaultHooks`] takes one any more.
pub struct AnyAnswer(Box<dyn Any + Send>);

impl AnyAnswer {
    /// The erased form of `answer`.
    pub fn new<A: Send + 'static>(answer: A) -> Self {
        Self(Box::new(answer))
    }

    /// The answer as an `A`, or the erased answer back when it is not an `A`.
    pub fn downcast<A: 'static>(self) -> Result<A, AnyAnswer> {
        match self.0.downcast::<A>() {
            Ok(answer) => Ok(*answer),
            Err(other) => Err(AnyAnswer(other)),
        }
    }
}

impl fmt::Debug for AnyAnswer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AnyAnswer")
    }
}

/// How a call ran under the crash plan of a test runtime.
#[derive(Debug)]
pub enum CrashOr<A> {
    /// The call ran to its end.
    Completed(A),
    /// The process crashed at the point; the call may have committed.
    Crashed(CrashPoint),
}

/// Whether a lost reply is armed for a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostReplyArm {
    /// No lost reply is armed for the call.
    NotArmed,
    /// A lost reply for the next reply of the call was armed and is taken:
    /// it fires now, once.
    ArmedForNextTry,
    /// A lost reply for every reply of the call until it gives up is armed:
    /// it fires now and stays armed until the call ends.
    ArmedUntilGiveUp,
}

/// Why a test runtime could not recover after a crash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryFailure {
    pub point: CrashPoint,
    pub cause: String,
}

/// The future of a recovery.
pub type RecoveryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), RecoveryFailure>> + Send + 'a>>;

/// What a test runtime does around every call. Sealed: only the test runtime
/// implements it.
pub trait TestFaultHooks: sealed::Sealed + Send + Sync {
    /// Runs `apply` under the armed crash plan; a crash unwinds to here. `apply` keeps its
    /// answer with its caller, so one hook serves every operation.
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>>;

    /// Takes the lost reply armed for `call`, if one is armed.
    fn take_lost_reply(&self, call: CallName) -> LostReplyArm;

    /// Ends the lost reply of every try that was armed for `call`: the call
    /// ended. An arm for the next reply only is gone by then. The default
    /// holds none.
    fn end_of_call(&self, call: CallName) {
        let _ = call;
    }

    /// Recovers the runtime as a new worker would, after a crash at `point`.
    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_>;

    /// The crash point that follows the commit of `call`, when the crash plan
    /// arms it. Takes the point: it fires once. A call that no point follows
    /// answers [`None`], which is the default.
    fn crash_after_commit(&self, call: CallName) -> Option<CrashPoint> {
        let _ = call;
        None
    }
}

/// The seam of a client.
#[derive(Clone)]
pub enum FaultSeam {
    /// A production client: no fault.
    Production,
    /// The crash plan, the lost reply and the recovery of a test runtime.
    TestRuntime(Arc<dyn TestFaultHooks>),
}

impl fmt::Debug for FaultSeam {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Production => formatter.write_str("FaultSeam::Production"),
            Self::TestRuntime(_) => formatter.write_str("FaultSeam::TestRuntime"),
        }
    }
}

impl FaultSeam {
    /// Ends the lost reply of every try that was armed for `call`; nothing on
    /// a production client.
    pub fn end_of_call(&self, call: CallName) {
        match self {
            Self::Production => {}
            Self::TestRuntime(hooks) => hooks.end_of_call(call),
        }
    }

    /// Takes the lost reply armed for `call`: never armed on a production
    /// client.
    pub fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        match self {
            Self::Production => LostReplyArm::NotArmed,
            Self::TestRuntime(hooks) => hooks.take_lost_reply(call),
        }
    }
}

/// Where the run ids of a client come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdClock {
    /// Run ids are minted from the wall clock (production).
    Wall,
    /// Run ids are minted from `perennial_now()` (a test clock may run ahead).
    DatabaseClock,
}
