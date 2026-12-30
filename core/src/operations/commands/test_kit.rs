//! Helpers that the tests of the commands, the feed and the ops calls share:
//! a client scope on a test database, the first copy and the repeat of a
//! call, and a fault seam that loses the reply of a call.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use crate::operations::{
    dispatch, CallCopy, CallMode, CallName, CallOrigin, CoreOperation, OperationFuture,
};
use perennial_core_model::core::crash_points::CrashPoint;
use perennial_core_model::core::fault_seam::{
    CrashOr, FaultSeam, LostReplyArm, RecoveryFuture, TestFaultHooks,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, PerennialDefect, Refusal};
use perennial_core_store::broker::connected::Connected;

/// A client scope on the migrated test database at `url`.
pub(crate) async fn app_on(url: &str) -> Connected {
    Connected::for_test_url(url).await
}

/// The first copy of `op` from the app.
pub(crate) async fn run_first<O: CoreOperation>(
    on: &Connected,
    op: O,
) -> Result<O::Answer, Refusal> {
    dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production).await
}

/// A repeat of `op` from the app, as a repeat of a lost call runs it.
pub(crate) async fn run_repeat<O: CoreOperation>(
    on: &Connected,
    op: O,
) -> Result<O::Answer, Refusal> {
    let mode = CallMode {
        origin: CallOrigin::App,
        copy: CallCopy::Repeat,
    };
    dispatch(on, op, mode, &FaultSeam::Production).await
}

/// Marks the operator commands swept up to one day from now.
pub(crate) async fn sweep_operator_commands(url: &str) {
    let client = perennial_core_store::test_support::connect(url).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_sweep_marks (deleted_below, record_kind) \
             VALUES (perennial.perennial_now() + interval '1 day', 2) \
             ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
            &[],
        )
        .await
        .expect("mark the sweep");
}

/// The failure that `op` gives as a repeat: its apply, with no shared step.
pub(crate) async fn repeat_failure<O: CoreOperation>(on: &Connected, op: O) -> Failure {
    let mode = CallMode {
        origin: CallOrigin::App,
        copy: CallCopy::Repeat,
    };
    match op.apply(on, mode).await {
        Err(failure) => failure,
        Ok(_) => panic!("the repeat should meet the lost record"),
    }
}

/// `op` with `origin` as its caller.
pub(crate) async fn run_from<O: CoreOperation>(
    on: &Connected,
    op: O,
    origin: CallOrigin,
) -> Result<O::Answer, Refusal> {
    let mode = CallMode {
        origin,
        copy: CallCopy::First,
    };
    dispatch(on, op, mode, &FaultSeam::Production).await
}

/// The refusal of a call that must be refused.
pub(crate) fn refusal_of<A: std::fmt::Debug>(outcome: Result<A, Refusal>) -> Refusal {
    match outcome {
        Err(refusal) => refusal,
        Ok(answer) => panic!("the call should be refused, and it answered {answer:?}"),
    }
}

/// The hooks of a test runtime that loses the reply of the calls armed.
#[derive(Default)]
pub(crate) struct LostReplyHooks {
    armed: Mutex<Vec<CallName>>,
    armed_until_give_up: Mutex<Vec<CallName>>,
}

impl LostReplyHooks {
    /// Arms the loss of the next reply of `call`.
    pub(crate) fn arm(&self, call: CallName) {
        self.armed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }

    /// Arms the loss of every reply of `call` until the call ends.
    pub(crate) fn arm_until_give_up(&self, call: CallName) {
        self.armed_until_give_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }

    /// The calls whose next reply is still armed as lost ([`Self::arm`]): no reply of
    /// them was lost yet. A test asserts with it that its loss took place.
    pub(crate) fn still_armed(&self) -> Vec<CallName> {
        self.armed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for LostReplyHooks {}

impl TestFaultHooks for LostReplyHooks {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move { apply.await.map(CrashOr::Completed) })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        let until_give_up = self
            .armed_until_give_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if until_give_up.contains(&call) {
            return LostReplyArm::ArmedUntilGiveUp;
        }
        drop(until_give_up);
        let mut armed = self.armed.lock().unwrap_or_else(PoisonError::into_inner);
        match armed.iter().position(|candidate| *candidate == call) {
            Some(index) => {
                armed.remove(index);
                LostReplyArm::ArmedForNextTry
            }
            None => LostReplyArm::NotArmed,
        }
    }

    fn end_of_call(&self, call: CallName) {
        self.armed_until_give_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|candidate| *candidate != call);
    }

    fn recover_after_crash(&self, _point: CrashPoint) -> RecoveryFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// The fault seam of `hooks`.
pub(crate) fn seam_of(hooks: &Arc<LostReplyHooks>) -> FaultSeam {
    FaultSeam::TestRuntime(Arc::clone(hooks) as Arc<dyn TestFaultHooks>)
}

/// `op` as the first copy from the app, under `faults`.
pub(crate) async fn run_under<O: CoreOperation>(
    on: &Connected,
    op: O,
    faults: &FaultSeam,
) -> Result<O::Answer, Refusal> {
    dispatch(on, op, CallMode::FIRST_FROM_APP, faults).await
}

/// The defect that a panic payload holds.
pub(crate) fn defect_of(payload: Box<dyn std::any::Any + Send>) -> PerennialDefect {
    perennial_core_model::refusal::defect_of_panic(
        payload,
        perennial_core_model::refusal::DefectSubject::Component(
            perennial_core_model::refusal::CoreComponent::Dispatch,
        ),
    )
}
