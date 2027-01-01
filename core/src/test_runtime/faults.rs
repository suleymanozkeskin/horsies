//! The state that a test runtime shares with its fault hooks, and the hooks.
//!
//! One [`RuntimeShared`] holds the crash plan, the armed lost replies and the
//! in-process worker. It is the [`TestFaultHooks`] of the runtime's own
//! client (`TestRuntime.app`): every call of the app passes the one seam in
//! `dispatch`, so every call is lossable and crashable. The attempt of a
//! body gets [`AttemptFaults`]: the same lost reply table, and no crash (a
//! crash recovers the worker, which a step holds while the body runs).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::engine::Worker;
use crate::client::{CrashOr, LostReplyArm, RecoveryFailure, RecoveryFuture, TestFaultHooks};
use perennial_core_db::db::ConnectPlan;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::crash_points::{run_with_plan, CrashPlan, CrashPoint};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::QueueDeclaration;
use perennial_core_model::core::faults_not_met::{note_not_met, FaultNotMet, FaultsNotMet};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_operations::operations::{CallName, OperationFuture};

/// The calls whose lost reply `lose_next_reply` refuses: no operation of the
/// client runs under them.
pub(crate) const LOST_REPLY_NOT_ARMABLE: [CallName; 3] =
    [CallName::Parse, CallName::TestRuntime, CallName::Serve];

/// The calls after whose commit the crash point `AfterSendCommit` fires: the
/// six calls that create runs.
pub(crate) const AFTER_SEND_COMMIT_CALLS: [CallName; 6] = [
    CallName::Send,
    CallName::SendBatch,
    CallName::Start,
    CallName::StartBatch,
    CallName::SignalOrStart,
    CallName::Rerun,
];

/// The engine state of a runtime: the in-process worker, replaced after a
/// crash or a lost worker.
pub(crate) struct EngineState {
    pub(crate) worker: Worker,
}

/// What a worker boots from, kept to boot the next one, and the client family
/// that the texts of its refusals follow.
pub(crate) struct BootFacts {
    pub(crate) family: ClientFamily,
    pub(crate) plan: Arc<ConnectPlan>,
    pub(crate) url: String,
    pub(crate) definitions: Arc<AppDefinitions>,
    pub(crate) queues: Vec<QueueDeclaration>,
    pub(crate) wake_up_crash_limit: i16,
    /// The codec that the claim decodes inputs with; none for plain values.
    pub(crate) codec: Option<Arc<dyn perennial_core_model::core::value_codec::ValueCodec>>,
}

/// How long an armed lost reply lasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LostReplyReach {
    /// The next reply of the call is lost, once.
    NextReply,
    /// Every reply of the call is lost until the call gives up.
    UntilGiveUp,
}

/// Whether an armed lost reply happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostSoFar {
    NoReply,
    AtLeastOneReply,
}

/// One lost reply that a test armed. It belongs to one call: the first call of its name that
/// gets an answer while no earlier arm of that name is left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ArmedReply {
    call: CallName,
    reach: LostReplyReach,
    lost: LostSoFar,
}

impl ArmedReply {
    /// Whether a reply can still be lost by this arm. Pure.
    const fn is_armed(self) -> bool {
        match (self.reach, self.lost) {
            (LostReplyReach::NextReply, LostSoFar::AtLeastOneReply) => false,
            (LostReplyReach::NextReply, LostSoFar::NoReply)
            | (LostReplyReach::UntilGiveUp, LostSoFar::NoReply | LostSoFar::AtLeastOneReply) => {
                true
            }
        }
    }
}

/// The armed lost replies, and the calls whose arm ended with no lost reply.
#[derive(Default)]
struct LostReplyArms {
    /// In the order in which the test armed them. Bounded by the arms of the test.
    armed: Vec<ArmedReply>,
    not_met: Vec<CallName>,
}

/// The lost replies that a test armed. Each arm stands for one call: two arms of one name
/// are the lost replies of two calls.
#[derive(Default)]
pub(crate) struct LostReplyTable {
    arms: Mutex<LostReplyArms>,
}

impl LostReplyTable {
    /// Arms the lost reply of one more call named `call` for `reach`. The earlier arms stay.
    pub(crate) fn arm(&self, call: CallName, reach: LostReplyReach) {
        self.lock().armed.push(ArmedReply {
            call,
            reach,
            lost: LostSoFar::NoReply,
        });
    }

    fn lock(&self) -> MutexGuard<'_, LostReplyArms> {
        self.arms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The call of the first arm that can still lose a reply, if any.
    pub(crate) fn armed(&self) -> Option<CallName> {
        self.lock()
            .armed
            .iter()
            .find(|arm| arm.is_armed())
            .map(|arm| arm.call)
    }

    /// The calls whose reply was armed to be lost and was not: the ones whose
    /// arm ended, then the ones that are still armed.
    pub(crate) fn not_met(&self) -> Vec<CallName> {
        let arms = self.lock();
        let mut calls = arms.not_met.clone();
        for arm in &arms.armed {
            match arm.lost {
                LostSoFar::NoReply => note_not_met(&mut calls, arm.call),
                LostSoFar::AtLeastOneReply => {}
            }
        }
        calls
    }

    /// Takes the first arm of `call` for an answer of one of its tries. The arm stays until
    /// the call ends ([`Self::end_of_call`]), so the next try of the same call takes no arm
    /// that stands for a later call.
    pub(crate) fn take(&self, call: CallName) -> LostReplyArm {
        let mut arms = self.lock();
        let Some(arm) = arms.armed.iter_mut().find(|arm| arm.call == call) else {
            return LostReplyArm::NotArmed;
        };
        if !arm.is_armed() {
            return LostReplyArm::NotArmed;
        }
        arm.lost = LostSoFar::AtLeastOneReply;
        match arm.reach {
            LostReplyReach::NextReply => LostReplyArm::ArmedForNextTry,
            LostReplyReach::UntilGiveUp => LostReplyArm::ArmedUntilGiveUp,
        }
    }

    /// Ends the first arm of `call`, because the call ended. An arm for the next reply that
    /// lost none stays for the next call of the name; an arm until the call gives up ends.
    pub(crate) fn end_of_call(&self, call: CallName) {
        let mut arms = self.lock();
        let Some(first) = arms.armed.iter().position(|arm| arm.call == call) else {
            return;
        };
        match (arms.armed[first].reach, arms.armed[first].lost) {
            (LostReplyReach::NextReply, LostSoFar::NoReply) => {}
            (
                LostReplyReach::NextReply | LostReplyReach::UntilGiveUp,
                LostSoFar::AtLeastOneReply,
            ) => {
                let _met = arms.armed.remove(first);
            }
            (LostReplyReach::UntilGiveUp, LostSoFar::NoReply) => {
                let _not_met = arms.armed.remove(first);
                note_not_met(&mut arms.not_met, call);
            }
        }
    }
}

/// What the runtime, its client and its attempts share.
pub(crate) struct RuntimeShared {
    pub(crate) crash: CrashPlan,
    pub(crate) lost_replies: LostReplyTable,
    pub(crate) engine: tokio::sync::Mutex<EngineState>,
    pub(crate) boot: BootFacts,
}

impl RuntimeShared {
    /// The faults that the test armed and that did not happen so far.
    pub(crate) fn faults_not_met(&self) -> Option<FaultsNotMet> {
        let crashes = self.crash.not_met().into_iter().map(FaultNotMet::Crash);
        let replies = self.lost_replies.not_met().into_iter();
        FaultsNotMet::of(crashes.chain(replies.map(FaultNotMet::LostReply)).collect())
    }

    /// Ends the old worker without a stop, boots a new one and runs the
    /// recovery of the dead one.
    ///
    /// Errors: the text of the failed step; the old worker is gone then.
    pub(crate) async fn replace_worker(&self, state: &mut EngineState) -> Result<(), String> {
        let fresh = super::boot_worker(
            &self.boot.plan,
            &self.boot.url,
            &self.boot.definitions,
            &self.boot.queues,
            self.boot.wake_up_crash_limit,
            self.boot.codec.clone(),
        )
        .await
        .map_err(|error| error.to_string())?;
        let old = std::mem::replace(&mut state.worker, fresh);
        old.abandon().await;
        Box::pin(super::recovery::recover_dead_peers(&state.worker))
            .await
            .map_err(|error| error.to_string())
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RuntimeShared {}

impl TestFaultHooks for RuntimeShared {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            match run_with_plan(self.crash.clone(), apply).await {
                Ok(Ok(())) => Ok(CrashOr::Completed(())),
                Ok(Err(failure)) => Err(failure),
                Err(crash) => Ok(CrashOr::Crashed(crash.point)),
            }
        })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        self.lost_replies.take(call)
    }

    fn end_of_call(&self, call: CallName) {
        self.lost_replies.end_of_call(call);
    }

    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_> {
        Box::pin(async move {
            let mut state = self.engine.lock().await;
            Box::pin(self.replace_worker(&mut state))
                .await
                .map_err(|cause| RecoveryFailure { point, cause })
        })
    }

    fn crash_after_commit(&self, call: CallName) -> Option<CrashPoint> {
        match AFTER_SEND_COMMIT_CALLS.contains(&call)
            && self.crash.take_if(CrashPoint::AfterSendCommit)
        {
            true => Some(CrashPoint::AfterSendCommit),
            false => None,
        }
    }
}

/// The fault hooks of an attempt: the lost reply of the runtime, no crash.
pub(crate) struct AttemptFaults {
    pub(crate) shared: Arc<RuntimeShared>,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for AttemptFaults {}

impl TestFaultHooks for AttemptFaults {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move { apply.await.map(CrashOr::Completed) })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        self.shared.lost_replies.take(call)
    }

    fn end_of_call(&self, call: CallName) {
        self.shared.lost_replies.end_of_call(call);
    }

    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_> {
        Box::pin(async move {
            Err(RecoveryFailure {
                point,
                cause: "a call of an attempt does not crash the runtime".to_owned(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_reply_is_met_when_a_call_lost_one() {
        let table = LostReplyTable::default();
        table.arm(CallName::Send, LostReplyReach::NextReply);
        assert_eq!(table.not_met(), [CallName::Send]);
        assert_eq!(table.take(CallName::Start), LostReplyArm::NotArmed);
        assert_eq!(table.take(CallName::Send), LostReplyArm::ArmedForNextTry);
        assert!(table.not_met().is_empty());
        table.arm(CallName::Start, LostReplyReach::UntilGiveUp);
        assert_eq!(table.take(CallName::Start), LostReplyArm::ArmedUntilGiveUp);
        assert!(table.not_met().is_empty());
        table.end_of_call(CallName::Start);
        assert_eq!(table.armed(), None);
        assert!(table.not_met().is_empty());
    }

    /// The next try of a call runs before the call ends: it gets its reply.
    #[test]
    fn two_arms_of_one_name_are_the_lost_replies_of_two_calls() {
        let table = LostReplyTable::default();
        table.arm(CallName::Signal, LostReplyReach::NextReply);
        table.arm(CallName::Signal, LostReplyReach::NextReply);
        for _call in 0..2 {
            assert_eq!(table.armed(), Some(CallName::Signal));
            assert_eq!(table.not_met(), [CallName::Signal]);
            assert_eq!(table.take(CallName::Signal), LostReplyArm::ArmedForNextTry);
            assert_eq!(table.take(CallName::Signal), LostReplyArm::NotArmed);
            table.end_of_call(CallName::Signal);
        }
        assert_eq!(table.armed(), None);
        assert!(table.not_met().is_empty());
    }

    #[test]
    fn an_arm_that_no_call_used_is_not_met_beside_a_later_arm_of_its_name() {
        let table = LostReplyTable::default();
        table.arm(CallName::Send, LostReplyReach::NextReply);
        table.end_of_call(CallName::Send);
        table.arm(CallName::Send, LostReplyReach::NextReply);
        assert_eq!(table.take(CallName::Send), LostReplyArm::ArmedForNextTry);
        table.end_of_call(CallName::Send);
        assert_eq!(table.not_met(), [CallName::Send]);
    }

    #[test]
    fn an_arm_stays_beside_an_arm_of_another_name() {
        let table = LostReplyTable::default();
        table.arm(CallName::Send, LostReplyReach::NextReply);
        table.arm(CallName::Start, LostReplyReach::UntilGiveUp);
        table.end_of_call(CallName::Start);
        assert_eq!(table.not_met(), [CallName::Start, CallName::Send]);
        assert_eq!(table.take(CallName::Send), LostReplyArm::ArmedForNextTry);
        table.end_of_call(CallName::Send);
        assert_eq!(table.not_met(), [CallName::Start]);
    }

    #[test]
    fn the_text_names_each_fault_once() {
        assert_eq!(FaultsNotMet::of(Vec::new()), None);
        let faults = FaultsNotMet::of(vec![
            FaultNotMet::Crash(CrashPoint::AfterClaimCommit),
            FaultNotMet::LostReply(CallName::Send),
        ])
        .expect("two faults");
        let text = faults.to_string();
        assert!(
            text.starts_with(
                "the test armed a fault that never happened: no pass of the engine reached the \
                 crash point AFTER_CLAIM_COMMIT; no SEND call lost its reply. "
            ),
            "{text}"
        );
    }
}
