//! The state that a test runtime shares with its fault hooks, and the hooks.
//!
//! One [`RuntimeShared`] holds the crash plan, the armed lost reply and the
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

use std::sync::{Arc, Mutex, PoisonError};

use super::crash::{run_with_plan, CrashPlan, CrashPoint};
use super::engine::Worker;
use crate::broker::client_family::ClientFamily;
use crate::broker::registries::QueueDeclaration;
use crate::client::{
    AnyAnswer, CrashOr, LostReplyArm, RecoveryFailure, RecoveryFuture, TestFaultHooks,
};
use crate::db::ConnectPlan;
use crate::operations::{sealed, CallName, OperationFuture};
use crate::worker::from_manifest::AppDefinitions;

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
    pub(crate) codec: Option<Arc<dyn crate::core::value_codec::ValueCodec>>,
}

/// How long an armed lost reply lasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LostReplyReach {
    /// The next reply of the call is lost, once.
    NextReply,
    /// Every reply of the call is lost until the call gives up.
    UntilGiveUp,
}

/// The lost reply that a test armed: at most one call.
#[derive(Default)]
pub(crate) struct LostReplyTable {
    armed: Mutex<Option<(CallName, LostReplyReach)>>,
}

impl LostReplyTable {
    /// Arms the lost reply of `call` for `reach`; an earlier armed call is
    /// replaced.
    pub(crate) fn arm(&self, call: CallName, reach: LostReplyReach) {
        *self.armed.lock().unwrap_or_else(PoisonError::into_inner) = Some((call, reach));
    }

    /// The armed call, if any.
    pub(crate) fn armed(&self) -> Option<CallName> {
        self.armed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|(call, _reach)| call)
    }

    /// Takes the arm of `call`: an arm for the next reply is disarmed, an arm
    /// until the call gives up stays.
    pub(crate) fn take(&self, call: CallName) -> LostReplyArm {
        let mut armed = self.armed.lock().unwrap_or_else(PoisonError::into_inner);
        match *armed {
            Some((armed_call, LostReplyReach::NextReply)) if armed_call == call => {
                *armed = None;
                LostReplyArm::ArmedForNextTry
            }
            Some((armed_call, LostReplyReach::UntilGiveUp)) if armed_call == call => {
                LostReplyArm::ArmedUntilGiveUp
            }
            Some(_) | None => LostReplyArm::NotArmed,
        }
    }

    /// Disarms an arm of `call` that lasts until the call gives up.
    pub(crate) fn end_of_call(&self, call: CallName) {
        let mut armed = self.armed.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*armed, Some((armed_call, LostReplyReach::UntilGiveUp)) if armed_call == call) {
            *armed = None;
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

impl sealed::Sealed for RuntimeShared {}

impl TestFaultHooks for RuntimeShared {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, AnyAnswer>,
    ) -> OperationFuture<'a, CrashOr<AnyAnswer>> {
        Box::pin(async move {
            match run_with_plan(self.crash.clone(), apply).await {
                Ok(Ok(answer)) => Ok(CrashOr::Completed(answer)),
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

impl sealed::Sealed for AttemptFaults {}

impl TestFaultHooks for AttemptFaults {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, AnyAnswer>,
    ) -> OperationFuture<'a, CrashOr<AnyAnswer>> {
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
