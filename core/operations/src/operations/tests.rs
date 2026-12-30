//! Tests of the shared steps of every call: the subject, the allowed
//! refusals, the lost reply of each repair, the crash with its recovery, the
//! caller transaction form and the attempt handle.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt;
use uuid::Uuid;

use super::dispatch::{settle, AllowedRefusals, Applied, ReadySettleMeta, SettleMeta};
use super::operation::EarlierCall;
use super::*;
use crate::client_calls::attempt::{AttemptHandle, HeldFence};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::crash_points::CrashPoint;
use perennial_core_model::core::fault_seam::{
    CrashOr, FaultSeam, LostReplyArm, RecoveryFailure, RecoveryFuture, TestFaultHooks,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    BoundedRunIds, CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject,
    Failure, PerennialDefect, RefusalCode, RefusalDetail, RefusalKind, RefusalSubject, RunId,
    SubjectTarget, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::open_pools_for_test_url;
use perennial_core_store::history::rerun::caller::OwedAtCommit;
use perennial_core_store::history::rerun::{
    CallerCommit, CallerResult, CallerStatement, CallerTransaction,
};

/// A URL that no server answers: the pools connect on the first checkout,
/// and these tests never check one out.
const UNUSED_URL: &str = "postgresql://postgres@127.0.0.1:1/perennial_p4_c0_unused";

fn connected() -> Connected {
    Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(UNUSED_URL),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    )
}

fn run_id() -> RunId {
    RunId::Task(TaskRunId::new(Uuid::nil()))
}

fn record() -> LostCallRecord {
    LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(vec![run_id()]).expect("one id"),
        LostCallText::new("text".to_owned()).expect("a short text"),
        crate::operations::LostCallKeying::Unkeyed,
    )
}

/// What a scripted operation does when it applies.
#[derive(Clone)]
enum Script {
    Answers(u32),
    Refuses(RefusalKind),
    MeetsDefect(DefectCause),
}

/// An operation of the call `SEND` that does what its script says.
#[derive(Clone)]
struct ScriptedOp {
    script: Script,
    repair: LostReplyRepair,
    earlier: EarlierCall,
    modes: Arc<Mutex<Vec<CallMode>>>,
}

impl ScriptedOp {
    fn new(script: Script) -> Self {
        Self {
            script,
            repair: LostReplyRepair::ReadOnly,
            earlier: EarlierCall::NoneNamed,
            modes: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// A call that repeats the lost call of [`record`].
    fn repeating(script: Script) -> Self {
        Self {
            repair: LostReplyRepair::Repeat(record()),
            earlier: EarlierCall::LostItsReply(record()),
            ..Self::new(script)
        }
    }

    fn repaired_by(mut self, repair: LostReplyRepair) -> Self {
        self.repair = repair;
        self
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ScriptedOp {}

impl CoreOperation for ScriptedOp {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = &[
        RefusalCode::KeyConflict,
        RefusalCode::DatabaseConnectionLost,
    ];
    type Answer = u32;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(run_id())
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.repair.clone()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.earlier.clone()
    }

    fn apply<'a>(self, _on: &'a Connected, mode: CallMode) -> OperationFuture<'a, u32> {
        Box::pin(async move {
            self.modes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(mode);
            match self.script {
                Script::Answers(answer) => Ok(answer),
                Script::Refuses(kind) => Err(Failure::Refused {
                    kind,
                    detail: RefusalDetail::new("scripted"),
                    target: None,
                }),
                Script::MeetsDefect(cause) => Err(Failure::Defect(PerennialDefect {
                    subject: DefectSubject::Component(CoreComponent::Dispatch),
                    cause,
                })),
            }
        })
    }
}

impl NoWaitOperation for ScriptedOp {}

/// The hooks of a scripted test runtime.
#[derive(Default)]
struct Hooks {
    crash_next: Mutex<Option<CrashPoint>>,
    armed: Mutex<Vec<CallName>>,
    recovered: Mutex<Vec<CrashPoint>>,
    recovery_fails: bool,
    applies: AtomicUsize,
}

impl Hooks {
    fn arm(&self, call: CallName) {
        self.armed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }

    fn crash_at(&self, point: CrashPoint) {
        *self
            .crash_next
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(point);
    }

    fn recoveries(&self) -> Vec<CrashPoint> {
        self.recovered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for Hooks {}

impl TestFaultHooks for Hooks {
    fn guard_crash<'a>(
        &'a self,
        apply: OperationFuture<'a, ()>,
    ) -> OperationFuture<'a, CrashOr<()>> {
        Box::pin(async move {
            apply.await?;
            let _count = self.applies.fetch_add(1, Ordering::SeqCst);
            match self
                .crash_next
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                Some(point) => Ok(CrashOr::Crashed(point)),
                None => Ok(CrashOr::Completed(())),
            }
        })
    }

    fn take_lost_reply(&self, call: CallName) -> LostReplyArm {
        let mut armed = self.armed.lock().unwrap_or_else(PoisonError::into_inner);
        match armed.iter().position(|candidate| *candidate == call) {
            Some(index) => {
                armed.remove(index);
                LostReplyArm::ArmedForNextTry
            }
            None => LostReplyArm::NotArmed,
        }
    }

    fn recover_after_crash(&self, point: CrashPoint) -> RecoveryFuture<'_> {
        Box::pin(async move {
            self.recovered
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(point);
            match self.recovery_fails {
                true => Err(RecoveryFailure {
                    point,
                    cause: "scripted".to_owned(),
                }),
                false => Ok(()),
            }
        })
    }
}

fn seam(hooks: &Arc<Hooks>) -> FaultSeam {
    FaultSeam::TestRuntime(Arc::clone(hooks) as Arc<dyn TestFaultHooks>)
}

async fn dispatch_once(
    op: ScriptedOp,
    faults: &FaultSeam,
) -> Result<u32, perennial_core_model::refusal::Refusal> {
    dispatch(&connected(), op, CallMode::FIRST_FROM_APP, faults).await
}

fn raised_defect<T>(outcome: Result<T, Box<dyn std::any::Any + Send>>) -> PerennialDefect {
    let Err(payload) = outcome else {
        panic!("the call should have raised a defect");
    };
    perennial_core_model::refusal::defect_of_panic(
        payload,
        DefectSubject::Component(CoreComponent::Dispatch),
    )
}

#[tokio::test]
async fn a_call_answers_its_success() {
    let answer = dispatch_once(ScriptedOp::new(Script::Answers(7)), &FaultSeam::Production).await;
    assert_eq!(answer, Ok(7));
}

#[tokio::test]
async fn a_refusal_of_the_call_gets_the_call_and_its_target_as_its_subject() {
    let kind = RefusalKind::KeyConflict { existing: run_id() };
    let refusal = dispatch_once(
        ScriptedOp::new(Script::Refuses(kind.clone())),
        &FaultSeam::Production,
    )
    .await
    .expect_err("the call is refused");
    assert_eq!(refusal.kind, kind);
    assert_eq!(refusal.subject.call, CallName::Send);
    assert_eq!(refusal.subject.target, SubjectTarget::Run(run_id()));
    assert_eq!(refusal.detail.as_str(), "scripted");
}

#[tokio::test]
async fn a_refusal_outside_the_allowed_list_is_raised_as_a_defect() {
    let outside = RefusalKind::Deploy(DeployCode::TaskNotRegistered);
    let outcome = AssertUnwindSafe(dispatch_once(
        ScriptedOp::new(Script::Refuses(outside)),
        &FaultSeam::Production,
    ))
    .catch_unwind()
    .await;
    let defect = raised_defect(outcome);
    assert_eq!(
        defect.cause,
        DefectCause::RefusalOutsideCallContract {
            code: RefusalCode::TaskNotRegistered
        }
    );
}

#[tokio::test]
async fn a_defect_of_the_operation_is_raised_with_its_own_cause() {
    let outcome = AssertUnwindSafe(dispatch_once(
        ScriptedOp::new(Script::MeetsDefect(DefectCause::ClientUsedAfterClose)),
        &FaultSeam::Production,
    ))
    .catch_unwind()
    .await;
    assert_eq!(
        raised_defect(outcome).cause,
        DefectCause::ClientUsedAfterClose
    );
}

#[tokio::test]
async fn an_armed_lost_reply_of_a_read_answers_a_lost_connection() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Send);
    let refusal = dispatch_once(ScriptedOp::new(Script::Answers(1)), &seam(&hooks))
        .await
        .expect_err("the reply is lost");
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
}

#[tokio::test]
async fn an_armed_lost_reply_of_a_value_setting_call_answers_call_again() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Send);
    let op = ScriptedOp::new(Script::Answers(1)).repaired_by(LostReplyRepair::CallAgain);
    let refusal = dispatch_once(op, &seam(&hooks))
        .await
        .expect_err("the reply is lost");
    assert_eq!(refusal.kind, RefusalKind::OutcomeUnknownCallAgain);
}

#[tokio::test]
async fn an_armed_lost_reply_of_a_creating_call_answers_its_record_for_a_repeat() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Send);
    let op = ScriptedOp::new(Script::Answers(1)).repaired_by(LostReplyRepair::Repeat(record()));
    let refusal = dispatch_once(op, &seam(&hooks))
        .await
        .expect_err("the reply is lost");
    assert_eq!(
        refusal.kind,
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record()
        }
    );
}

#[tokio::test]
async fn a_lost_reply_fires_once_and_only_for_its_call() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Wait);
    assert_eq!(
        dispatch_once(ScriptedOp::new(Script::Answers(3)), &seam(&hooks)).await,
        Ok(3)
    );
    hooks.arm(CallName::Send);
    assert!(
        dispatch_once(ScriptedOp::new(Script::Answers(3)), &seam(&hooks))
            .await
            .is_err()
    );
    assert_eq!(
        dispatch_once(ScriptedOp::new(Script::Answers(3)), &seam(&hooks)).await,
        Ok(3)
    );
}

#[tokio::test]
async fn a_crash_recovers_the_runtime_and_answers_the_lost_reply_form() {
    let hooks = Arc::new(Hooks::default());
    hooks.crash_at(CrashPoint::AfterSendCommit);
    let op = ScriptedOp::new(Script::Answers(1)).repaired_by(LostReplyRepair::CallAgain);
    let refusal = dispatch_once(op, &seam(&hooks))
        .await
        .expect_err("the process crashed");
    assert_eq!(refusal.kind, RefusalKind::OutcomeUnknownCallAgain);
    assert_eq!(hooks.recoveries(), vec![CrashPoint::AfterSendCommit]);
    assert_eq!(hooks.applies.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_recovery_after_a_crash_is_raised_as_a_defect() {
    let hooks = Arc::new(Hooks {
        recovery_fails: true,
        ..Hooks::default()
    });
    hooks.crash_at(CrashPoint::AfterSendCommit);
    let outcome = AssertUnwindSafe(dispatch_once(
        ScriptedOp::new(Script::Answers(1)),
        &seam(&hooks),
    ))
    .catch_unwind()
    .await;
    assert_eq!(
        raised_defect(outcome).cause,
        DefectCause::TestRuntimeRecoveryFailed
    );
}

#[tokio::test]
async fn a_production_client_never_loses_a_reply() {
    assert_eq!(
        FaultSeam::Production.take_lost_reply(CallName::Send),
        LostReplyArm::NotArmed
    );
}

/// A caller operation of the call `SEND` that answers a number.
struct ScriptedCallerOp {
    script: Script,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ScriptedCallerOp {}

impl CallerOperation for ScriptedCallerOp {
    const CALL: CallName = CallName::Send;
    const REFUSALS: &'static [RefusalCode] = &[
        RefusalCode::KeyConflict,
        RefusalCode::CallerTransactionFailed,
    ];
    type Answer = u32;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn is_outbox_call(&self) -> bool {
        false
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        _on: &'a Connected,
        _caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<u32>> {
        Box::pin(async move {
            match self.script {
                Script::Answers(answer) => Ok(CallerCommit::new(answer, OwedAtCommit::Nothing)),
                Script::Refuses(kind) => Err(Failure::Refused {
                    kind,
                    detail: RefusalDetail::new("scripted"),
                    target: None,
                }),
                Script::MeetsDefect(cause) => Err(Failure::Defect(PerennialDefect {
                    subject: DefectSubject::Component(CoreComponent::Dispatch),
                    cause,
                })),
            }
        })
    }
}

/// A caller transaction that runs nothing.
struct IdleCaller;

impl CallerTransaction for IdleCaller {
    type Error = std::io::Error;

    async fn run(&mut self, _statement: &CallerStatement) -> Result<CallerResult, std::io::Error> {
        Ok(CallerResult::Affected(0))
    }

    fn sql_state(_error: &std::io::Error) -> SqlStateOf {
        SqlStateOf::NotADatabaseError
    }
}

async fn dispatch_in_caller(
    script: Script,
    faults: &FaultSeam,
) -> Result<u32, perennial_core_model::refusal::Refusal> {
    let on = connected();
    let mut caller = IdleCaller;
    dispatch_caller(&on, ScriptedCallerOp { script }, &mut caller, faults).await
}

#[tokio::test]
async fn a_call_in_the_callers_transaction_answers_its_success_and_its_refusals() {
    assert_eq!(
        dispatch_in_caller(Script::Answers(5), &FaultSeam::Production).await,
        Ok(5)
    );
    let refused = dispatch_in_caller(
        Script::Refuses(RefusalKind::KeyConflict { existing: run_id() }),
        &FaultSeam::Production,
    )
    .await
    .expect_err("the call is refused");
    assert_eq!(refused.subject.target, SubjectTarget::NoTarget);
    assert_eq!(refused.code(), RefusalCode::KeyConflict);
}

#[tokio::test]
async fn a_lost_reply_in_the_callers_transaction_is_a_failed_caller_transaction() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Send);
    let refusal = dispatch_in_caller(Script::Answers(1), &seam(&hooks))
        .await
        .expect_err("the reply is lost");
    assert_eq!(
        refusal.kind,
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseConnectionLost)
        }
    );
}

#[tokio::test]
async fn a_crash_in_the_callers_transaction_recovers_and_fails_the_caller_transaction() {
    let hooks = Arc::new(Hooks::default());
    hooks.crash_at(CrashPoint::AfterSendCommit);
    let refusal = dispatch_in_caller(Script::Answers(1), &seam(&hooks))
        .await
        .expect_err("the process crashed");
    assert_eq!(refusal.code(), RefusalCode::CallerTransactionFailed);
    assert_eq!(hooks.recoveries(), vec![CrashPoint::AfterSendCommit]);
}

#[tokio::test]
async fn an_attempt_runs_a_no_wait_operation_with_its_own_fence_as_the_origin() {
    let fence = AttemptFence::new(Uuid::nil(), 3, 1, 1).expect("a valid fence");
    let attempt = AttemptHandle::direct(
        CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(fence)),
        Arc::new(connected()),
        FaultSeam::Production,
    );
    let op = ScriptedOp::new(Script::Answers(9));
    let modes = Arc::clone(&op.modes);
    assert_eq!(attempt.run_here(op).await, Ok(9));
    assert_eq!(
        *modes.lock().unwrap_or_else(PoisonError::into_inner),
        vec![CallMode {
            origin: CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(fence)),
            copy: CallCopy::First
        }]
    );
    assert_eq!(
        attempt.fence(),
        HeldFence::Here(CallOrigin::Attempt(
            crate::operations::QueuedAttempt::of_own_root(fence)
        ))
    );
}

/// A call of an attempt has one try. A fault stops the repeat before it looks
/// for the lost call; a refusal of the call comes after the look.
#[tokio::test]
async fn a_repeat_of_an_attempt_that_meets_a_fault_answers_that_its_lost_call_is_unknown() {
    let attempt = AttemptHandle::direct(
        CallOrigin::App,
        Arc::new(connected()),
        FaultSeam::Production,
    );
    let fault = RefusalKind::Transient(TransientCode::DatabaseConnectionLost);
    let stopped = attempt
        .run_here(ScriptedOp::repeating(Script::Refuses(fault)))
        .await
        .expect_err("the fault stops the only try");
    assert_eq!(
        stopped.kind,
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record()
        }
    );
    let conflict = RefusalKind::KeyConflict { existing: run_id() };
    let refused = attempt
        .run_here(ScriptedOp::repeating(Script::Refuses(conflict.clone())))
        .await
        .expect_err("the call is refused");
    assert_eq!(refused.kind, conflict);
}

#[tokio::test]
async fn an_attempt_answers_the_refusals_of_a_no_wait_operation_as_values() {
    let attempt = AttemptHandle::direct(
        CallOrigin::App,
        Arc::new(connected()),
        FaultSeam::Production,
    );
    let refusal = attempt
        .run_here(ScriptedOp::new(Script::Refuses(RefusalKind::KeyConflict {
            existing: run_id(),
        })))
        .await
        .expect_err("the call is refused");
    assert_eq!(refusal.code(), RefusalCode::KeyConflict);
}

/// The success of a progress write that was not kept.
const NOT_KEPT: u32 = 0;

/// The judgement of `applied` of a progress write, with a lost reply that answers a lost connection.
async fn settle_progress(
    applied: Applied<u32>,
    faults: &FaultSeam,
) -> Result<u32, perennial_core_model::refusal::Refusal> {
    let meta = ReadySettleMeta {
        subject: RefusalSubject {
            call: CallName::Send,
            target: SubjectTarget::Run(run_id()),
        },
        lost_kind: RefusalKind::Transient(TransientCode::DatabaseConnectionLost),
    };
    let allowed = AllowedRefusals::of_slice(&[RefusalCode::ValueOverRegisteredLimit]);
    settle(
        applied,
        CallName::Send,
        meta,
        allowed,
        faults,
        Some(|| NOT_KEPT),
    )
    .await
}

#[tokio::test]
async fn a_progress_write_with_a_lost_reply_gives_its_own_answer() {
    let hooks = Arc::new(Hooks::default());
    hooks.arm(CallName::Send);
    let answer = settle_progress(Applied::Answered(7), &seam(&hooks)).await;
    assert_eq!(answer, Ok(7));
}

#[tokio::test]
async fn a_progress_write_that_crashes_recovers_the_runtime_and_answers_success() {
    let hooks = Arc::new(Hooks::default());
    let point = CrashPoint::AfterSendCommit;
    let answer = settle_progress(Applied::Crashed(point), &seam(&hooks)).await;
    assert_eq!(answer, Ok(NOT_KEPT));
    assert_eq!(hooks.recoveries(), [point]);
}

#[tokio::test]
async fn a_refused_progress_write_answers_success_unless_its_value_is_over_its_limit() {
    let lost = RefusalKind::Transient(TransientCode::DatabaseConnectionLost);
    let answer = settle_progress(
        Applied::Failed(Failure::refused(lost, "scripted")),
        &FaultSeam::Production,
    )
    .await;
    assert_eq!(answer, Ok(NOT_KEPT));

    let over = RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit);
    let refusal = settle_progress(
        Applied::Failed(Failure::refused(over.clone(), "scripted")),
        &FaultSeam::Production,
    )
    .await
    .expect_err("a value over its limit is refused");
    assert_eq!(refusal.kind, over);
    assert_eq!(refusal.subject.target, SubjectTarget::Run(run_id()));
}

/// The subject and the lost reply of a call that nobody may ask for.
struct Unread;

impl SettleMeta for Unread {
    fn subject(&self) -> RefusalSubject {
        panic!("an answered call builds no subject");
    }

    fn into_lost_kind(self) -> RefusalKind {
        panic!("an answered call builds no lost reply");
    }
}

#[tokio::test]
async fn an_answered_call_builds_neither_its_subject_nor_its_lost_reply() {
    let allowed = AllowedRefusals::of_slice(&[]);
    let answer = settle(
        Applied::Answered(7),
        CallName::Send,
        Unread,
        allowed,
        &FaultSeam::Production,
        None,
    )
    .await;
    assert_eq!(answer, Ok(7));
}
