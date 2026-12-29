//! The handle of the context of one durable wake-up.
//!
//! [`DurableContextHandle`] is the type that a durable body holds. Cloning it
//! shares the context. Its invariants live here: one context call at a time
//! ([`CallLatch`], [`CallInFlight`]), no call after the end of the body
//! ([`DurableContextHandle::close`]), and the suspend flag that the engine
//! reads after a pending poll ([`SuspendFlag`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, PoisonError};

use tokio::sync::{Mutex, Notify};

use uuid::Uuid;

use crate::host::body_end::{
    settle_by_seal, unreadable_record_detail, BodySeal, EndingFailure, HostBodyEnd, Keeping,
    RecordUnreadablePlace,
};
use crate::host::call_name::ContextCallName;
use crate::host::hosted_steps::{CodeAccess, HostServices, HostedCode};
use crate::host::running_body::wake_up_body_scope::WakeUpBodyScope;
use crate::refusal::{BoundedText, CoreComponent, DefectCause, DefectSubject, PerennialDefect};
use crate::workflow_engine::durable::{
    CallInput, DurableBodyError, DurableBodyResult, DurableContext, DurableSuspendReason,
    DurableSuspendSignal, InvalidDurableCall, RecordSlot, WorkflowRunOrigin,
};
use crate::workflow_engine::quarantine::detail::DetailText;
use crate::workflow_engine::quarantine::live_call::CodeAtStep;
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail, UnreadableRecord};

/// A context call began while another call of the same body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a durable context call began while another call of the body runs")]
pub struct CallWhileAnotherRuns;

impl CallWhileAnotherRuns {
    /// The defect that the body meets: the run quarantines with
    /// `WORKFLOW_CODE_RAISED` and this text.
    pub fn defect(self) -> PerennialDefect {
        PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::DurableContext),
            cause: DefectCause::DurableContextCallWhileAnotherRuns,
        }
    }

    /// The quarantine of the run: `WORKFLOW_CODE_RAISED` with the text of the
    /// defect. Pure.
    fn detail(self) -> QuarantineDetail {
        QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, &self.defect().cause.text())
    }

    /// The error that a typed context method answers: the quarantine of the
    /// run. Pure.
    pub fn body_error(self) -> DurableBodyError {
        DurableBodyError::Quarantine(self.detail())
    }
}

/// The latch of the one context call in flight of a body.
#[derive(Debug, Default)]
pub struct CallLatch {
    held: AtomicBool,
    /// Tells the end of each call to the tasks that wait for one.
    released: Notify,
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

    /// Waits for the next release of the latch. A release after this function
    /// was called ends the wait, also when it comes before the first poll.
    pub fn released(&self) -> impl Future<Output = ()> + Send + '_ {
        self.released.notified()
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
        self.latch.released.notify_waiters();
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

/// Whether the body of a context gave its end.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum BodyState {
    #[default]
    Runs,
    /// The body gave its end: the context takes no call any more.
    Ended,
}

/// What the calls of a body made of the seal of its context.
#[derive(Debug, Default)]
struct SealRecord {
    body: BodyState,
    /// The step at which a stop (the time limit or a cancel) ended a call.
    stopped_at: Option<i32>,
    /// The detail of the first call after the suspend, when the body made one.
    swallowed: Option<QuarantineDetail>,
    /// The first failure of a call that ends the wake-up.
    failed: FailureSlot,
    /// The suspend that the body of a replay test sees in place of that failure.
    /// A wake-up has none: its body sees the failure.
    shown_to_a_replay_test: Option<DurableSuspendSignal>,
}

impl SealRecord {
    /// What ended the wake-up already, as the reply of a later call of the
    /// body; `None` while the wake-up goes on.
    ///
    /// The step of a call that failed has its number and no record. A later
    /// call that reached the journal would record the next number, and no
    /// replay could match the hole before it. So such a call reaches neither
    /// the journal nor the database. After the body end took the failure, the
    /// claim of the wake-up is over. Pure.
    fn reply_of_a_later_call(&self) -> Option<DurableBodyError> {
        match (self.stopped_at, &self.failed) {
            (Some(step_seq), _) => Some(DurableBodyError::WakeUpTimeLimit { step_seq }),
            (None, FailureSlot::Kept(failure)) => Some(self.shown(failure)),
            (None, FailureSlot::Settled) => Some(DurableBodyError::LostClaim),
            (None, FailureSlot::Clear) => None,
        }
    }

    /// What the body sees of `failure`: the failure itself, or a suspend in a
    /// replay test. Pure.
    fn shown(&self, failure: &EndingFailure) -> DurableBodyError {
        match &self.shown_to_a_replay_test {
            Some(suspend) => DurableBodyError::Suspend(suspend.clone()),
            None => failure.reply_for_body(),
        }
    }

    /// Keeps `failure` as what ends the wake-up, when it is the first one.
    fn keep_first(&mut self, failure: EndingFailure) {
        match self.failed {
            FailureSlot::Clear => self.failed = FailureSlot::Kept(failure),
            FailureSlot::Kept(_) | FailureSlot::Settled => {}
        }
    }

    /// The reply of a call that comes after the body gave its end: code that
    /// the body left behind made it. It gets what ended the wake-up. When the
    /// body ended well, that is the lost claim: the wake-up writes its end, and
    /// its claim is over. Pure.
    fn reply_after_the_body(&self) -> DurableBodyError {
        self.reply_of_a_later_call()
            .unwrap_or(DurableBodyError::LostClaim)
    }
}

/// The place of the first failure that ends the wake-up.
#[derive(Debug, Default)]
enum FailureSlot {
    /// No call failed in a way that ends the wake-up.
    #[default]
    Clear,
    /// The first failure, owned: the body end takes it once.
    Kept(EndingFailure),
    /// The body end took the failure.
    Settled,
}

/// The record slot that a host holds by number between `record_begin` and its
/// `record_finish`: a host outside Rust cannot hold the slot itself.
#[derive(Debug, Default)]
struct HeldRecordSlot {
    /// The number of the last slot that the handle held.
    last_number: u64,
    /// The slot that awaits its finish, with its number.
    held: Option<(u64, RecordSlot)>,
}

/// The facts of the wake-up that the body gets at its start. Frozen: no call
/// reaches the core to read them.
#[derive(Debug, Clone)]
pub struct BodyFacts {
    /// The plain input of the active segment.
    pub input: Vec<u8>,
    /// Who made the run.
    pub origin: WorkflowRunOrigin,
    /// Who made the root run of the run's tree.
    pub root_origin: WorkflowRunOrigin,
}

/// The shared state of the context of one wake-up.
pub struct ContextCell {
    workflow_run_id: Uuid,
    facts: BodyFacts,
    context: Mutex<DurableContext>,
    /// The scope of the body: each call runs as a part of its code.
    work: Arc<WakeUpBodyScope>,
    services: HostServices,
    latch: Arc<CallLatch>,
    suspend: SuspendFlag,
    seal: StdMutex<SealRecord>,
    held_record: StdMutex<HeldRecordSlot>,
    /// The crash plan of the test runtime that runs the wake-up, read where
    /// the wake-up made the context. A body calls from its own thread or
    /// task, which has no plan of its own; each call task takes this one.
    crash_plan: Option<crate::test_runtime::CrashPlan>,
    /// The crash that a call of the body raised. A body of a foreign client
    /// calls through a bridge that turns an unwind into an error of the
    /// call, so the unwind never reaches the engine; the engine reads this
    /// record when the body ends and raises the crash itself
    /// ([`DurableContextHandle::raise_recorded_crash`]).
    recorded_crash: StdMutex<Option<crate::test_runtime::CrashUnwind>>,
    /// The step sequence of the last context call that advanced the cursor.
    last_step_seq: AtomicI32,
}

impl ContextCell {
    fn recorded_crash_slot(&self) -> StdMutexGuard<'_, Option<crate::test_runtime::CrashUnwind>> {
        self.recorded_crash
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn seal_record(&self) -> StdMutexGuard<'_, SealRecord> {
        // A poisoned lock means a panic while it was held; the record is still
        // a valid value.
        self.seal.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes what the finished call `call` says of the seal of the context, and
    /// gives the result that the body sees. A suspend, a call after the
    /// suspend, a stop and a failure that ends the wake-up arm the flag that
    /// the engine reads after a pending poll of the body.
    fn observe<R>(
        &self,
        call: ContextCallName,
        result: Result<R, DurableBodyError>,
    ) -> Result<R, DurableBodyError> {
        match result {
            Ok(answer) => Ok(answer),
            Err(error) => Err(self.observe_failure(call, error)),
        }
    }

    fn observe_failure(&self, call: ContextCallName, error: DurableBodyError) -> DurableBodyError {
        match EndingFailure::keep(call, error) {
            Keeping::Kept(failure) => self.keep(failure),
            Keeping::NotKept(error) => {
                self.observe_suspending(&error);
                error
            }
        }
    }

    /// Moves `failure` into the seal, when it is the first one that ends the
    /// wake-up, and arms the flag that the engine reads after a pending poll of
    /// the body. Gives what the body sees: [`EndingFailure::reply_for_body`],
    /// written from a reference before the move.
    ///
    /// The body of a replay test sees a suspend. A replay test changes nothing, and
    /// its report names the failure: a body that got it would raise it, and the
    /// client would log a defect of a run that goes on.
    fn keep(&self, failure: EndingFailure) -> DurableBodyError {
        let mut record = self.seal_record();
        if self.services.is_replay_test() && record.shown_to_a_replay_test.is_none() {
            record.shown_to_a_replay_test = Some(DurableSuspendSignal {
                step_seq: self.last_step_seq.load(Ordering::Acquire),
                wake_up_generation: None,
                reason: DurableSuspendReason::WaitingOnStep,
                next_due_at: None,
            });
        }
        let seen = record.shown(&failure);
        record.keep_first(failure);
        drop(record);
        self.suspend.arm();
        seen
    }

    /// The one rule of the journal, checked after each call: a body that goes on
    /// left no step number without its record. The next call would record the
    /// number after the hole, and no replay could pass the hole. So the run
    /// quarantines with the call and the number. A wake-up that ends keeps its
    /// own cause.
    fn hold_the_record<R>(
        &self,
        call: ContextCallName,
        step_without_record: Option<i32>,
        seen: Result<R, DurableBodyError>,
    ) -> Result<R, DurableBodyError> {
        match step_without_record {
            Some(step_seq) if !self.suspend.is_armed() => {
                let text = format!(
                    "ctx.{} took step {step_seq} and left no record of it",
                    call.text()
                );
                Err(self.keep(EndingFailure::Quarantine(
                    QuarantineDetail::journal_mismatch(
                        step_seq,
                        &text,
                        CodeAtStep::LeftNoRecord {
                            call: DetailText::cut(call.text()),
                        },
                    ),
                )))
            }
            Some(_) | None => seen,
        }
    }

    /// Keeps the refusal of a call that began while another call of the body
    /// runs. The run quarantines with it, whatever the body does next: a body
    /// that handles the refusal would go on beside a call whose place in the
    /// journal another replay can give to the refused one.
    fn keep_second_call(&self, refused: CallWhileAnotherRuns) {
        let _seen_by_the_body = self.keep(EndingFailure::Quarantine(refused.detail()));
    }

    /// Notes a suspend, a call after the suspend, and a stop.
    fn observe_suspending(&self, error: &DurableBodyError) {
        match error {
            DurableBodyError::Suspend(_) => self.suspend.arm(),
            DurableBodyError::Quarantine(
                detail @ QuarantineDetail::DurableSuspendSwallowed { .. },
            ) => {
                let mut record = self.seal_record();
                if record.swallowed.is_none() {
                    record.swallowed = Some(detail.clone());
                }
                drop(record);
                self.suspend.arm();
            }
            DurableBodyError::WakeUpTimeLimit { step_seq } => {
                self.seal_record().stopped_at = Some(*step_seq);
                self.suspend.arm();
            }
            DurableBodyError::Quarantine(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::WorkflowFailed { .. }
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::LostClaim
            | DurableBodyError::RunNotActive { .. }
            | DurableBodyError::RunAbsent
            | DurableBodyError::CallDeferred { .. }
            | DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::Broker(_)
            | DurableBodyError::DatabaseFailureOfCall { .. } => {}
        }
    }
}

/// The context of one durable wake-up. Cloning shares it.
#[derive(Clone)]
pub struct DurableContextHandle {
    inner: Arc<ContextCell>,
}

impl DurableContextHandle {
    /// The handle of `context` over the registered code `hosted`: the calls
    /// that run step bodies find them there.
    pub(crate) fn hosted(context: DurableContext, hosted: HostedCode) -> DurableContextHandle {
        Self::with_code(context, CodeAccess::Hosted(Arc::new(hosted)))
    }

    /// The handle of `context`, with no call in flight and no suspend armed.
    /// `code` says where a step call finds its step body. A step with a
    /// recorded outcome needs none.
    pub(crate) fn with_code(context: DurableContext, code: CodeAccess) -> DurableContextHandle {
        DurableContextHandle {
            inner: Arc::new(ContextCell {
                workflow_run_id: context.workflow_run_id(),
                facts: BodyFacts {
                    input: context.input().to_vec(),
                    origin: context.origin().clone(),
                    root_origin: context.root_origin().clone(),
                },
                work: context.body_work(),
                context: Mutex::new(context),
                services: HostServices::new(code),
                latch: CallLatch::new(),
                suspend: SuspendFlag::new(),
                seal: StdMutex::new(SealRecord::default()),
                held_record: StdMutex::new(HeldRecordSlot::default()),
                crash_plan: crate::test_runtime::current_crash_plan(),
                recorded_crash: StdMutex::new(None),
                last_step_seq: AtomicI32::new(0),
            }),
        }
    }

    /// The services that the context calls use besides the engine context.
    pub(crate) fn services(&self) -> HostServices {
        self.inner.services.clone()
    }

    /// The facts of the wake-up at its start.
    pub fn facts(&self) -> &BodyFacts {
        &self.inner.facts
    }

    /// The id of the workflow run of this wake-up.
    pub fn workflow_run_id(&self) -> Uuid {
        self.inner.workflow_run_id
    }

    /// Whether the body runs in a replay test: it changes nothing, and the report
    /// of the test has what it found.
    pub fn is_replay_test(&self) -> bool {
        self.inner.services.is_replay_test()
    }

    /// The step sequence of the last context call of this wake-up.
    pub fn last_step_seq(&self) -> i32 {
        self.inner.last_step_seq.load(Ordering::Acquire)
    }

    fn held_record(&self) -> StdMutexGuard<'_, HeldRecordSlot> {
        // A poisoned lock means a panic while it was held; the slot is still a
        // valid value.
        self.inner
            .held_record
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds `slot` for a host that cannot hold it, and gives the number that
    /// names it. A slot held before is dropped: the engine allows one begin
    /// without its finish at a time.
    pub fn hold_record_slot(&self, slot: RecordSlot) -> u64 {
        let mut held = self.held_record();
        held.last_number += 1;
        let number = held.last_number;
        held.held = Some((number, slot));
        number
    }

    /// Takes the held slot of `number`. `None` when no slot is held by that
    /// number (the held slot, if any, stays).
    pub fn take_record_slot(&self, number: u64) -> Option<RecordSlot> {
        let mut held = self.held_record();
        match held.held.take() {
            Some((held_number, slot)) if held_number == number => Some(slot),
            Some(kept) => {
                held.held = Some(kept);
                None
            }
            None => None,
        }
    }

    /// Begins a context call: takes the latch.
    ///
    /// Errors:
    /// - [`CallError::AnotherCallRuns`] when a call holds the latch. The seal of
    ///   the context keeps the refusal, so the run quarantines also when the
    ///   body handles it. The call that runs goes on to its end.
    /// - [`SealRecord::reply_after_the_body`] when the body gave its end
    ///   ([`Self::close`]). The seal keeps nothing of such a call: it changes no
    ///   end of a wake-up, also when it comes beside the last call of the body.
    fn begin_call(&self) -> Result<CallInFlight, CallError> {
        // The end of the body is read, and the latch taken, under one lock: no
        // call begins after the close.
        let record = self.inner.seal_record();
        let body = record.body;
        let begun = match body {
            BodyState::Ended => return Err(CallError::Body(record.reply_after_the_body())),
            BodyState::Runs => self.inner.latch.begin_call(),
        };
        drop(record);
        begun.map_err(|refused| {
            self.inner.keep_second_call(refused);
            CallError::from(refused)
        })
    }

    /// Closes the context: the body gave its end. From now on no call begins,
    /// so code that the body left behind changes neither the journal nor the
    /// end of the wake-up. The call that runs now (the body dropped its
    /// awaitable, or left work made it) goes on to its end, and this function
    /// waits for it. A second close changes nothing.
    pub(crate) async fn close(&self) {
        self.inner.seal_record().body = BodyState::Ended;
        loop {
            // Made before the read, so an end between the two is seen. A loop,
            // because the call before the last one can tell its end late.
            let released = self.inner.latch.released();
            if !self.inner.latch.is_held() {
                return;
            }
            released.await;
        }
    }

    /// Whether a context call is in flight.
    pub fn call_is_in_flight(&self) -> bool {
        self.inner.latch.is_held()
    }

    /// Waits for the end of the next context call of the body. An end after
    /// this function was called counts, also before the first poll.
    ///
    /// The engine reads the seal of the context after a poll of the body. A
    /// body that is a Rust future can await a call in another task, or drop
    /// the future of a call; the end of such a call wakes no task that polls
    /// the body. The host of such a body makes this wait before each poll of
    /// the body and waits for both, so a poll of the body, and the read of
    /// the seal, come after each call.
    pub fn call_ended(&self) -> impl Future<Output = ()> + Send + '_ {
        self.inner.latch.released()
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

    /// Whether the context is sealed (a suspend or a stop) and no call is in
    /// flight. A body that is pending then waits for nothing: the engine drops
    /// it.
    pub(crate) fn is_sealed_and_idle(&self) -> bool {
        self.suspend_is_armed() && !self.call_is_in_flight()
    }

    /// Keeps a record that does not decode into its declared type, as the
    /// client found it while it read the answer of a call. The run quarantines
    /// with it, whatever the body does next, and a later call records nothing.
    ///
    /// The client tells the body by a panic. Code of the app can take that
    /// panic (a call in another task gives it to the body as a value), and a
    /// body that goes on would hide the record behind another value.
    ///
    /// After the body gave its end, code that it left behind read the record:
    /// the end of the wake-up stays as it is. The state of the body is read under
    /// the lock that notes the record, so no end of the body comes between.
    pub fn keep_unreadable_record(
        &self,
        record: UnreadableRecord,
        declared_type: &BoundedText,
        cause: &BoundedText,
    ) {
        self.keep_quarantine(unreadable_record_detail(
            record,
            self.place_of_the_last_call(),
            declared_type,
            cause,
        ));
    }

    /// Keeps the refusal of a call that the client refused before the core got
    /// it: a value that does not encode, or that does not fit its declared
    /// type. `cause` is the text of what the client raised in the body. The run
    /// quarantines with `WORKFLOW_CODE_RAISED`, whatever the body does next, as
    /// for a call that the core refuses, and a later call records nothing.
    pub fn keep_refused_call(&self, cause: &BoundedText) {
        self.keep_quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            cause.as_str(),
        ));
    }

    /// Keeps `detail` as what ends the wake-up, when it is the first end and
    /// the body still runs. Arms the suspend, so a pending body ends.
    fn keep_quarantine(&self, detail: QuarantineDetail) {
        let mut seal = self.inner.seal_record();
        match seal.body {
            BodyState::Ended => return,
            BodyState::Runs => seal.keep_first(EndingFailure::Quarantine(detail)),
        }
        drop(seal);
        self.inner.suspend.arm();
    }

    /// Refuses the call `call` with `cause` before it runs: an argument did not
    /// read from its wire form. The refusal has the effect of a refusal that
    /// the core gives to a call that runs, and the call takes no step number.
    ///
    /// Gives what the body sees: the refusal, or its quarantine when it is a
    /// defect of the code ([`ContextCallName::refusal`]); and, as
    /// [`Self::run_call`], what ended the wake-up already, or the defect of a
    /// call while another one runs.
    pub(crate) fn refuse_call(
        &self,
        call: ContextCallName,
        cause: InvalidDurableCall,
    ) -> CallError {
        let refused = DurableBodyError::InvalidCall(cause);
        if call == ContextCallName::StepStatement {
            // It belongs to the database step that runs, and holds no latch.
            return CallError::Body(refused);
        }
        let _in_flight = match self.begin_call() {
            Ok(in_flight) => in_flight,
            Err(not_begun) => return not_begun,
        };
        let ended = self.inner.seal_record().reply_of_a_later_call();
        CallError::Body(ended.unwrap_or_else(|| self.inner.observe_failure(call, refused)))
    }

    /// The run and the step of the last context call.
    fn place_of_the_last_call(&self) -> RecordUnreadablePlace {
        RecordUnreadablePlace {
            workflow_run_id: self.workflow_run_id(),
            step_seq: self.last_step_seq(),
        }
    }

    /// The context, behind its lock. The methods of the context calls use it.
    pub(crate) fn context(&self) -> &Mutex<DurableContext> {
        &self.inner.context
    }

    /// The seal of the context, read under its lock.
    ///
    /// A failure that ends the wake-up moves out of the context here: the
    /// body end settles once.
    ///
    /// # Panics
    ///
    /// When the failure was taken by an earlier body end of the same context.
    async fn seal(&self) -> BodySeal {
        let context = self.inner.context.lock().await;
        let mut record = self.inner.seal_record();
        let failed = match std::mem::take(&mut record.failed) {
            FailureSlot::Clear => None,
            FailureSlot::Kept(failure) => {
                record.failed = FailureSlot::Settled;
                Some(failure)
            }
            FailureSlot::Settled => panic!(
                "the context of a durable wake-up settled its body end twice after a failure that ends the wake-up"
            ),
        };
        match (record.stopped_at, failed, context.cursor().armed_suspend()) {
            (Some(step_seq), _, _) => BodySeal::Stopped { step_seq },
            (None, Some(failure), _) => BodySeal::Failed(failure),
            (None, None, Some(signal)) => BodySeal::Suspended {
                signal: signal.clone(),
                swallowed: record.swallowed.clone(),
            },
            (None, None, None) => BodySeal::Open,
        }
    }

    /// The one rule of a body end: what the end of the body means, from how
    /// the host's body ended and the seal of the context. A host calls it when
    /// its body ended. It closes the context first, so it waits for the call
    /// that still runs, and no later call changes the answer.
    ///
    /// Raises the defect `SuspendTokenWithoutSuspend` for a suspend end with
    /// no suspend armed and no stop.
    pub async fn settle_body_end(
        &self,
        end: HostBodyEnd,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        self.close().await;
        let place = self.place_of_the_last_call();
        settle_by_seal(end, self.seal().await, place)
    }

    /// The steps that the segment can still record. A synchronous read: no I/O
    /// and no codec.
    ///
    /// Errors: the defect text as a quarantine when a call is in flight; what
    /// ended the wake-up, after the body gave its end.
    pub fn segment_steps_left(&self) -> Result<u32, DurableBodyError> {
        let _in_flight = self.begin_call().map_err(CallError::into_body_error)?;
        let context = self
            .inner
            .context
            .try_lock()
            .map_err(|_| CallWhileAnotherRuns.body_error())?;
        Ok(u32::try_from(context.segment_steps_left()).unwrap_or(0))
    }

    /// Ends the segment with `carry` as the input of the next one. A
    /// synchronous check: no I/O and no codec; the encode of the carry and its
    /// size check run at the commit of the body end.
    ///
    /// Errors: `NewSegmentWithOpenSteps` while a step is open; the defect text
    /// as a quarantine when a call is in flight; the failure or the stop that
    /// ended the wake-up already.
    pub fn new_segment(
        &self,
        carry: impl Into<CallInput>,
        target_version: Option<i16>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        let _in_flight = self.begin_call().map_err(CallError::into_body_error)?;
        if let Some(ended) = self.inner.seal_record().reply_of_a_later_call() {
            return Err(ended);
        }
        let mut context = self
            .inner
            .context
            .try_lock()
            .map_err(|_| CallWhileAnotherRuns.body_error())?;
        let outcome = context.new_segment(carry, target_version);
        self.inner.observe(ContextCallName::NewSegment, outcome)
    }

    /// Ends the segment as [`Self::new_segment`] does, for a call that names
    /// the workflow whose version runs next. A name other than the workflow of
    /// this run quarantines the run with `WORKFLOW_CODE_RAISED`: a segment
    /// carries the run into another version of its own workflow only.
    ///
    /// Errors: as [`Self::new_segment`]; the quarantine above.
    pub fn new_segment_of(
        &self,
        target_workflow: &str,
        carry: impl Into<CallInput>,
        target_version: Option<i16>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        let own = {
            let _in_flight = self.begin_call().map_err(CallError::into_body_error)?;
            let context = self
                .inner
                .context
                .try_lock()
                .map_err(|_| CallWhileAnotherRuns.body_error())?;
            context.own_workflow_name().to_owned()
        };
        if own != target_workflow {
            return Err(self.inner.keep(EndingFailure::Quarantine(
                QuarantineDetail::code_raised(
                    CodePlace::DurableFunctionBody,
                    &format!(
                        "new_segment names the workflow `{target_workflow}`; a segment continues the workflow `{own}` only"
                    ),
                ),
            )));
        }
        self.new_segment(carry, target_version)
    }

    /// Runs the context call `name` to its end on a task of the wake-up, not on the
    /// caller's future. A caller that drops its awaitable loses the answer
    /// only: the call commits or fails as a whole, and the latch releases at
    /// its end. The task runs as a part of the code of the wake-up, so the body
    /// of a database step enters its work into the wake-up.
    ///
    /// Errors: the call's own; the defect text as a quarantine when another
    /// call is in flight; the failure or the stop that ended the wake-up
    /// already, for a call after it ([`SealRecord::reply_of_a_later_call`]);
    /// what ended the wake-up, for a call after the body gave its end. A call
    /// that gets one of the last three does not run.
    pub(crate) async fn run_call<R, F>(
        &self,
        name: ContextCallName,
        call: F,
    ) -> Result<R, CallError>
    where
        R: Send + 'static,
        F: for<'a> FnOnce(&'a mut DurableContext) -> CallFuture<'a, R> + Send + 'static,
    {
        if self.recorded_crash().is_some() {
            return Err(CallError::ClientClosed);
        }
        let in_flight = self.begin_call()?;
        if let Some(ended) = self.inner.seal_record().reply_of_a_later_call() {
            return Err(CallError::Body(ended));
        }
        let cell = Arc::clone(&self.inner);
        let crash_plan = self.inner.crash_plan.clone();
        let task = tokio::spawn(crate::test_runtime::with_crash_plan(
            crash_plan,
            self.inner.work.run_call(async move {
                let _in_flight = in_flight;
                let mut context = cell.context.lock().await;
                let result = call(&mut context).await;
                let last_step_seq = context.cursor().next_seq().saturating_sub(1);
                cell.last_step_seq.store(last_step_seq, Ordering::Release);
                let seen = cell.observe(name, result);
                cell.hold_the_record(name, context.step_without_record(), seen)
            }),
        ));
        match task.await {
            Ok(result) => result.map_err(CallError::Body),
            Err(failed) => match failed.try_into_panic() {
                Ok(payload) => {
                    if let Some(crash) = payload.downcast_ref::<crate::test_runtime::CrashUnwind>()
                    {
                        *self.inner.recorded_crash_slot() = Some(*crash);
                    }
                    std::panic::resume_unwind(payload)
                }
                Err(_cancelled) => Err(CallError::ClientClosed),
            },
        }
    }

    fn recorded_crash(&self) -> Option<crate::test_runtime::CrashUnwind> {
        *self.inner.recorded_crash_slot()
    }

    /// Raises the crash that a call of the body recorded, as the unwind of a
    /// crash of the test runtime; with none recorded, it does nothing.
    pub(crate) fn raise_recorded_crash(&self) {
        if let Some(crash) = self.recorded_crash() {
            std::panic::resume_unwind(Box::new(crash));
        }
    }
}

/// Why a context call did not answer.
#[derive(Debug)]
pub(crate) enum CallError {
    /// Another call of the body was in flight: the defect of the latch.
    AnotherCallRuns,
    /// The call ran and failed, or the context sealed.
    Body(DurableBodyError),
    /// The call was cancelled with its runtime: the client closed under it.
    ClientClosed,
}

impl From<CallWhileAnotherRuns> for CallError {
    fn from(_: CallWhileAnotherRuns) -> Self {
        CallError::AnotherCallRuns
    }
}

impl CallError {
    /// The error that a typed method gives the body: the latch defect as a
    /// quarantine with the text of the defect.
    pub(crate) fn into_body_error(self) -> DurableBodyError {
        match self {
            CallError::AnotherCallRuns => CallWhileAnotherRuns.body_error(),
            CallError::ClientClosed => DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                &DefectCause::ClientClosedDuringCall.text(),
            )),
            CallError::Body(error) => error,
        }
    }
}

/// The future of one context call, over the context behind its lock.
pub(crate) type CallFuture<'a, R> =
    std::pin::Pin<Box<dyn Future<Output = Result<R, DurableBodyError>> + Send + 'a>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_after_the_end_of_the_wake_up_gets_what_ended_it() {
        let open = SealRecord::default();
        assert!(open.reply_of_a_later_call().is_none());

        let stopped = SealRecord {
            stopped_at: Some(4),
            ..SealRecord::default()
        };
        assert!(matches!(
            stopped.reply_of_a_later_call(),
            Some(DurableBodyError::WakeUpTimeLimit { step_seq: 4 })
        ));

        let failed = SealRecord {
            failed: FailureSlot::Kept(EndingFailure::RunAbsent),
            ..SealRecord::default()
        };
        assert!(matches!(
            failed.reply_of_a_later_call(),
            Some(DurableBodyError::RunAbsent)
        ));

        let settled = SealRecord {
            failed: FailureSlot::Settled,
            ..SealRecord::default()
        };
        assert!(matches!(
            settled.reply_of_a_later_call(),
            Some(DurableBodyError::LostClaim)
        ));
    }

    #[test]
    fn a_call_after_the_end_of_the_body_gets_what_ended_the_wake_up_else_the_lost_claim() {
        let ended_well = SealRecord {
            body: BodyState::Ended,
            ..SealRecord::default()
        };
        assert!(matches!(
            ended_well.reply_after_the_body(),
            DurableBodyError::LostClaim
        ));

        let stopped = SealRecord {
            body: BodyState::Ended,
            stopped_at: Some(4),
            ..SealRecord::default()
        };
        assert!(matches!(
            stopped.reply_after_the_body(),
            DurableBodyError::WakeUpTimeLimit { step_seq: 4 }
        ));
    }
}
