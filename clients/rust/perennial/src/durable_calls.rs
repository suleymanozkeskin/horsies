//! The durable workflow context over `perennial_core::host::DurableContextHandle`: the shared state of the async and the
//! blocking context, the decoding of step ends, and the recorded calls that need no reply type.
//!
//! One implementation serves `WorkflowContext` (`SuspendMode::AsyncPending`) and the blocking context
//! (`SuspendMode::BlockingUnwind`), so both write the same journal and map refusals the same way. A call that the
//! API gives no failure (`run_step`, `sleep`, `now`, ...) treats a call the core refuses as a defect of the body: it
//! panics with a [`PerennialDefect`](crate::PerennialDefect) that names the call.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial_core::definitions::{EndHookDeadline, HookTargetSpec};
use perennial_core::host::{
    BATCH_ITEM_MAXIMUM, CallCandidates, ChildAtParentEnd as CoreChildAtParentEnd, CodePlace,
    ContextAnswer, ContextReply, DatabaseStepCall as CoreDatabaseStepCall, DatabaseStepConfig,
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableHandle, DurableSleepRequest,
    DurableStepOutcome, DurableTaskBatch, DurableTaskBatchItem, DurableTaskRequest,
    GraphTimerTarget, InlineStepCall as CoreInlineStepCall, InlineStepConfig, InvalidDurableCall,
    NewSegmentError, QuarantineDetail, RecordBegun, RecordComputed, UnreadableRecord,
    render_quarantine_detail,
};
use perennial_core::host::{OtherMembers, WaitAllAnswer, WaitFirstAnswer};
use perennial_core::operations::wire::context::calls::WireContextCall;
use perennial_core::operations::wire::context::members::HandleWire;
use perennial_core::operations::wire::context::members::TimerWire;
use perennial_core::operations::wire::context::request_members::{
    RetryWire, SignalArrivalWire, WaitMemberWire, WaitUntilWire,
};
use perennial_core::operations::wire::context::requests::{WaitAllCall, WaitFirstCall};
use perennial_core::operations::wire::context::scalars::EngineList;
use perennial_core::operations::wire::context::scalars::SignedMicros;
use perennial_core::operations::wire::context::scalars::TextSlot;
use perennial_core::operations::wire::scalars::instant_of_micros;
use perennial_core::operations::wire::shape::JSON_INTEGER_MAXIMUM;
use perennial_core::refusal::BoundedText;
use perennial_core::values::{JsonText, ValueCodec as CoreValueCodec};
use uuid::Uuid;

use crate::code_sets::*;
use crate::context::{
    CallWithEndHooks, ChildAtParentEnd, ChildPending, NewSegment, Pending, SignalKind,
    StepEndHookInput,
};
use crate::context_answers::{wait_all_answer, wait_first_answer};
use crate::definitions::{
    DatabaseStepCall, EndHook, InlineStepCall, PerennialError, PublishedValue, StepCall, Value,
};
use crate::error_codec::{EndReasonWire, EndWire};
use crate::json_values::{EncodedInput, json_bytes_of, record_text_of, value_of_json};
use crate::outcomes::{NotCompleted, StepError};
use crate::panics::UnreadableRecordDefect;
use crate::reasons::*;
use crate::registry::{Bound, CallSpecs, EndHookTargetData, RunLimitData, ScopeData};
use crate::runs::{ChildOutcome, Origin, RunRef};

/// Whether the future of an async body still lives: the host holds the sender beside the body, and the channel closes
/// when the engine drops both.
pub(crate) type BodyAlive = tokio::sync::watch::Receiver<()>;

/// How a durable body yields control when the core seals or suspends its context.
#[derive(Debug, Clone)]
pub(crate) enum SuspendMode {
    /// An `async fn` body stays pending, so the wake-up host sees a sealed and idle context, and the engine drops the
    /// body. A task that the body started is not dropped with it: a call in such a task unwinds when the body is gone,
    /// so the task ends and the process keeps nothing of the wake-up.
    AsyncPending(BodyAlive),
    /// A blocking body unwinds with the suspend token.
    BlockingUnwind,
}

/// The context of the core that the calls below go to. The unit tests can put recorded answers in its place.
#[cfg(not(test))]
pub(crate) use perennial_core::host::DurableContextHandle as CoreContext;

#[cfg(test)]
pub(crate) use crate::recorded_answer_tests::core_context::CoreContext;

/// The state that the async context and the blocking context share.
pub struct DurableInner {
    pub(crate) handle: CoreContext,
    pub(crate) specs: Arc<CallSpecs>,
    pub(crate) codec: Arc<dyn CoreValueCodec>,
    pub(crate) origin: Origin,
    pub(crate) root_origin: Origin,
    pub(crate) workflow_name: &'static str,
    pub(crate) suspend_mode: SuspendMode,
    pub(crate) end_run_cancelled:
        Arc<std::sync::Mutex<Option<perennial_core::host::EndRunCancelled>>>,
}

impl std::fmt::Debug for DurableInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableInner")
            .field("workflow_name", &self.workflow_name)
            .field("workflow_run_id", &self.handle.workflow_run_id())
            .field("suspend_mode", &self.suspend_mode)
            .finish()
    }
}

impl DurableInner {
    pub(crate) fn new(
        handle: impl Into<CoreContext>,
        specs: Arc<CallSpecs>,
        codec: Arc<dyn CoreValueCodec>,
        workflow_name: &'static str,
        suspend_mode: SuspendMode,
    ) -> DurableInner {
        let handle = handle.into();
        let origin = crate::graph_build::workflow_run_origin_of(&handle.facts().origin);
        let root_origin = crate::graph_build::workflow_run_origin_of(&handle.facts().root_origin);
        DurableInner {
            handle,
            specs,
            codec,
            origin,
            root_origin,
            workflow_name,
            suspend_mode,
            end_run_cancelled: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub(crate) fn record_end_run_cancelled(&self, token: perennial_core::host::EndRunCancelled) {
        let mut slot = self
            .end_run_cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(token);
    }

    /// Suspends the body according to its mode. Never returns.
    pub(crate) async fn suspend_now(&self) -> ! {
        match &self.suspend_mode {
            SuspendMode::AsyncPending(alive) => {
                let mut alive = alive.clone();
                // The host sends nothing: only the end of the body ends this wait.
                while alive.changed().await.is_ok() {}
            }
            SuspendMode::BlockingUnwind => {}
        }
        std::panic::resume_unwind(Box::new(perennial_core::host::DurableSuspendToken))
    }

    /// Dispatches a named wire call. A wake-up that ends suspends the body; a call that the core refuses is an
    /// `InvalidCall` for the caller to turn into a failure or a defect.
    pub(crate) async fn dispatch_named(
        &self,
        call: CallName,
        wire: WireContextCall,
    ) -> Result<ContextAnswer, InvalidCall> {
        match self.handle.dispatch_named(wire).await {
            ContextReply::Answer(answer) => Ok(answer),
            ContextReply::Suspended | ContextReply::Stopped => self.suspend_now().await,
            ContextReply::Failed(error) => self.handle_body_error(call, error).await,
            ContextReply::Defect(defect) => {
                crate::link::defect(defect.subject.text(), defect.cause.text())
            }
        }
    }

    /// Dispatches a named `signal_or_start` wire call, returning both the core's
    /// recorded answer and the receiver's resolved retention class when a run was
    /// started or signalled.
    pub(crate) async fn dispatch_signal_or_start_named(
        &self,
        call: CallName,
        wire: perennial_core::operations::wire::context::requests::SignalOrStartCall,
    ) -> Result<
        (
            perennial_core::host::RecordedSignalOrStart,
            Option<perennial_core::operations::wire::families::sends::values::RetentionWire>,
        ),
        InvalidCall,
    > {
        match self.handle.dispatch_signal_or_start_named(wire).await {
            Ok(pair) => Ok(pair),
            Err(ContextReply::Suspended | ContextReply::Stopped) => self.suspend_now().await,
            Err(ContextReply::Failed(error)) => self.handle_body_error(call, error).await,
            Err(ContextReply::Defect(defect)) => {
                crate::link::defect(defect.subject.text(), defect.cause.text())
            }
            Err(ContextReply::Answer(other)) => crate::link::defect(
                format!("{call:?}"),
                format!("unexpected answer reply from dispatch_signal_or_start_named: {other:?}"),
            ),
        }
    }

    /// Maps the error of a call on the handle to the end of the body. A refused call is an `InvalidCall`. A core
    /// error that already sealed the context suspends the body, and the wake-up host ends it by the seal. A guard
    /// quarantine or workflow failure that no seal holds raises a defect, so the body ends and the core decides
    /// the quarantine; it never leaves the body pending with no end.
    pub(crate) async fn handle_body_error<T>(
        &self,
        call: CallName,
        error: DurableBodyError,
    ) -> Result<T, InvalidCall> {
        match body_call_action(call, error) {
            BodyCallAction::Invalid(invalid) => Err(invalid),
            BodyCallAction::Suspend => self.suspend_now().await,
            BodyCallAction::Defect { subject, cause } => {
                std::panic::resume_unwind(Box::new(crate::PerennialDefect { subject, cause }))
            }
        }
    }

    /// The answer of a call on the handle: the value, or the body suspended, or the call refused (a defect here).
    pub(crate) async fn answer<T>(&self, call: CallName, result: Result<T, DurableBodyError>) -> T {
        match result {
            Ok(value) => value,
            Err(error) => match self.handle_body_error(call, error).await {
                Ok(value) => value,
                Err(invalid) => defect_on_invalid(call, invalid),
            },
        }
    }

    /// What `read` makes of the answer of a call. A record that it cannot read as the declared type ends the wake-up: the
    /// core keeps it before the panic goes on, because code of the app can take the panic (a call in a spawned task gives
    /// it as a `JoinError`), and a body that goes on would complete without the record.
    pub(crate) fn reading<T>(&self, read: impl FnOnce() -> T) -> T {
        match std::panic::catch_unwind(AssertUnwindSafe(read)) {
            Ok(value) => value,
            Err(payload) => {
                if let Some(unreadable) = payload.downcast_ref::<UnreadableRecordDefect>() {
                    self.handle.keep_unreadable_record(
                        unreadable.record,
                        &BoundedText::new(&unreadable.declared_type),
                        &BoundedText::new(&unreadable.cause),
                    );
                }
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// The answer of a call that gives the body no value (`publish`, `reply`, `sleep`, `stop_steps`), as
    /// [`Self::answer`]. `None`: the call failed while a blocking body unwinds, so a destructor of the body made it.
    ///
    /// Rust ends the process when a second unwind leaves a destructor, and every other body of the process with it. So
    /// the call returns there and the first unwind goes on. Nothing is lost: the seal of the context holds a call after
    /// a suspend, and a defect of the call is printed, as a panic prints it.
    pub(crate) async fn answer_unless_unwinding<T>(
        &self,
        call: CallName,
        result: Result<T, DurableBodyError>,
    ) -> Option<T> {
        let error = match result {
            Ok(value) => return Some(value),
            Err(error) => error,
        };
        if !self.unwinds() {
            return Some(self.answer(call, Err(error)).await);
        }
        match body_call_action(call, error) {
            BodyCallAction::Suspend => {}
            BodyCallAction::Invalid(invalid) => {
                crate::panics::print_defect(&defect_of_invalid(call, &invalid));
            }
            BodyCallAction::Defect { subject, cause } => {
                crate::panics::print_defect(&crate::PerennialDefect { subject, cause });
            }
        }
        None
    }

    /// Raises the defect of a call that this library refuses before the core gets it (a value that does not encode). It
    /// ends the wake-up: the core keeps it before the panic goes on, because code of the app can take the panic, and a
    /// body that goes on would complete without the call.
    pub(crate) fn refused(&self, call: CallName, invalid: InvalidCall) -> ! {
        self.keep_refusal(&defect_of_invalid(call, &invalid));
        defect_on_invalid(call, invalid)
    }

    /// As [`Self::refused`], for a refusal with a text of its own.
    pub(crate) fn refused_as(&self, defect: crate::PerennialDefect) -> ! {
        self.keep_refusal(&defect);
        crate::link::defect(defect.subject, defect.cause)
    }

    /// Keeps `defect` as the end of the wake-up, with the text that its panic would give.
    fn keep_refusal(&self, defect: &crate::PerennialDefect) {
        self.handle
            .keep_refused_call(&BoundedText::new(&format!("PerennialDefect: {defect}")));
    }

    /// Raises `defect`, the refusal of a call that gives the body no value, as [`Self::refused_as`]. While a blocking
    /// body unwinds, the defect is printed and the call returns, for the reason of [`Self::answer_unless_unwinding`].
    pub(crate) fn defect_unless_unwinding(&self, defect: crate::PerennialDefect) {
        match self.unwinds() {
            true => crate::panics::print_defect(&defect),
            false => self.refused_as(defect),
        }
    }

    /// Whether the thread of a blocking body unwinds now, by a suspend or by a panic of the body.
    fn unwinds(&self) -> bool {
        match self.suspend_mode {
            SuspendMode::AsyncPending(_) => false,
            SuspendMode::BlockingUnwind => std::thread::panicking(),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Body-call endings
// ---------------------------------------------------------------------------------------------------------------------

/// What a body call error does to the body future.
#[derive(Debug)]
enum BodyCallAction {
    /// The call was refused: the caller turns it into a failure or a defect.
    Invalid(InvalidCall),
    /// The core sealed the context (a suspend, a stop, or a kept failure): the wake-up host ends the body by it.
    Suspend,
    /// Raise this defect in the body, so the body ends and the core settles the wake-up.
    Defect { subject: String, cause: String },
}

/// The action of a body call error. Pure.
///
/// A `Suspend`, a `WakeUpTimeLimit`, a kept wake-up failure (including `DatabaseFailureOfCall`, whose seal already
/// holds the `Broker` error) and a swallowed-suspend quarantine have a seal that ends a pending body. Every other
/// quarantine (a second call at the same time, a record that does not read) raises its defect ([`quarantine_defect`]):
/// the seal holds it too, except the quarantine of a closed client. A `WorkflowFailed` error has no seal: it raises the
/// defect of the call, as Python does.
fn body_call_action(call: CallName, error: DurableBodyError) -> BodyCallAction {
    let rendered = error.to_string();
    match error {
        DurableBodyError::InvalidCall(invalid) => {
            BodyCallAction::Invalid(invalid_from_durable(call, &invalid))
        }
        DurableBodyError::Suspend(_)
        | DurableBodyError::WakeUpTimeLimit { .. }
        | DurableBodyError::LostClaim
        | DurableBodyError::RunNotActive { .. }
        | DurableBodyError::RunAbsent
        | DurableBodyError::CallDeferred { .. }
        | DurableBodyError::VersionMoveRefused(_)
        | DurableBodyError::VersionMoveSuperseded
        | DurableBodyError::Broker(_)
        | DurableBodyError::DatabaseFailureOfCall { .. } => BodyCallAction::Suspend,
        DurableBodyError::Quarantine(QuarantineDetail::DurableSuspendSwallowed { .. }) => {
            BodyCallAction::Suspend
        }
        DurableBodyError::Quarantine(detail) => quarantine_defect(call, &detail),
        DurableBodyError::NewSegment(refused) => BodyCallAction::Defect {
            subject: format!("{call:?}"),
            cause: format!(
                "the core gave a new_segment error to a call that is no new_segment: {refused}"
            ),
        },
        DurableBodyError::WorkflowFailed { error_code, .. } => BodyCallAction::Defect {
            subject: format!("ctx.{}", call.wire_text()),
            cause: format!("the workflow failed ({error_code}): {rendered}"),
        },
    }
}

/// The defect that a quarantine of the run raises in the body, with the subject and the text of the Python and
/// TypeScript clients. Pure.
///
/// A call that the context does not take (a second call at the same time, a call of a closed client) is a defect of the
/// durable context, with its own text. Every other quarantine is a defect of the call: it names the reason, and the core
/// gives the text.
fn quarantine_defect(call: CallName, detail: &QuarantineDetail) -> BodyCallAction {
    match detail {
        QuarantineDetail::WorkflowCodeRaised {
            place: CodePlace::DurableFunctionBody,
            message,
        } => BodyCallAction::Defect {
            subject: "durable context".to_owned(),
            cause: message.as_str().to_owned(),
        },
        QuarantineDetail::WorkflowCodeRaised {
            place: CodePlace::GraphBuilder | CodePlace::RecordedFunction,
            ..
        }
        | QuarantineDetail::JournalMismatch { .. }
        | QuarantineDetail::StepInputChanged { .. }
        | QuarantineDetail::WakeUpCrashLimitReached { .. }
        | QuarantineDetail::StepNotInDefinitions { .. }
        | QuarantineDetail::SegmentFull { .. }
        | QuarantineDetail::RecordUnreadable { .. }
        | QuarantineDetail::WakeUpEndNotRecorded { .. }
        | QuarantineDetail::NewSegmentVersionNotRegistered { .. }
        | QuarantineDetail::GraphBuildRefused { .. }
        | QuarantineDetail::DurableSuspendSwallowed { .. }
        | QuarantineDetail::EndHookTargetNotInDefinitions { .. }
        | QuarantineDetail::StepStartDeploymentProblem { .. }
        | QuarantineDetail::ObservedRunNotInDefinitions { .. }
        | QuarantineDetail::SentRunNotInDefinitions { .. }
        | QuarantineDetail::DatabaseStatementRefused { .. }
        | QuarantineDetail::NewSegmentDropsBufferedSignal { .. }
        | QuarantineDetail::NewSegmentChangesRunLimit { .. }
        | QuarantineDetail::ReturnTypeMismatch { .. }
        | QuarantineDetail::ReturnNotATaskResult { .. }
        | QuarantineDetail::ReturnValueNotStorable { .. }
        | QuarantineDetail::ReturnTextNotJson { .. }
        | QuarantineDetail::ResultDoesNotReadBack { .. }
        | QuarantineDetail::ResultRefusedByValueCodec { .. } => BodyCallAction::Defect {
            subject: format!("ctx.{}", call.wire_text()),
            cause: format!(
                "the run is quarantined ({}): {}",
                detail.reason().as_str(),
                render_quarantine_detail(detail)
            ),
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Subjects, refused calls and defects
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn subject_none(call: CallName) -> ReasonSubject {
    ReasonSubject { call, target: None }
}

fn invalid_from_durable(call: CallName, invalid: &InvalidDurableCall) -> InvalidCall {
    let detail = invalid.to_string();
    let coded = invalid.coded_argument();
    InvalidCall {
        code: crate::link::invalid_call_code_of_core(coded.code),
        field: coded.field.text(perennial_core::client::ClientFamily::Rust),
        subject: subject_none(call),
        detail,
    }
}

/// A refused call of a method that the API gives no failure is a defect of the body. The subject and the cause
/// have the Python text: `ctx.PUBLISH` and `VALUE_TOO_LARGE (value): <detail>`.
fn defect_on_invalid(call: CallName, invalid: InvalidCall) -> ! {
    std::panic::panic_any(defect_of_invalid(call, &invalid))
}

/// The defect of [`defect_on_invalid`]. Pure.
fn defect_of_invalid(call: CallName, invalid: &InvalidCall) -> crate::PerennialDefect {
    crate::PerennialDefect {
        subject: format!("ctx.{}", call.wire_text()),
        cause: format!(
            "{} ({}): {}",
            invalid.code.text(),
            invalid.field,
            invalid.detail
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Decoding the end of a step or a child
// ---------------------------------------------------------------------------------------------------------------------

fn need_ended_at(subject: &str, ended_at: Option<DateTime<Utc>>) -> DateTime<Utc> {
    match ended_at {
        Some(ended_at) => ended_at,
        None => crate::link::defect(
            subject.to_owned(),
            "the core answered an end with no ended_at".to_owned(),
        ),
    }
}

/// The end reason of a step or child that did not complete and declared no error. A code or a cause that the reason
/// set `N` does not list is a defect of the core's answer (its text names the code).
fn end_reason_of<N: EndReasonWire>(subject: &str, wire: EndWire) -> N {
    match N::from_wire(wire) {
        Ok(reason) => reason,
        Err(refused) => crate::link::defect(
            subject.to_owned(),
            format!("the core ended the step in a way this call does not list: {refused}"),
        ),
    }
}

/// The end of a failed step or child that no declared error took: an end reason of the catalog. A code that is in no
/// catalog, or one whose record is not whole, is an unreadable record: `declared` is the error type that the current
/// code declares, and another version of the code wrote the error.
fn end_wire_of_failed(
    declared: &str,
    error_code: &str,
    error_message: Option<String>,
    error_data: Option<&serde_json::value::RawValue>,
    ended_at: Option<DateTime<Utc>>,
) -> EndWire {
    let read: Result<EndWire, serde_json::Error> =
        crate::error_codec::end_wire_of_err(error_code, error_message, error_data, ended_at);
    match read {
        Ok(wire) => wire,
        Err(cause) => crate::link::unreadable_record(
            UnreadableRecord::StepOutcome,
            declared,
            format!("the error `{error_code}` of a step does not read: {cause}"),
        ),
    }
}

/// `Result<T, StepError<E, N>>` of the end of a step or a child, as the core gave it. `N` is the reason set of the
/// call: a step, a durable child or a graph child.
pub(crate) fn decode_step_end<T: Value, E: PerennialError, N: EndReasonWire>(
    outcome: DurableStepOutcome,
) -> Result<T, StepError<E, N>> {
    const SUBJECT: &str = "step outcome";
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match value_of_json::<T>(&bytes) {
            Ok(value) => Ok(value),
            Err(cause) => crate::link::unreadable_record(
                UnreadableRecord::StepOutcome,
                std::any::type_name::<T>(),
                format!("the stored output of a step does not decode: {cause}"),
            ),
        },
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            error_data,
            ended_at,
            deadline_cause,
        } => {
            // The data stays raw text: a `serde_json::Value` does not keep an integer wider than 64 bits.
            let data = error_data
                .as_deref()
                .map(value_of_json::<Box<serde_json::value::RawValue>>)
                .transpose();
            let data = match data {
                Ok(data) => data,
                Err(cause) => crate::link::unreadable_record(
                    UnreadableRecord::StepOutcome,
                    std::any::type_name::<E>(),
                    format!("the data of the error `{error_code}` is no JSON: {cause}"),
                ),
            };
            match crate::error_codec::decode_any_error_raw::<E>(&error_code, data.as_deref()) {
                Ok(Some(declared)) => return Err(StepError::Failed(declared)),
                Ok(None) => {}
                Err(cause) => crate::link::unreadable_record(
                    UnreadableRecord::StepOutcome,
                    std::any::type_name::<E>(),
                    format!("the declared error `{error_code}` does not read: {cause}"),
                ),
            }
            let wire = match deadline_cause {
                Some(cause) => EndWire::DeadlinePassed {
                    cause: crate::mirror::deadline_cause_of_core(cause),
                    ended_at: need_ended_at(SUBJECT, ended_at),
                },
                None => end_wire_of_failed(
                    std::any::type_name::<E>(),
                    &error_code,
                    error_message,
                    data.as_deref(),
                    ended_at,
                ),
            };
            Err(StepError::NotCompleted(NotCompleted {
                reason: end_reason_of::<N>(SUBJECT, wire),
            }))
        }
        DurableStepOutcome::Cancelled {
            ended_at,
            cancel_cause,
            deadline_cause,
        } => {
            let ended_at = need_ended_at(SUBJECT, ended_at);
            let wire = match (deadline_cause, cancel_cause) {
                (Some(cause), _) => EndWire::DeadlinePassed {
                    cause: crate::mirror::deadline_cause_of_core(cause),
                    ended_at,
                },
                (None, Some(cause)) => EndWire::Cancelled {
                    cause: crate::mirror::cancel_cause_of_core(cause),
                    ended_at,
                },
                (None, None) => crate::link::defect(
                    SUBJECT.to_owned(),
                    "the core answered a cancelled end with no cancel cause and no deadline cause"
                        .to_owned(),
                ),
            };
            Err(StepError::NotCompleted(NotCompleted {
                reason: end_reason_of::<N>(SUBJECT, wire),
            }))
        }
        DurableStepOutcome::KeptRunning {
            child,
            parent_ended_at,
        } => {
            let wire = EndWire::ChildStepKeptRunning {
                child: crate::runs::WorkflowRunId::of_core(
                    perennial_core::refusal::WorkflowRunId::new(child),
                ),
                parent_ended_at,
            };
            Err(StepError::NotCompleted(NotCompleted {
                reason: end_reason_of::<N>(SUBJECT, wire),
            }))
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Wire builders
// ---------------------------------------------------------------------------------------------------------------------

fn end_hooks_of<I>(
    call: CallName,
    hooks: impl IntoIterator<Item = EndHook<I>>,
) -> Result<Vec<HookTargetSpec>, InvalidCall> {
    let mut specs = Vec::new();
    for hook in hooks {
        match hook.into_data() {
            EndHookTargetData::Task { name, deadline } => specs.push(HookTargetSpec::Task {
                task_name: name.to_owned(),
                deadline: match deadline {
                    Some(length) => EndHookDeadline::AfterEnd(length),
                    None => EndHookDeadline::NoDeadline,
                },
            }),
            EndHookTargetData::Workflow { name, version } => {
                let version_i16 = i16::try_from(version).map_err(|_| {
                    crate::wire::invalid_call(
                        call,
                        InvalidCallCode::CountOutOfRange,
                        "end_hooks",
                        format!("the hook workflow version {version} is outside 1..=32,767"),
                    )
                })?;
                specs.push(HookTargetSpec::WorkflowVersion {
                    workflow_name: name.to_owned(),
                    version: version_i16,
                });
            }
        }
    }
    Ok(specs)
}

/// The canonical key text of a run limit that keys by an input field; `None` for another limit.
fn limit_key_text_of(
    call: CallName,
    limit: Option<&RunLimitData>,
    input: &[u8],
) -> Result<Option<perennial_core::host::CanonicalKeyText>, InvalidCall> {
    match limit.map(|limit| &limit.scope) {
        None | Some(ScopeData::WholeLimit | ScopeData::CreatingRun) => Ok(None),
        Some(ScopeData::InputField { field }) => {
            crate::wire::limit_key_text_of(call, field, input).map(Some)
        }
    }
}

fn retry_of_stored(
    options: Option<&String>,
) -> perennial_core::operations::wire::context::request_members::RetryWire {
    match options.map(|options| TextSlot::new(options.clone())) {
        Some(Ok(slot)) => RetryWire::ByTaskOptions { options: slot },
        Some(Err(_)) | None => RetryWire::NoRetry {},
    }
}

/// The candidates that a call declares with `among`. Pure.
pub(crate) fn candidates_of(names: Option<&[&'static str]>) -> CallCandidates {
    names.map_or(CallCandidates::NotDeclared, |names| {
        CallCandidates::Among(names.iter().map(|name| (*name).to_owned()).collect())
    })
}

/// The candidates of a list of calls of the task `task_name`. The core compares one list with the one task: the first
/// list that does not name the task, so that no call of the list hides it; else the first list. Pure.
fn candidates_of_list<In, T, E>(
    calls: &[CallWithEndHooks<In, T, E>],
    task_name: &str,
) -> CallCandidates {
    let mut declared = calls
        .iter()
        .filter_map(|(call, _hooks)| call.options().candidates.as_deref());
    let first = declared.clone().next();
    candidates_of(declared.find(|names| !names.contains(&task_name)).or(first))
}

/// The bytes of the encoded input of a call, for its request. The call keeps its own text.
fn plain_input_of(encoded: &EncodedInput) -> Result<Vec<u8>, String> {
    encoded.clone().map(JsonText::into_bytes)
}

/// Moves the bytes out of an owned encoded input without copying them.
fn into_plain_input(encoded: EncodedInput) -> Result<Vec<u8>, String> {
    encoded.map(JsonText::into_bytes)
}

fn build_task_step_request<In: Value, T, E>(
    inner: &DurableInner,
    call: StepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<DurableTaskRequest, InvalidCall> {
    let name = CallName::Send;
    let (task_name, encoded_input, options) = call.into_parts();
    let plain_input = into_plain_input(encoded_input).map_err(|cause| {
        crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let spec = inner.specs.task(task_name);
    let limit_key_json = limit_key_text_of(
        name,
        spec.and_then(|spec| spec.run_limit.as_ref()),
        &plain_input,
    )?;
    Ok(DurableTaskRequest {
        task_name: task_name.to_owned(),
        plain_input: plain_input.into(),
        queue_override: None,
        priority_override: options.priority.map(i16::from),
        limit_key_json,
        end_hooks: end_hooks_of(name, hooks)?,
        deadline: options
            .start_by
            .as_ref()
            .map(|start_by| crate::wire::task_send_deadline_of(name, start_by))
            .transpose()?,
        candidates: candidates_of(options.candidates.as_deref()),
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Steps and children
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn run_step<In: Value, T: Value, E: PerennialError>(
    inner: &DurableInner,
    call: StepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let request = build_task_step_request(inner, call, hooks)
        .unwrap_or_else(|invalid| inner.refused(CallName::Send, invalid));
    let outcome = inner
        .answer(CallName::Send, inner.handle.run_step(request).await)
        .await;
    inner.reading(|| decode_step_end::<T, E, StepEndReason>(outcome))
}

pub(crate) async fn start_step<In: Value, T: Value, E: PerennialError>(
    inner: &DurableInner,
    call: StepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Pending<Result<T, StepError<E>>> {
    let request = build_task_step_request(inner, call, hooks)
        .unwrap_or_else(|invalid| inner.refused(CallName::Send, invalid));
    let handle = inner
        .answer(CallName::Send, inner.handle.start_step(request).await)
        .await;
    Pending::of_core(handle, decode_step_end::<T, E, StepEndReason>)
}

/// The items of the core for `calls`, each with its end hooks.
///
/// Errors: the first call that a check refuses, or that is a call of another task than the first one. The detail names
/// its index. Pure.
fn step_batch_items<In: Value, T, E>(
    inner: &DurableInner,
    calls: Vec<CallWithEndHooks<In, T, E>>,
    task_name: &str,
) -> Result<Vec<DurableTaskBatchItem>, InvalidCall> {
    let mut items = Vec::with_capacity(calls.len());
    for (index, (call, hooks)) in calls.into_iter().enumerate() {
        if call.task_name() != task_name {
            return Err(crate::wire::invalid_call(
                CallName::Send,
                InvalidCallCode::BatchItemOfAnotherDefinition,
                "calls",
                format!(
                    "call {index} is of the task {}, and the first one is of {task_name}",
                    call.task_name()
                ),
            ));
        }
        let request =
            build_task_step_request(inner, call, hooks).map_err(|invalid| InvalidCall {
                detail: format!("call {index}: {}", invalid.detail),
                ..invalid
            })?;
        items.push(DurableTaskBatchItem {
            plain_input: request.plain_input,
            priority_override: request.priority_override,
            limit_key_json: request.limit_key_json,
            end_hooks: request.end_hooks,
            deadline: request.deadline,
        });
    }
    Ok(items)
}

/// Splits `items` into owned chunks of at most `chunk_size` without repeatedly
/// copying the remaining tail via `split_off`. When `items.len() <= chunk_size`,
/// returns `items` untouched with zero element copies.
fn take_step_batches(
    items: Vec<DurableTaskBatchItem>,
    task_name: String,
    candidates: CallCandidates,
    chunk_size: usize,
) -> Vec<DurableTaskBatch> {
    if items.len() <= chunk_size {
        return vec![DurableTaskBatch {
            task_name,
            items,
            items_after: 0,
            candidates,
        }];
    }
    let chunk_count = items.len().div_ceil(chunk_size);
    let mut batches = Vec::with_capacity(chunk_count);
    let mut iter = items.into_iter();
    while iter.len() > 0 {
        let chunk: Vec<DurableTaskBatchItem> = iter.by_ref().take(chunk_size).collect();
        let items_after = iter.len();
        batches.push(DurableTaskBatch {
            task_name: task_name.clone(),
            items: chunk,
            items_after,
            candidates: candidates.clone(),
        });
    }
    batches
}

/// Starts a queued step for each of `calls` and gives their [`Pending`] in the same order. Every call is encoded before the
/// first one starts, so a call that a check refuses is a defect that starts no step. A list that the core refuses (empty,
/// or too long) goes to it as it is.
pub(crate) async fn start_steps<In: Value, T: Value, E: PerennialError>(
    inner: &DurableInner,
    calls: Vec<CallWithEndHooks<In, T, E>>,
) -> Vec<Pending<Result<T, StepError<E>>>> {
    let task_name = calls
        .first()
        .map_or_else(String::new, |(call, _)| call.task_name().to_owned());
    let candidates = candidates_of_list(&calls, &task_name);
    let items = step_batch_items(inner, calls, &task_name)
        .unwrap_or_else(|invalid| inner.refused(CallName::Send, invalid));
    let mut pending = Vec::with_capacity(items.len());
    for batch in take_step_batches(items, task_name, candidates, BATCH_ITEM_MAXIMUM) {
        let handles = inner
            .answer(CallName::Send, inner.handle.start_steps(batch).await)
            .await;
        pending.extend(
            handles
                .into_iter()
                .map(|handle| Pending::of_core(handle, decode_step_end::<T, E, StepEndReason>)),
        );
    }
    pending
}

pub(crate) async fn run_inline_step<In: Value, T: Value, E: PerennialError>(
    inner: &DurableInner,
    call: InlineStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let (task_name, encoded_input, candidates) = call.into_parts();
    let plain_input = into_plain_input(encoded_input).unwrap_or_else(|cause| {
        inner.refused(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause),
        )
    });
    let end_hooks =
        end_hooks_of(name, hooks).unwrap_or_else(|invalid| inner.refused(name, invalid));
    let spec = inner.specs.task(task_name);
    let config = InlineStepConfig {
        retry: retry_of_stored(spec.and_then(|spec| spec.stored_options.as_ref())).into(),
        attempt_timeout: spec.map(|spec| spec.timeout),
        candidates: candidates_of(candidates.as_deref()),
    };
    let step = CoreInlineStepCall {
        task_name: task_name.to_owned(),
        plain_input: plain_input.into(),
        config,
        end_hooks,
    };
    let outcome = inner
        .answer(name, inner.handle.run_inline_step(step).await)
        .await;
    inner.reading(|| decode_step_end::<T, E, StepEndReason>(outcome))
}

pub(crate) async fn run_database_step<In: Value, T: Value, E: PerennialError>(
    inner: &DurableInner,
    call: DatabaseStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let (task_name, encoded_input, candidates) = call.into_parts();
    let plain_input = into_plain_input(encoded_input).unwrap_or_else(|cause| {
        inner.refused(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause),
        )
    });
    let end_hooks =
        end_hooks_of(name, hooks).unwrap_or_else(|invalid| inner.refused(name, invalid));
    let spec = inner.specs.database_step(task_name);
    let config = DatabaseStepConfig {
        retry: retry_of_stored(spec.and_then(|spec| spec.stored_options.as_ref())).into(),
        step_timeout: spec.map(|spec| spec.timeout),
        candidates: candidates_of(candidates.as_deref()),
    };
    let step = CoreDatabaseStepCall {
        task_name: task_name.to_owned(),
        plain_input: plain_input.into(),
        config,
        end_hooks,
    };
    let outcome = inner
        .answer(name, inner.handle.run_database_step(step).await)
        .await;
    inner.reading(|| decode_step_end::<T, E, StepEndReason>(outcome))
}

fn build_child_request<S: crate::definitions::ChildCall>(
    inner: &DurableInner,
    call: &S,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> Result<DurableChildRequest, InvalidCall> {
    let name = CallName::Start;
    let parts = call.child_parts();
    let plain_input = plain_input_of(parts.encoded_input).map_err(|cause| {
        crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let version = i16::try_from(parts.version).map_err(|_| {
        crate::wire::invalid_call(
            name,
            InvalidCallCode::CountOutOfRange,
            "version",
            "the workflow version is outside 1..=32,767",
        )
    })?;
    let entry = inner.specs.workflow(parts.name, parts.version);
    let limit = entry.and_then(|entry| entry.run_limit.as_ref());
    let limit_key_json = limit_key_text_of(name, limit, &plain_input)?;
    Ok(DurableChildRequest {
        workflow_name: parts.name.to_owned(),
        version: Some(version),
        plain_input: plain_input.into(),
        priority_override: parts.priority.map(i16::from),
        when_parent_ends: match when_parent_ends {
            ChildAtParentEnd::Cancel => CoreChildAtParentEnd::Cancel,
            ChildAtParentEnd::KeepRunning => CoreChildAtParentEnd::KeepRunning,
        },
        limit_key_json,
        end_hooks: end_hooks_of(name, hooks)?,
        deadline: crate::wire::child_run_deadline_of(name, parts.deadline)?,
        candidates: candidates_of(parts.candidates),
    })
}

pub(crate) async fn run_child<S: crate::definitions::ChildCall>(
    inner: &DurableInner,
    call: S,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> crate::runs::ChildOutcome<S::Run>
where
    S::Run: StartCallRunTypes,
{
    let request = build_child_request(inner, &call, ChildAtParentEnd::Cancel, hooks)
        .unwrap_or_else(|invalid| inner.refused(CallName::Start, invalid));
    let outcome = inner
        .answer(CallName::Start, inner.handle.run_child(request).await)
        .await;
    inner.reading(|| <S::Run as StartCallRunTypes>::decode_child(outcome))
}

pub(crate) async fn start_child<S: crate::definitions::ChildCall>(
    inner: &DurableInner,
    call: S,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> ChildPending<crate::runs::ChildOutcome<S::Run>, S::Run>
where
    S::Run: StartCallRunTypes,
{
    let request = build_child_request(inner, &call, when_parent_ends, hooks)
        .unwrap_or_else(|invalid| inner.refused(CallName::Start, invalid));
    let handle = inner
        .answer(CallName::Start, inner.handle.start_child(request).await)
        .await;
    let child_id = handle.child_workflow_run_id.unwrap_or_else(|| {
        crate::link::defect(
            "ctx.start_child".to_owned(),
            "core fact missing: the child handle names no child workflow run id".to_owned(),
        )
    });
    let run = crate::sealed::ChildCallData::run_of(
        &call,
        crate::runs::WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(child_id)),
    );
    ChildPending::of_core(
        Pending::of_core(handle, <S::Run as StartCallRunTypes>::decode_child),
        run,
    )
}

// ---------------------------------------------------------------------------------------------------------------------
// Publish, sleep, stop_steps, record, now, new_id, patch_applies, segments
// ---------------------------------------------------------------------------------------------------------------------

/// Publishes a value of the run. A value that does not encode, or one over the stored value limit, is a defect of the
/// body (the core refuses it as an invalid call).
pub(crate) async fn publish<V: Value>(inner: &DurableInner, value: PublishedValue<V>, current: V) {
    let call = CallName::Publish;
    let plain = match json_bytes_of(&current) {
        Ok(plain) => plain,
        Err(cause) => {
            inner.defect_unless_unwinding(crate::PerennialDefect {
                subject: format!("{call:?}"),
                cause: format!("the value does not encode: {cause}"),
            });
            return;
        }
    };
    let _published = inner
        .answer_unless_unwinding(
            call,
            inner.handle.publish(value.name().to_owned(), plain).await,
        )
        .await;
}

/// The timer of `bound`. A bound that the wire does not hold is a defect of the body.
fn timer_of(inner: &DurableInner, call: CallName, bound: Bound) -> GraphTimerTarget {
    match checked_timer_of(call, bound) {
        Ok(target) => target,
        Err(invalid) => inner.refused(call, invalid),
    }
}

/// The longest length that the wire carries: 285 years.
const LONGEST_LENGTH: Duration = Duration::from_micros(JSON_INTEGER_MAXIMUM.unsigned_abs());

/// `bound`, or the longest bound that the wire carries when `bound` is past it. A wait and a sleep have no maximum, so
/// `Duration::MAX`, and an instant after the year 2255, wait until that one. Pure.
fn at_most_the_longest(bound: Bound) -> Bound {
    match bound {
        Bound::After(length) => Bound::After(length.min(LONGEST_LENGTH)),
        Bound::At(instant) => Bound::At(match instant_of_micros(JSON_INTEGER_MAXIMUM) {
            Ok(latest) => instant.min(latest),
            // The wire refuses `instant` then, with its own cause.
            Err(_not_an_instant) => instant,
        }),
    }
}

/// The timer of `bound`, or the refusal of a bound that the wire does not hold: a part below one microsecond, or an
/// instant before 1970. Pure.
fn checked_timer_of(call: CallName, bound: Bound) -> Result<GraphTimerTarget, InvalidCall> {
    let target = match crate::wire::wire_bound(call, "until", at_most_the_longest(bound))? {
        Bound::After(duration) => GraphTimerTarget::AfterDuration {
            duration_micros: crate::link::narrowed::<u128, i64>("until", duration.as_micros()),
        },
        Bound::At(instant) => GraphTimerTarget::Until(instant),
    };
    Ok(target)
}

pub(crate) async fn sleep(inner: &DurableInner, until: Bound) {
    let call = CallName::Wait;
    let target = match checked_timer_of(call, until) {
        Ok(target) => target,
        Err(invalid) => {
            inner.defect_unless_unwinding(defect_of_invalid(call, &invalid));
            return;
        }
    };
    let _slept = inner
        .answer_unless_unwinding(
            call,
            inner.handle.sleep(DurableSleepRequest { target }).await,
        )
        .await;
}

pub(crate) async fn stop_steps(inner: &DurableInner, handles: Vec<DurableHandle>) {
    let _stopped = inner
        .answer_unless_unwinding(CallName::CancelRun, inner.handle.stop_steps(handles).await)
        .await;
}

/// What the compute function of `record` gave: its encoded value, or the panic or the encode failure that ends the run.
fn computed_of<V: Value>(compute: impl FnOnce() -> V + Send) -> RecordComputed {
    let raised = |error_type: &str, message: &str| RecordComputed::Raised {
        error_type: BoundedText::new(error_type),
        message: BoundedText::new(message),
    };
    match std::panic::catch_unwind(AssertUnwindSafe(compute)) {
        Ok(value) => match json_bytes_of(&value) {
            Ok(bytes) => RecordComputed::Value(bytes),
            Err(cause) => raised("EncodeFailure", &cause),
        },
        Err(payload) => match crate::panics::defect_of_payload(payload.as_ref()) {
            Some(defect) => raised(&defect.error_type, &defect.message),
            None => raised("panic", &crate::panics::payload_text(payload.as_ref())),
        },
    }
}

/// Records the value of `compute` once; a replay gives the recorded value. A compute that panics, and a value that does
/// not encode, quarantine the run with the code raised in the recorded function.
pub(crate) async fn record<V: Value>(
    inner: &DurableInner,
    compute: impl FnOnce() -> V + Send,
) -> Result<V, InvalidCall<RecordedValueInvalid>> {
    let call = CallName::Start;
    let begun = inner.answer(call, inner.handle.record_begin().await).await;
    let outcome = match begun {
        RecordBegun::Recorded(outcome) => outcome,
        RecordBegun::ComputeNow(slot) => {
            let computed = computed_of(compute);
            inner
                .answer(call, inner.handle.record_finish(slot, computed).await)
                .await
        }
    };
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => {
            inner.reading(|| match value_of_json::<V>(&bytes) {
                Ok(value) => Ok(value),
                Err(cause) => crate::link::unreadable_record(
                    UnreadableRecord::RecordedValue,
                    std::any::type_name::<V>(),
                    format!("the recorded value does not decode: {cause}"),
                ),
            })
        }
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            ..
        } if error_code == "VALUE_TOO_LARGE_TO_RECORD" => Err(InvalidCall {
            code: RecordedValueInvalid::ValueTooLarge,
            field: "compute".to_owned(),
            subject: subject_none(call),
            detail: error_message.unwrap_or(error_code),
        }),
        other @ (DurableStepOutcome::Failed { .. }
        | DurableStepOutcome::Cancelled { .. }
        | DurableStepOutcome::KeptRunning { .. }) => crate::link::defect(
            "record".to_owned(),
            format!("the core gave the recorded value the outcome {other:?}"),
        ),
    }
}

pub(crate) async fn now(inner: &DurableInner) -> DateTime<Utc> {
    inner
        .answer(CallName::DatabaseTime, inner.handle.now().await)
        .await
}

pub(crate) async fn new_id(inner: &DurableInner) -> Uuid {
    inner
        .answer(CallName::Start, inner.handle.new_id().await)
        .await
}

pub(crate) async fn patch_applies(inner: &DurableInner, patch_name: &str) -> bool {
    inner
        .answer(
            CallName::Start,
            inner.handle.patch_applies(patch_name.to_owned()).await,
        )
        .await
}

pub(crate) fn segment_steps_left(inner: &DurableInner) -> u32 {
    match inner.handle.segment_steps_left() {
        Ok(left) => left,
        Err(error) => crate::link::defect("segment_steps_left".to_owned(), error.to_string()),
    }
}

pub(crate) fn new_segment<In: Value>(
    inner: &DurableInner,
    target_workflow: &'static str,
    target_version: u16,
    input: &In,
) -> Result<NewSegment, NewSegmentReason> {
    let call = CallName::Start;
    if target_workflow != inner.workflow_name {
        inner.refused_as(crate::PerennialDefect {
            subject: "new_segment".to_owned(),
            cause: format!(
                "the target workflow `{target_workflow}` differs from `{}`",
                inner.workflow_name
            ),
        });
    }
    let Ok(version) = i16::try_from(target_version) else {
        inner.refused_as(crate::PerennialDefect {
            subject: "new_segment".to_owned(),
            cause: format!("the target version {target_version} is above 32,767"),
        })
    };
    // The input of an end hook can be carried too.
    let carry = match record_text_of(input) {
        Ok(text) => text.into_bytes(),
        Err(cause) => inner.refused_as(crate::PerennialDefect {
            subject: "new_segment".to_owned(),
            cause: format!("the carried input does not encode: {cause}"),
        }),
    };
    match inner
        .handle
        .new_segment_of(target_workflow, carry, Some(version))
    {
        Ok(DurableBodyResult::NewSegment {
            carry_bytes,
            target_version,
        }) => Ok(NewSegment::of_parts(carry_bytes, target_version)),
        Ok(other) => crate::link::defect(
            "new_segment".to_owned(),
            format!("the core gave new_segment the body result {other:?}"),
        ),
        Err(DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps {
            open_steps,
        })) => Err(NewSegmentReason::NewSegmentWithOpenSteps(
            NewSegmentWithOpenSteps {
                open_steps: crate::link::narrowed::<_, u32>("new_segment", open_steps),
                subject: subject_none(call),
                detail: format!("{open_steps} open step(s) remain in the current segment"),
            },
        )),
        Err(DurableBodyError::NewSegment(
            too_large @ (NewSegmentError::CarryValueTooLarge { .. }
            | NewSegmentError::CarryValueAboveStoredMaximum),
        )) => Err(NewSegmentReason::InvalidCall(InvalidCall {
            code: RecordedValueInvalid::ValueTooLarge,
            field: "input".to_owned(),
            subject: subject_none(call),
            detail: too_large.to_string(),
        })),
        Err(other) => crate::link::defect("new_segment".to_owned(), other.to_string()),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The types of a child run, for decoding its end
// ---------------------------------------------------------------------------------------------------------------------

/// A run ref whose value, declared error and child end reasons are known types, so that the end of a child step of it
/// decodes. Every ref of a start call has them; the trait is blanket-implemented and unnameable outside the crate.
pub trait StartCallRunTypes: RunRef {
    /// The end of a child step as the core gave it, read as the outcome of this run's kind.
    fn decode_child(outcome: DurableStepOutcome) -> ChildOutcome<Self>;
}

impl<R: RunRef> StartCallRunTypes for R
where
    R::Output: Value,
    R::Error: PerennialError,
    R::ChildEndReason: EndReasonWire,
{
    fn decode_child(outcome: DurableStepOutcome) -> ChildOutcome<R> {
        decode_step_end::<R::Output, R::Error, R::ChildEndReason>(outcome)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Waits
// ---------------------------------------------------------------------------------------------------------------------

/// The wire form of the arrival of a signal or of the end request.
///
/// Errors: `InvalidCall` for a signal name or a match key that the wire cannot carry.
pub(crate) fn signal_arrival_wire_of(
    call: CallName,
    kind: &SignalKind,
) -> Result<SignalArrivalWire, InvalidCall> {
    match kind {
        SignalKind::Signal { name, match_key } => Ok(SignalArrivalWire::Declared {
            name: crate::wire::text(call, "signal", name)?,
            match_key: crate::wire::match_key_wire(call, match_key.as_deref())?,
        }),
        SignalKind::EndRequest => Ok(SignalArrivalWire::EndRequest {}),
    }
}

pub(crate) fn pending_handle_wire<A>(pending: &Pending<A>) -> WaitMemberWire {
    WaitMemberWire::Step {
        handle: HandleWire::from(pending.core_handle()),
    }
}

fn timer_wire(target: GraphTimerTarget) -> TimerWire {
    match target {
        GraphTimerTarget::AfterDuration { duration_micros } => TimerWire::AfterDuration {
            duration_micros: SignedMicros(duration_micros),
        },
        GraphTimerTarget::Until(instant) => TimerWire::Until { instant },
    }
}

pub(crate) async fn run_wait_first(
    inner: &DurableInner,
    members: Vec<WaitMemberWire>,
    until: Bound,
    others: OtherMembers,
) -> WaitFirstAnswer {
    let call = CallName::Wait;
    let wire = WaitFirstCall {
        members: EngineList(members),
        until: WaitUntilWire::Bound {
            target: timer_wire(timer_of(inner, call, until)),
        },
        others: others.into(),
    };
    let answer = match inner
        .dispatch_named(call, WireContextCall::WaitFirst(wire))
        .await
    {
        Ok(answer) => answer,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    let answer = wait_first_answer(call, answer);
    if let WaitFirstAnswer::EndRequested { requested, .. } = &answer {
        inner.record_end_run_cancelled(requested.end_run_cancelled());
    }
    answer
}

pub(crate) async fn run_wait_all(
    inner: &DurableInner,
    members: Vec<WaitMemberWire>,
    early: Vec<SignalArrivalWire>,
    until: Option<Bound>,
) -> WaitAllAnswer {
    let call = CallName::Wait;
    let until = match until {
        None => WaitUntilWire::NoTimeBound {},
        Some(bound) => WaitUntilWire::Bound {
            target: timer_wire(timer_of(inner, call, bound)),
        },
    };
    let wire = WaitAllCall {
        members: EngineList(members),
        early: EngineList(early),
        until,
    };
    let answer = match inner
        .dispatch_named(call, WireContextCall::WaitAll(wire))
        .await
    {
        Ok(answer) => answer,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    let answer = wait_all_answer(call, answer);
    if let WaitAllAnswer::EarlyEndRequest { requested, .. } = &answer {
        inner.record_end_run_cancelled(requested.end_run_cancelled());
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_codec::register_error;

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "code", content = "data")]
    enum Declined {
        #[serde(rename = "CARD_DECLINED")]
        CardDeclined { reason: String },
    }

    impl PerennialError for Declined {
        const CODES: &'static [&'static str] = &["CARD_DECLINED"];
        fn code(&self) -> &'static str {
            "CARD_DECLINED"
        }
    }

    /// A declared error whose data holds integers that a `serde_json::Value` cannot keep without the
    /// `arbitrary_precision` feature (wider than 64 bits).
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "code", content = "data")]
    enum WideLimit {
        #[serde(rename = "LIMIT_EXCEEDED")]
        LimitExceeded { total: u128, floor: i128 },
    }

    impl PerennialError for WideLimit {
        const CODES: &'static [&'static str] = &["LIMIT_EXCEEDED"];
        fn code(&self) -> &'static str {
            "LIMIT_EXCEEDED"
        }
    }

    #[test]
    fn a_published_value_over_the_maximum_is_an_invalid_call_with_the_code_value_too_large() {
        let refused = InvalidDurableCall::PublishedValueTooLarge {
            actual: 9,
            limit: 4,
        };
        let invalid = invalid_from_durable(CallName::Publish, &refused);
        assert_eq!(invalid.code, InvalidCallCode::ValueTooLarge);
        assert_eq!(invalid.field, "value");
        assert_eq!(invalid.subject.call, CallName::Publish);
        assert!(
            invalid.detail.contains('9') && invalid.detail.contains('4'),
            "{}",
            invalid.detail
        );
    }

    #[test]
    fn a_defect_of_a_refused_body_call_names_the_call_and_its_code_as_python() {
        let refused = InvalidDurableCall::PublishedValueTooLarge {
            actual: 9,
            limit: 4,
        };
        let invalid = invalid_from_durable(CallName::Publish, &refused);
        let caught = std::panic::catch_unwind(|| defect_on_invalid(CallName::Publish, invalid));
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert_eq!(defect.subject, "ctx.PUBLISH");
        assert_eq!(
            defect.cause,
            "VALUE_TOO_LARGE (value): VALUE_TOO_LARGE_TO_PUBLISH: the published value of 9 bytes is above \
             the limit of 4 bytes"
        );
    }

    #[test]
    fn a_wait_past_the_longest_bound_of_the_wire_waits_until_that_bound() {
        let timer = |bound| checked_timer_of(CallName::Wait, bound).expect("a timer");
        match timer(Bound::After(Duration::MAX)) {
            GraphTimerTarget::AfterDuration { duration_micros } => {
                assert_eq!(duration_micros, JSON_INTEGER_MAXIMUM);
            }
            other => panic!("a length gives a length: {other:?}"),
        }
        match timer(Bound::At(DateTime::<Utc>::MAX_UTC)) {
            GraphTimerTarget::Until(instant) => {
                assert_eq!(instant.timestamp_micros(), JSON_INTEGER_MAXIMUM);
            }
            other => panic!("an instant gives an instant: {other:?}"),
        }
    }

    #[test]
    fn a_wait_within_the_bounds_of_the_wire_keeps_its_bound() {
        let timer = |bound| checked_timer_of(CallName::Wait, bound).expect("a timer");
        match timer(Bound::After(Duration::from_secs(3_600))) {
            GraphTimerTarget::AfterDuration { duration_micros } => {
                assert_eq!(duration_micros, 3_600_000_000);
            }
            other => panic!("a length gives a length: {other:?}"),
        }
        match timer(Bound::At(at())) {
            GraphTimerTarget::Until(instant) => assert_eq!(instant, at()),
            other => panic!("an instant gives an instant: {other:?}"),
        }
    }

    fn at() -> DateTime<Utc> {
        "2026-12-17T10:00:00Z".parse().expect("an instant")
    }

    fn failed(code: &str, data: Option<Vec<u8>>) -> DurableStepOutcome {
        DurableStepOutcome::Failed {
            error_code: code.to_owned(),
            error_message: Some("boom".to_owned()),
            error_data: data,
            ended_at: Some(at()),
            deadline_cause: None,
        }
    }

    /// The unreadable record that `attempt` ends the wake-up with.
    fn unreadable_of(
        attempt: impl FnOnce() + std::panic::UnwindSafe,
    ) -> crate::panics::UnreadableRecordDefect {
        std::panic::catch_unwind(attempt)
            .expect_err("the record does not read")
            .downcast_ref::<crate::panics::UnreadableRecordDefect>()
            .expect("the payload is an unreadable record")
            .clone()
    }

    #[test]
    fn a_returned_failed_outcome_end_with_no_message_is_an_unreadable_record() {
        let envelope = br#"{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcome","code":"UNHANDLED_EXCEPTION","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#.to_vec();
        let ended = DurableStepOutcome::Failed {
            error_code: "FAILED_OUTCOME_RETURNED".to_owned(),
            error_message: None,
            error_data: Some(envelope),
            ended_at: Some(at()),
            deadline_cause: None,
        };
        let unreadable = unreadable_of(|| {
            let _ = decode_step_end::<u32, Declined, StepEndReason>(ended);
        });
        assert_eq!(unreadable.record, UnreadableRecord::StepOutcome);
        assert!(
            unreadable.cause.contains("FAILED_OUTCOME_RETURNED message"),
            "{unreadable:?}"
        );
    }

    type Ended = Result<u32, StepError<Declined, StepEndReason>>;

    #[test]
    fn a_succeeded_step_decodes_its_value() {
        let ended: Ended = decode_step_end(DurableStepOutcome::Succeeded(b"7".to_vec()));
        assert_eq!(ended.expect("completed"), 7);
    }

    #[test]
    fn a_declared_error_decodes_as_the_error_of_the_step() {
        register_error::<Declined>();
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        let data = serde_json::to_vec(&error).expect("writes");
        match decode_step_end::<u32, Declined, StepEndReason>(failed("CARD_DECLINED", Some(data))) {
            Err(StepError::Failed(found)) => assert_eq!(found, error),
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_declared_error_with_integers_wider_than_64_bits_decodes_with_every_digit() {
        register_error::<WideLimit>();
        // The texts of the shared vectors `u128_max` and `i128_below_i64` of `core/tests/fixtures/stored_forms`.
        let text = r#"{"code":"LIMIT_EXCEEDED","data":{"total":340282366920938463463374607431768211455,"floor":-9223372036854775809}}"#;
        match decode_step_end::<u32, WideLimit, StepEndReason>(failed(
            "LIMIT_EXCEEDED",
            Some(text.as_bytes().to_vec()),
        )) {
            Err(StepError::Failed(found)) => assert_eq!(
                found,
                WideLimit::LimitExceeded {
                    total: u128::MAX,
                    floor: -9_223_372_036_854_775_809,
                }
            ),
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_system_failure_keeps_its_cause_message_and_time() {
        register_error::<Declined>();
        match decode_step_end::<u32, Declined, StepEndReason>(failed("TASK_TIMEOUT", None)) {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::BuiltInFailure(found),
            })) => {
                assert_eq!(found.detail.as_deref(), Some("boom"));
                assert_eq!(found.ended_at, at());
            }
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_system_failure_with_no_message_keeps_no_detail() {
        register_error::<Declined>();
        let outcome = DurableStepOutcome::Failed {
            error_code: "TASK_TIMEOUT".to_owned(),
            error_message: None,
            error_data: None,
            ended_at: Some(at()),
            deadline_cause: None,
        };
        match decode_step_end::<u32, Declined, StepEndReason>(outcome) {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::BuiltInFailure(found),
            })) => assert_eq!(found.detail, None),
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_step_decodes_as_cancelled() {
        let cancelled = DurableStepOutcome::Cancelled {
            ended_at: Some(at()),
            cancel_cause: Some(perennial_core::catalog::CancelCause::CancelledByWorkflowEnding),
            deadline_cause: None,
        };
        match decode_step_end::<u32, Declined, StepEndReason>(cancelled) {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::Cancelled(_),
            })) => {}
            other => panic!("another end: {other:?}"),
        }
    }

    /// Another version of the code declared the error, or its code left the catalog.
    #[test]
    fn a_code_that_the_step_does_not_declare_any_more_is_an_unreadable_record_that_names_the_code()
    {
        register_error::<Declined>();
        let data = br#"{"code":"CARD_EXPIRED","data":{"year":2025}}"#.to_vec();
        for data in [None, Some(data)] {
            let unreadable = unreadable_of(|| {
                let _ =
                    decode_step_end::<u32, Declined, StepEndReason>(failed("CARD_EXPIRED", data));
            });
            assert_eq!(unreadable.record, UnreadableRecord::StepOutcome);
            assert!(unreadable.cause.contains("CARD_EXPIRED"), "{unreadable:?}");
        }
    }

    #[test]
    fn an_end_join_that_did_not_hold_with_no_detail_is_an_unreadable_record() {
        let unreadable = unreadable_of(|| {
            let _ = decode_step_end::<u32, Declined, GraphChildEndReason>(failed(
                "END_JOIN_NOT_MET",
                None,
            ));
        });
        assert!(
            unreadable.cause.contains("END_JOIN_NOT_MET detail"),
            "{unreadable:?}"
        );
    }

    #[test]
    fn a_child_graph_that_did_not_meet_its_end_join_decodes_with_its_nodes() {
        let data = serde_json::to_vec(
            &serde_json::json!({ "not_completed_node_ids": ["a", "b"], "total_not_completed": 2 }),
        )
        .expect("writes");
        match decode_step_end::<u32, Declined, GraphChildEndReason>(failed(
            "END_JOIN_NOT_MET",
            Some(data),
        )) {
            Err(StepError::NotCompleted(NotCompleted {
                reason: GraphChildEndReason::EndJoinNotMet(found),
            })) => {
                assert_eq!(found.not_completed, vec!["a".to_owned(), "b".to_owned()]);
                assert_eq!(found.total, 2);
            }
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_guard_quarantine_raises_the_durable_context_defect_not_a_pending_body() {
        let error = perennial_core::host::CallWhileAnotherRuns.body_error();
        match body_call_action(CallName::DatabaseTime, error) {
            BodyCallAction::Defect { subject, cause } => {
                assert_eq!(subject, "durable context");
                assert_eq!(
                    cause,
                    "a durable context call was made while another context call runs"
                );
            }
            other => panic!("a guard quarantine is not a suspend: {other:?}"),
        }
    }

    #[test]
    fn a_quarantine_of_the_run_raises_a_defect_that_names_the_call_the_reason_and_the_facts() {
        let full = QuarantineDetail::SegmentFull {
            step_seq: 1_001,
            segment: 2,
            step_limit: 1_000,
        };
        let raised = QuarantineDetail::code_raised(CodePlace::RecordedFunction, "panic: no rate");
        let expected = [
            (
                CallName::Wait,
                full,
                "ctx.WAIT",
                "the run is quarantined (SEGMENT_FULL): step 1001: segment 2 reached its step limit of 1000",
            ),
            (
                CallName::Start,
                raised,
                "ctx.START",
                "the run is quarantined (WORKFLOW_CODE_RAISED): the compute function of a recorded value raised: panic: no rate",
            ),
        ];
        for (call, detail, subject_wanted, cause_wanted) in expected {
            match body_call_action(call, DurableBodyError::Quarantine(detail)) {
                BodyCallAction::Defect { subject, cause } => {
                    assert_eq!(subject, subject_wanted);
                    assert_eq!(cause, cause_wanted);
                }
                other => panic!("a quarantine is a defect in the body: {other:?}"),
            }
        }
    }

    #[test]
    fn a_workflow_failed_body_call_raises_the_call_defect() {
        let error = DurableBodyError::WorkflowFailed {
            error_code: "CARD_DECLINED".to_owned(),
            error_message: Some("no funds".to_owned()),
            error_data: None,
        };
        match body_call_action(CallName::Wait, error) {
            BodyCallAction::Defect { subject, cause } => {
                assert_eq!(subject, "ctx.WAIT");
                assert_eq!(
                    cause,
                    "the workflow failed (CARD_DECLINED): durable workflow failed with CARD_DECLINED"
                );
            }
            other => panic!("a workflow failure is not a suspend: {other:?}"),
        }
    }

    #[test]
    fn a_swallowed_suspend_quarantine_keeps_the_suspend_action() {
        let error = DurableBodyError::Quarantine(QuarantineDetail::DurableSuspendSwallowed {
            suspended_step: 1,
            next_call: perennial_core::host::NextCall::BodyReturned,
        });
        match body_call_action(CallName::Wait, error) {
            BodyCallAction::Suspend => {}
            other => panic!("a swallowed suspend stays a suspend: {other:?}"),
        }
    }

    #[test]
    fn step_call_moves_encoded_input_and_single_chunk_batches_move_without_copy() {
        let payload = "x".repeat(65_536);
        let call = StepCall::<String, (), crate::NoError>::new("step.move", payload);
        let orig_ptr = call
            .encoded_input()
            .as_ref()
            .expect("encoded")
            .get()
            .as_ptr() as usize;
        let (_name, encoded, _opts) = call.into_parts();
        let moved = into_plain_input(encoded).expect("moved bytes");
        assert_eq!(moved.as_ptr() as usize, orig_ptr);

        let make_item = |n: u8| DurableTaskBatchItem {
            plain_input: vec![n].into(),
            priority_override: None,
            limit_key_json: None,
            end_hooks: Vec::new(),
            deadline: None,
        };
        let single_items: Vec<_> = (0..10).map(make_item).collect();
        let vec_ptr = single_items.as_ptr() as usize;
        let single_batches = take_step_batches(
            single_items,
            "step.move".to_owned(),
            CallCandidates::NotDeclared,
            100,
        );
        assert_eq!(single_batches.len(), 1);
        assert_eq!(single_batches[0].items_after, 0);
        assert_eq!(single_batches[0].items.as_ptr() as usize, vec_ptr);

        let multi_items: Vec<_> = (0..5).map(make_item).collect();
        let multi_batches = take_step_batches(
            multi_items,
            "step.move".to_owned(),
            CallCandidates::NotDeclared,
            2,
        );
        assert_eq!(multi_batches.len(), 3);
        assert_eq!(
            multi_batches
                .iter()
                .map(|b| (b.items.len(), b.items_after))
                .collect::<Vec<_>>(),
            vec![(2, 3), (2, 1), (1, 0)]
        );
    }
}
