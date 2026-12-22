//! The durable workflow context over `horsies_core::host::DurableContextHandle`: the shared state of the async and the
//! blocking context, the decoding of step ends, and the recorded calls that need no reply type.
//!
//! One implementation serves `WorkflowContext` (`SuspendMode::AsyncPending`) and the blocking context
//! (`SuspendMode::BlockingUnwind`), so both write the same journal and map refusals the same way. A call that the
//! API gives no failure (`run_step`, `sleep`, `now`, ...) treats a call the core refuses as a defect of the body: it
//! panics with a [`HorsiesDefect`](crate::HorsiesDefect) that names the call.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use horsies_core::definitions::{EndHookDeadline, HookTargetSpec};
use horsies_core::host::{
    ChildAtParentEnd as CoreChildAtParentEnd, ContextAnswer, ContextReply,
    DatabaseStepCall as CoreDatabaseStepCall, DatabaseStepConfig, DurableBodyError,
    DurableBodyResult, DurableChildRequest, DurableContextHandle, DurableHandle,
    DurableSleepRequest, DurableStepOutcome, DurableTaskRequest, GraphTimerTarget,
    InlineStepCall as CoreInlineStepCall, InlineStepConfig, InvalidDurableCall, NewSegmentError,
    QuarantineDetail, RecordBegun, RecordComputed, UnreadableRecord,
};
use horsies_core::host::{WaitAllAnswer, WaitFirstAnswer};
use horsies_core::operations::wire::context::calls::WireContextCall;
use horsies_core::operations::wire::context::members::TimerWire;
use horsies_core::operations::wire::context::members::{HandleWire, MatchKeyWire};
use horsies_core::operations::wire::context::request_members::{
    RetryWire, SignalArrivalWire, WaitMemberWire, WaitUntilWire,
};
use horsies_core::operations::wire::context::requests::{WaitAllCall, WaitFirstCall};
use horsies_core::operations::wire::context::scalars::EngineList;
use horsies_core::operations::wire::context::scalars::SignedMicros;
use horsies_core::operations::wire::context::scalars::TextSlot;
use horsies_core::values::ValueCodec as CoreValueCodec;
use uuid::Uuid;

use crate::code_sets::*;
use crate::context::{
    ChildAtParentEnd, ChildPending, NewSegment, Pending, StepEndHookInput, WaitMemberKind,
};
use crate::definitions::{
    DatabaseStepCall, EndHook, HorsiesError, InlineStepCall, PublishedValue, TaskCall, Value,
};
use crate::error_codec::{EndReasonWire, EndWire};
use crate::outcomes::{NotCompleted, StepError};
use crate::reasons::*;
use crate::registry::{Bound, CallSpecs, EndHookTargetData, RunLimitData, ScopeData};
use crate::runs::{ChildOutcome, Origin, RunRef};

/// How a durable body yields control when the core seals or suspends its context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SuspendMode {
    /// An `async fn` body stays pending, so the wake-up host sees a sealed and idle context.
    AsyncPending,
    /// A blocking body unwinds with the suspend token.
    BlockingUnwind,
}

/// The state that the async context and the blocking context share.
pub struct DurableInner {
    pub(crate) handle: DurableContextHandle,
    pub(crate) specs: Arc<CallSpecs>,
    pub(crate) codec: Arc<dyn CoreValueCodec>,
    pub(crate) origin: Origin,
    pub(crate) root_origin: Origin,
    pub(crate) workflow_name: &'static str,
    pub(crate) suspend_mode: SuspendMode,
    pub(crate) end_run_cancelled:
        Arc<std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>>,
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
        handle: DurableContextHandle,
        specs: Arc<CallSpecs>,
        codec: Arc<dyn CoreValueCodec>,
        workflow_name: &'static str,
        suspend_mode: SuspendMode,
    ) -> DurableInner {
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

    pub(crate) fn record_end_run_cancelled(&self, token: horsies_core::host::EndRunCancelled) {
        let mut slot = self
            .end_run_cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(token);
    }

    /// Suspends the body according to its mode. Never returns.
    pub(crate) async fn suspend_now(&self) -> ! {
        match self.suspend_mode {
            SuspendMode::AsyncPending => {
                std::future::pending::<()>().await;
                unreachable!("a pending future never resolves")
            }
            SuspendMode::BlockingUnwind => {
                std::panic::resume_unwind(Box::new(horsies_core::host::DurableSuspendToken))
            }
        }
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
        wire: horsies_core::operations::wire::context::requests::SignalOrStartCall,
    ) -> Result<
        (
            horsies_core::host::RecordedSignalOrStart,
            Option<horsies_core::operations::wire::families::sends::values::RetentionWire>,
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
                std::panic::resume_unwind(Box::new(crate::HorsiesDefect { subject, cause }))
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
/// holds the `Broker` error) and a swallowed-suspend quarantine have a seal that ends a pending body. A latch
/// quarantine and a client-closed quarantine have no seal: they raise the durable-context defect as the wire
/// clients do. A `WorkflowFailed` error has no seal either: it raises the defect of the call, as Python does.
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
        DurableBodyError::Quarantine(detail) => BodyCallAction::Defect {
            subject: "durable context".to_owned(),
            cause: quarantine_defect_cause(&detail),
        },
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

/// The defect cause of a guard quarantine: the wire defect text of the durable context. Pure.
fn quarantine_defect_cause(detail: &QuarantineDetail) -> String {
    match detail {
        QuarantineDetail::WorkflowCodeRaised { message, .. } => message.as_str().to_owned(),
        other => format!("{other:?}"),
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
        field: coded.field.text(horsies_core::client::ClientFamily::Rust),
        subject: subject_none(call),
        detail,
    }
}

/// A refused call of a method that the API gives no failure is a defect of the body. The subject and the cause
/// have the Python text: `ctx.PUBLISH` and `VALUE_TOO_LARGE (value): <detail>`.
pub(crate) fn defect_on_invalid(call: CallName, invalid: InvalidCall) -> ! {
    crate::link::defect(
        format!("ctx.{}", call.wire_text()),
        format!(
            "{} ({}): {}",
            invalid.code.text(),
            invalid.field,
            invalid.detail
        ),
    )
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

#[derive(serde::Deserialize)]
struct EndJoinNotMetData {
    not_completed_node_ids: Vec<String>,
    total_not_completed: usize,
}

/// The wire form of a failed durable end that no declared error took.
fn end_wire_of_failed(
    subject: &str,
    error_code: &str,
    error_message: Option<String>,
    error_data: Option<&[u8]>,
    ended_at: Option<DateTime<Utc>>,
    deadline_cause: Option<horsies_core::catalog::DeadlineCause>,
) -> EndWire {
    if error_code == "END_JOIN_NOT_MET" {
        let detail =
            error_data.and_then(|bytes| serde_json::from_slice::<EndJoinNotMetData>(bytes).ok());
        let (not_completed, total) = match detail {
            Some(detail) => (
                detail.not_completed_node_ids,
                crate::link::narrowed::<usize, u32>(subject, detail.total_not_completed),
            ),
            None => (Vec::new(), 0),
        };
        return EndWire::EndJoinNotMet {
            not_completed,
            total,
            ended_at: need_ended_at(subject, ended_at),
        };
    }
    if let Some(cause) = deadline_cause {
        return EndWire::DeadlinePassed {
            cause: crate::mirror::deadline_cause_of_core(cause),
            ended_at: need_ended_at(subject, ended_at),
        };
    }
    if let Some(cause) = crate::error_codec::cancel_cause_from_str(error_code) {
        return EndWire::Cancelled {
            cause,
            ended_at: need_ended_at(subject, ended_at),
        };
    }
    if error_code == "FAILED_OUTCOME_RETURNED" {
        let Some(error_data) = error_data else {
            crate::link::defect(
                subject.to_owned(),
                "a FAILED_OUTCOME_RETURNED end holds no cause envelope".to_owned(),
            );
        };
        let cause = match crate::error_codec::returned_outcome_from_bytes(error_data) {
            Ok(cause) => cause,
            Err(cause) => crate::link::defect(
                subject.to_owned(),
                format!("the returned failed outcome has no valid cause envelope: {cause}"),
            ),
        };
        let Some(detail) = error_message else {
            crate::link::defect(
                subject.to_owned(),
                "a FAILED_OUTCOME_RETURNED end holds no message".to_owned(),
            );
        };
        return EndWire::FailedOutcomeReturned {
            cause,
            detail,
            ended_at: need_ended_at(subject, ended_at),
        };
    }
    match crate::error_codec::failure_cause_from_str(error_code) {
        Some(cause) => EndWire::SystemFailure {
            cause,
            detail: error_message,
            ended_at: need_ended_at(subject, ended_at),
        },
        None => crate::link::defect(
            subject.to_owned(),
            format!(
                "the core ended a step with the code `{error_code}`, which API v10 does not list"
            ),
        ),
    }
}

/// `Result<T, StepError<E, N>>` of the end of a step or a child, as the core gave it. `N` is the reason set of the
/// call: a step, a durable child or a graph child.
pub(crate) fn decode_step_end<T: Value, E: HorsiesError, N: EndReasonWire>(
    outcome: DurableStepOutcome,
) -> Result<T, StepError<E, N>> {
    const SUBJECT: &str = "step outcome";
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match serde_json::from_slice::<T>(&bytes) {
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
                .map(serde_json::from_slice::<Box<serde_json::value::RawValue>>)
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
            let wire = end_wire_of_failed(
                SUBJECT,
                &error_code,
                error_message,
                error_data.as_deref(),
                ended_at,
                deadline_cause,
            );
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
        DurableStepOutcome::Released { child, released_at } => {
            let wire = EndWire::ChildStepReleased {
                child: crate::runs::WorkflowRunId::of_core(
                    horsies_core::refusal::WorkflowRunId::new(child),
                ),
                released_at,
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
fn limit_key_json_of(
    call: CallName,
    limit: Option<&RunLimitData>,
    input: &dyn std::any::Any,
) -> Result<Option<horsies_core::host::CanonicalKeyText>, InvalidCall> {
    match limit.map(|limit| &limit.scope) {
        None | Some(ScopeData::WholeLimit | ScopeData::CreatingRun) => Ok(None),
        Some(ScopeData::InputField { key, .. }) => {
            let raw = crate::wire::limit_key_json_of(call, key, input)?;
            horsies_core::host::canonical_key_text(&raw)
                .map(Some)
                .map_err(|refused| {
                    crate::wire::invalid_call(
                        call,
                        InvalidCallCode::InputRefused,
                        "input",
                        refused.to_string(),
                    )
                })
        }
    }
}

fn retry_of_stored(
    options: Option<&String>,
) -> horsies_core::operations::wire::context::request_members::RetryWire {
    match options.map(|options| TextSlot::new(options.clone())) {
        Some(Ok(slot)) => RetryWire::ByTaskOptions { options: slot },
        Some(Err(_)) | None => RetryWire::NoRetry {},
    }
}

fn build_task_step_request<In: Value, T, E>(
    inner: &DurableInner,
    call: &TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<DurableTaskRequest, InvalidCall> {
    let name = CallName::Send;
    let options = call.options();
    if options.delay.is_some() || options.queue.is_some() || options.retention.is_some() {
        return Err(crate::wire::invalid_call(
            name,
            InvalidCallCode::InputRefused,
            "call",
            "a delay, a queue and a retention are refused on a workflow step",
        ));
    }
    let plain_input = call.encoded_input().clone().map_err(|cause| {
        crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let spec = inner.specs.task(call.task_name());
    let limit_key_json = limit_key_json_of(
        name,
        spec.and_then(|spec| spec.run_limit.as_ref()),
        call.input(),
    )?;
    Ok(DurableTaskRequest {
        task_name: call.task_name().to_owned(),
        plain_input,
        queue_override: None,
        priority_override: options.priority.map(i16::from),
        limit_key_json,
        end_hooks: end_hooks_of(name, hooks)?,
        deadline: options
            .deadline
            .as_ref()
            .map(|deadline| crate::wire::task_send_deadline_of(name, deadline))
            .transpose()?,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Steps and children
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn run_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let request = build_task_step_request(inner, &call, hooks)
        .unwrap_or_else(|invalid| defect_on_invalid(CallName::Send, invalid));
    let outcome = inner
        .answer(CallName::Send, inner.handle.run_step(request).await)
        .await;
    decode_step_end::<T, E, StepEndReason>(outcome)
}

pub(crate) async fn start_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Pending<Result<T, StepError<E>>> {
    let request = build_task_step_request(inner, &call, hooks)
        .unwrap_or_else(|invalid| defect_on_invalid(CallName::Send, invalid));
    let handle = inner
        .answer(CallName::Send, inner.handle.start_step(request).await)
        .await;
    Pending::of_core(handle, decode_step_end::<T, E, StepEndReason>)
}

pub(crate) async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: InlineStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let plain_input = call.encoded_input().clone().unwrap_or_else(|cause| {
        defect_on_invalid(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause),
        )
    });
    let end_hooks =
        end_hooks_of(name, hooks).unwrap_or_else(|invalid| defect_on_invalid(name, invalid));
    let spec = inner.specs.task(call.task_name());
    let config = InlineStepConfig {
        retry: retry_of_stored(spec.and_then(|spec| spec.stored_options.as_ref())).into(),
        attempt_timeout: spec.map(|spec| spec.timeout),
        stored_value_limit: inner.specs.stored_value_limit.of_a_run(),
    };
    let step = CoreInlineStepCall {
        task_name: call.task_name().to_owned(),
        plain_input,
        config,
        end_hooks,
    };
    let outcome = inner
        .answer(name, inner.handle.run_inline_step(step).await)
        .await;
    decode_step_end::<T, E, StepEndReason>(outcome)
}

pub(crate) async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: DatabaseStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let plain_input = call.encoded_input().clone().unwrap_or_else(|cause| {
        defect_on_invalid(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause),
        )
    });
    let end_hooks =
        end_hooks_of(name, hooks).unwrap_or_else(|invalid| defect_on_invalid(name, invalid));
    let spec = inner.specs.database_step(call.task_name());
    let config = DatabaseStepConfig {
        retry: retry_of_stored(spec.and_then(|spec| spec.stored_options.as_ref())).into(),
        step_timeout: spec.map(|spec| spec.timeout),
        stored_value_limit: inner.specs.stored_value_limit.of_a_run(),
    };
    let step = CoreDatabaseStepCall {
        task_name: call.task_name().to_owned(),
        plain_input,
        config,
        end_hooks,
    };
    let outcome = inner
        .answer(name, inner.handle.run_database_step(step).await)
        .await;
    decode_step_end::<T, E, StepEndReason>(outcome)
}

fn build_child_request<S: crate::definitions::StartCall>(
    inner: &DurableInner,
    call: &S,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> Result<DurableChildRequest, InvalidCall> {
    let name = CallName::Start;
    let parts = call.start_parts();
    if parts.options.delay.is_some() || parts.options.retention.is_some() {
        return Err(crate::wire::invalid_call(
            name,
            InvalidCallCode::InputRefused,
            "call",
            "a delay and a retention are refused on a child workflow",
        ));
    }
    let plain_input = parts.encoded_input.clone().map_err(|cause| {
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
    let limit_key_json = limit_key_json_of(name, limit, parts.input)?;
    Ok(DurableChildRequest {
        workflow_name: parts.name.to_owned(),
        version: Some(version),
        plain_input,
        priority_override: parts.options.priority.map(i16::from),
        when_parent_ends: match when_parent_ends {
            ChildAtParentEnd::Cancel => CoreChildAtParentEnd::Cancel,
            ChildAtParentEnd::KeepRunning => CoreChildAtParentEnd::KeepRunning,
        },
        limit_key_json,
        end_hooks: end_hooks_of(name, hooks)?,
        deadline: crate::wire::workflow_start_deadline_of(name, parts.options.deadline)?,
    })
}

pub(crate) async fn run_child<S: crate::definitions::StartCall>(
    inner: &DurableInner,
    call: S,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> crate::runs::ChildOutcome<S::Run>
where
    S::Run: StartCallRunTypes,
{
    let request = build_child_request(inner, &call, ChildAtParentEnd::Cancel, hooks)
        .unwrap_or_else(|invalid| defect_on_invalid(CallName::Start, invalid));
    let outcome = inner
        .answer(CallName::Start, inner.handle.run_child(request).await)
        .await;
    <S::Run as StartCallRunTypes>::decode_child(outcome)
}

pub(crate) async fn start_child<S: crate::definitions::StartCall>(
    inner: &DurableInner,
    call: S,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<Item = EndHook<crate::context::ChildStepEndHookInput<S>>>,
) -> ChildPending<crate::runs::ChildOutcome<S::Run>, S::Run>
where
    S::Run: StartCallRunTypes,
{
    let request = build_child_request(inner, &call, when_parent_ends, hooks)
        .unwrap_or_else(|invalid| defect_on_invalid(CallName::Start, invalid));
    let handle = inner
        .answer(CallName::Start, inner.handle.start_child(request).await)
        .await;
    let child_id = handle.child_workflow_run_id.unwrap_or_else(|| {
        crate::link::defect(
            "ctx.start_child".to_owned(),
            "core fact missing: the child handle names no child workflow run id".to_owned(),
        )
    });
    let run = crate::sealed::StartCallData::run_of(
        &call,
        crate::runs::WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(child_id)),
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
    let plain = match serde_json::to_vec(&current) {
        Ok(plain) => plain,
        Err(cause) => crate::link::defect(
            format!("{call:?}"),
            format!("the value does not encode: {cause}"),
        ),
    };
    inner
        .answer(
            call,
            inner.handle.publish(value.name().to_owned(), plain).await,
        )
        .await;
}

pub(crate) fn timer_of(call: CallName, bound: Bound) -> GraphTimerTarget {
    match crate::wire::wire_bound(call, "until", bound) {
        Ok(Bound::After(duration)) => GraphTimerTarget::AfterDuration {
            duration_micros: crate::link::narrowed::<u128, i64>("until", duration.as_micros()),
        },
        Ok(Bound::At(instant)) => GraphTimerTarget::Until(instant),
        Err(invalid) => defect_on_invalid(call, invalid),
    }
}

pub(crate) async fn sleep(inner: &DurableInner, until: Bound) {
    let call = CallName::Wait;
    let request = DurableSleepRequest {
        target: timer_of(call, until),
    };
    inner.answer(call, inner.handle.sleep(request).await).await;
}

pub(crate) async fn stop_steps(inner: &DurableInner, handles: Vec<DurableHandle>) {
    inner
        .answer(CallName::CancelRun, inner.handle.stop_steps(handles).await)
        .await;
}

fn panic_payload_text(payload: &(dyn std::any::Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "a panic with a payload that is no text".to_owned(),
    }
}

pub(crate) async fn record<V: Value>(
    inner: &DurableInner,
    compute: impl FnOnce() -> V + Send,
) -> Result<V, InvalidCall<RecordedValueInvalid>> {
    let call = CallName::Publish;
    let begun = inner.answer(call, inner.handle.record_begin().await).await;
    let outcome = match begun {
        RecordBegun::Recorded(outcome) => outcome,
        RecordBegun::ComputeNow(slot) => {
            let computed = match std::panic::catch_unwind(AssertUnwindSafe(compute)) {
                Ok(value) => match serde_json::to_vec(&value) {
                    Ok(bytes) => RecordComputed::Value(bytes),
                    Err(cause) => crate::link::defect(
                        format!("{call:?}"),
                        format!("the computed value does not encode: {cause}"),
                    ),
                },
                Err(payload) => match crate::panics::defect_of_payload(payload.as_ref()) {
                    Some(defect) => RecordComputed::Raised {
                        error_type: horsies_core::refusal::BoundedText::new(&defect.error_type),
                        message: horsies_core::refusal::BoundedText::new(&defect.message),
                    },
                    None => RecordComputed::Raised {
                        error_type: horsies_core::refusal::BoundedText::new("panic"),
                        message: horsies_core::refusal::BoundedText::new(&panic_payload_text(
                            payload.as_ref(),
                        )),
                    },
                },
            };
            inner
                .answer(call, inner.handle.record_finish(slot, computed).await)
                .await
        }
    };
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match serde_json::from_slice::<V>(&bytes) {
            Ok(value) => Ok(value),
            Err(cause) => crate::link::defect(
                "record".to_owned(),
                format!("the recorded value does not read as its type: {cause}"),
            ),
        },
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
        other => crate::link::defect(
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
) -> Result<NewSegment, NewSegmentWithOpenSteps> {
    let call = CallName::Start;
    if target_workflow != inner.workflow_name {
        crate::link::defect(
            "new_segment".to_owned(),
            format!(
                "the target workflow `{target_workflow}` differs from `{}`",
                inner.workflow_name
            ),
        );
    }
    let Ok(version) = i16::try_from(target_version) else {
        crate::link::defect(
            "new_segment".to_owned(),
            format!("the target version {target_version} is above 32,767"),
        )
    };
    let carry = match serde_json::to_vec(input) {
        Ok(bytes) => bytes,
        Err(cause) => crate::link::defect(
            "new_segment".to_owned(),
            format!("the carried input does not encode: {cause}"),
        ),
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
        })) => Err(NewSegmentWithOpenSteps {
            open_steps: crate::link::narrowed::<_, u32>("new_segment", open_steps),
            subject: subject_none(call),
            detail: format!("{open_steps} open step(s) remain in the current segment"),
        }),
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
    R::Error: HorsiesError,
    R::ChildEndReason: EndReasonWire,
{
    fn decode_child(outcome: DurableStepOutcome) -> ChildOutcome<R> {
        decode_step_end::<R::Output, R::Error, R::ChildEndReason>(outcome)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Waits
// ---------------------------------------------------------------------------------------------------------------------

fn match_key_wire(call: CallName, key: Option<String>) -> Result<MatchKeyWire, InvalidCall> {
    match key {
        Some(key) => Ok(MatchKeyWire::Key {
            key: crate::wire::text(call, "match_key", &key)?,
        }),
        None => Ok(MatchKeyWire::NoKey {}),
    }
}

/// The wire form of a wait member.
pub(crate) fn wait_member_wire_of(
    call: CallName,
    specs: &CallSpecs,
    kind: &WaitMemberKind,
) -> Result<WaitMemberWire, InvalidCall> {
    match kind {
        WaitMemberKind::Signal { name, match_key } => Ok(WaitMemberWire::Signal {
            arrival: SignalArrivalWire::Declared {
                name: crate::wire::text(call, "signal", name)?,
                match_key: match_key_wire(call, match_key.clone())?,
            },
        }),
        WaitMemberKind::EndRequest => Ok(WaitMemberWire::Signal {
            arrival: SignalArrivalWire::EndRequest {},
        }),
        WaitMemberKind::ChangeEnd { .. }
        | WaitMemberKind::ChangeState { .. }
        | WaitMemberKind::ChangePublished { .. }
        | WaitMemberKind::ChangeReply { .. } => {
            crate::change_waits::change_member_wire_of(specs, call, kind)
        }
    }
}

/// The wire form of the `early` member of `wait_all_or_signal`: a signal or the end request.
pub(crate) fn early_signal_wire_of(
    call: CallName,
    kind: &WaitMemberKind,
) -> Result<SignalArrivalWire, InvalidCall> {
    match kind {
        WaitMemberKind::Signal { name, match_key } => Ok(SignalArrivalWire::Declared {
            name: crate::wire::text(call, "signal", name)?,
            match_key: match_key_wire(call, match_key.clone())?,
        }),
        WaitMemberKind::EndRequest => Ok(SignalArrivalWire::EndRequest {}),
        WaitMemberKind::ChangeEnd { .. }
        | WaitMemberKind::ChangeState { .. }
        | WaitMemberKind::ChangePublished { .. }
        | WaitMemberKind::ChangeReply { .. } => Err(crate::wire::invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "early",
            "the early member of a wait is a signal or the end request".to_owned(),
        )),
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
) -> WaitFirstAnswer {
    let call = CallName::Wait;
    let wire = WaitFirstCall {
        members: EngineList(members),
        until: WaitUntilWire::Bound {
            target: timer_wire(timer_of(call, until)),
        },
    };
    let answer = match inner
        .dispatch_named(call, WireContextCall::WaitFirst(wire))
        .await
    {
        Ok(answer) => answer,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    match answer {
        ContextAnswer::WaitFirst(answer) => {
            if let WaitFirstAnswer::EndRequested { requested, .. } = &answer {
                inner.record_end_run_cancelled(requested.end_run_cancelled());
            }
            answer
        }
        other => crate::link::defect(
            format!("{call:?}"),
            format!("the core gave wait_first the answer {other:?}"),
        ),
    }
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
            target: timer_wire(timer_of(call, bound)),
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
    match answer {
        ContextAnswer::WaitAll(answer) => {
            if let WaitAllAnswer::EarlyEndRequest { requested, .. } = &answer {
                inner.record_end_run_cancelled(requested.end_run_cancelled());
            }
            answer
        }
        other => crate::link::defect(
            format!("{call:?}"),
            format!("the core gave wait_all the answer {other:?}"),
        ),
    }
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

    impl HorsiesError for Declined {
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

    impl HorsiesError for WideLimit {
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
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert_eq!(defect.subject, "ctx.PUBLISH");
        assert_eq!(
            defect.cause,
            "VALUE_TOO_LARGE (value): the published value of 9 bytes is above the limit of 4 bytes"
        );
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

    #[test]
    fn a_returned_failed_outcome_end_with_no_message_is_a_defect_with_subject_and_cause() {
        let envelope = br#"{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcome","code":"UNHANDLED_EXCEPTION","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#.to_vec();
        let caught = std::panic::catch_unwind(|| {
            end_wire_of_failed(
                "ctx.RUN_CHILD",
                "FAILED_OUTCOME_RETURNED",
                None,
                Some(&envelope),
                Some(at()),
                None,
            )
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert_eq!(defect.subject, "ctx.RUN_CHILD");
        assert_eq!(
            defect.cause,
            "a FAILED_OUTCOME_RETURNED end holds no message"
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
                reason: StepEndReason::SystemFailure(found),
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
                reason: StepEndReason::SystemFailure(found),
            })) => assert_eq!(found.detail, None),
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_step_decodes_as_cancelled() {
        let cancelled = DurableStepOutcome::Cancelled {
            ended_at: Some(at()),
            cancel_cause: Some(horsies_core::catalog::CancelCause::CancelledByWorkflowEnding),
            deadline_cause: None,
        };
        match decode_step_end::<u32, Declined, StepEndReason>(cancelled) {
            Err(StepError::NotCompleted(NotCompleted {
                reason: StepEndReason::Cancelled(_),
            })) => {}
            other => panic!("another end: {other:?}"),
        }
    }

    #[test]
    fn a_code_that_the_client_does_not_list_is_a_defect_that_names_the_code() {
        let caught = std::panic::catch_unwind(|| {
            decode_step_end::<u32, Declined, StepEndReason>(failed("NOT_A_CODE", None))
        });
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::HorsiesDefect>()
            .expect("a HorsiesDefect");
        assert!(defect.cause.contains("NOT_A_CODE"), "{}", defect.cause);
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
        let error = horsies_core::host::CallWhileAnotherRuns.body_error();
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
            next_call: horsies_core::host::NextCall::BodyReturned,
        });
        match body_call_action(CallName::Wait, error) {
            BodyCallAction::Suspend => {}
            other => panic!("a swallowed suspend stays a suspend: {other:?}"),
        }
    }
}
