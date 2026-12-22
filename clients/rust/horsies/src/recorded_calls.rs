//! The recorded sends and starts of a workflow context (`WorkflowContext::send`, `send_keyed`, `start`,
//! `start_keyed`).
//!
//! A durable body journals these calls through the core's context calls (`ContextCall::Send`, `ContextCall::Start`),
//! not through the attempt operations of [`CallRunner`](crate::link::CallRunner): the core answers a recorded call
//! with `RecordedSend` and `RecordedStart`, and a recorded call has no lost reply. What the two paths share is the
//! request that the client builds from the call (`wire::task_target_and_item`, `wire::workflow_target_and_item`, with
//! the run limit, the retention and the checks of every field) and the refs that the answer names (`calls`). The
//! conversion of the shared request to the context's own wire members is here, and nowhere else.

use std::time::Duration;

use horsies_core::catalog::WorkflowRunState as CoreWorkflowRunState;
use horsies_core::host::{
    CommandAnswer, CommandRefusal, EndRequestAnswer as CoreEndRequestAnswer,
    EndRequestRefusal as CoreEndRequestRefusal, RecordedEndRequest, RecordedRead,
    RecordedReadRefusal, RecordedReply, RecordedRunRefusal, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedSignalRefusal, RecordedStart,
    RecordedTaskRunCancel, RecordedWorkflowCommand, SignalRefusal as CoreSignalRefusal,
    UnreadableRecord, WorkflowAbsenceReason,
};
use horsies_core::operations::reads::DecodedValue;
use horsies_core::operations::wire::context::calls::WireContextCall;
use horsies_core::operations::wire::context::members::{
    CancelScopeWire, EndingTaskPolicyWire, LongText, MatchKeyWire, RunLocationWire,
    TaskLocationWire,
};
use horsies_core::operations::wire::context::request_members::{
    CommandActionWire, DedupWire, ExpectedWorkflowWire, ReadTargetWire, ReadWhatWire,
    RefDefinitionWire, RefFormWire,
};
use horsies_core::operations::wire::context::request_members::{
    DeadlineScopeWire, DueWire as ContextDueWire, KeepWire, OnceWire as ContextOnceWire,
    StartDeadlineWire, TaskDeadlineWire as ContextDeadlineWire,
};
use horsies_core::operations::wire::context::requests::{
    CancelTaskCall, CommandCall, ReadOtherRunCall, RequestEndCall, SignalCall as WireSignalCall,
    SignalOrStartCall as WireSignalOrStartCall,
};
use horsies_core::operations::wire::context::requests::{SendCall, StartCall as WireStartCall};
use horsies_core::operations::wire::context::scalars::{Small, StepPriority};
use horsies_core::operations::wire::families::sends::values::{
    DeadlineScope, LocationRetentionWire, TaskSendDeadline, TaskSendDue, WorkflowStartDeadline,
};
use horsies_core::operations::wire::scalars::Decimal;
use horsies_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    ValueCodec as CoreValueCodec, ValueCodecError, decode_stored_bytes,
};
use uuid::Uuid;

use crate::calls::reason_of_invalid;
use crate::code_sets::*;
use crate::context::SignalReceived;
use crate::context_answers::{
    command_answer, end_request_answer, read_answer, send_answer, signal_answer, start_answer,
    task_cancel_answer,
};
use crate::definitions::{
    HorsiesError, Once, PublishedValue, SignalCall, StartCall, TaskCall, Value,
};
use crate::durable_calls::DurableInner;
use crate::outcomes::{
    CommandApplied, EndRequestAnswer, KeyConflict, KeyedSent, KeyedStarted, PublishedAnswer, Sent,
    SignalDelivery, Signaled, SignaledOpenRun, SignaledOrStarted, Started, StartedWithSignal,
    VersionMoveRecorded,
};
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, from_any};
use crate::registry::CallSpecs;
use crate::run_ops::RunForm;
use crate::runs::{
    CancelScope, DurableRunRef, QuarantineId, RunEndKind, RunRef, RunStateCode, RunningSteps,
    TaskRunRef, TaskRunState, WorkflowRef, WorkflowRunId, WorkflowRunState,
};
use crate::wire;

fn due_of(due: TaskSendDue) -> ContextDueWire {
    match due {
        TaskSendDue::Immediate => ContextDueWire::Immediate {},
        TaskSendDue::At(instant) => ContextDueWire::At { instant },
        TaskSendDue::AfterDelay(delay) => ContextDueWire::AfterDelay {
            delay: horsies_core::operations::wire::scalars::Span::new(delay).unwrap_or_else(
                |refused| {
                    crate::link::defect(
                        "recorded delay".to_owned(),
                        format!("the checked delay is refused: {refused}"),
                    )
                },
            ),
        },
    }
}

fn once_of(call: CallName, key: &Once) -> Result<ContextOnceWire, InvalidCall> {
    let keep = match key.keep_length() {
        None => KeepWire::Forever {},
        Some(length) => {
            let span = wire::wire_span(call, "key.keep", length)?;
            let micros = crate::link::narrowed::<u128, i64>("key.keep", span.get().as_micros());
            let micros = Decimal::new(micros).map_err(|refused| {
                wire::invalid_call(
                    call,
                    InvalidCallCode::DurationOutOfRange,
                    "key.keep",
                    refused.to_string(),
                )
            })?;
            KeepWire::AfterEnd { micros }
        }
    };
    Ok(ContextOnceWire {
        key: wire::text(call, "key", key.key())?,
        keep,
    })
}

/// The request of `ctx.send` for `call`, with the idempotency key `key` when it has one.
///
/// The core stores the priority and the number of attempts as the request gives them. The attempts come from the
/// definition that made the call. The priority is the one of the call, else the one of the queue that the call names,
/// else the one of the queue of the definition. A task that the database does not register is refused by its name
/// (`SENT_RUN_NOT_IN_DEFINITIONS`), whatever the request holds.
fn send_call_of<In: Value, T, E>(
    specs: &CallSpecs,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
) -> Result<SendCall, InvalidCall> {
    let name = CallName::Send;
    let (_target, item) = wire::task_target_and_item(specs, call, key, name)?;
    let definition = call.send_facts();
    let max_attempts = crate::link::narrowed::<u32, i16>("max_attempts", definition.max_attempts);
    let priority = match (item.priority, &call.options().queue) {
        (Some(priority), _) => crate::link::narrowed::<i64, i16>("priority", priority.get()),
        (None, Some(named)) => i16::from(named.priority()),
        (None, None) => i16::from(definition.queue_priority),
    };
    let deadline = match call.options().deadline.as_ref() {
        None => None,
        Some(deadline) => Some(match wire::task_send_deadline_of(name, deadline)? {
            TaskSendDeadline::AfterDue { duration, scope } => ContextDeadlineWire::AfterDue {
                duration: wire::wire_span(name, "deadline", duration)?,
                scope: scope_of(scope),
            },
            TaskSendDeadline::At { instant, scope } => ContextDeadlineWire::At {
                instant,
                scope: scope_of(scope),
            },
        }),
    };
    Ok(SendCall {
        task_run_id: None,
        task_name: wire::text(name, "task", call.task_name())?,
        queue_override: item.queue,
        priority: Small(priority),
        max_attempts: Small(max_attempts),
        retention: item.retention,
        plain_input: item.input,
        due: due_of(item.due.0),
        deadline,
        once: key.map(|key| once_of(name, key)).transpose()?,
        run_limit: item.run_limit,
        trace: crate::trace_context::context_trace(name, "input")?,
        sent_at: None,
    })
}

fn scope_of(scope: DeadlineScope) -> DeadlineScopeWire {
    match scope {
        DeadlineScope::BeforeEveryAttempt => DeadlineScopeWire::BeforeEveryAttempt,
        DeadlineScope::BeforeFirstAttempt => DeadlineScopeWire::BeforeFirstAttempt,
    }
}

fn start_call_of<S: StartCall>(
    inner: &DurableInner,
    call: &S,
    key: Option<&Once>,
) -> Result<WireStartCall, InvalidCall> {
    start_call_named(inner, call, key, CallName::Start)
}

/// The start member of a recorded start or of a recorded signal-or-start; `name` is the call that the checks name.
fn start_call_named<S: StartCall>(
    inner: &DurableInner,
    call: &S,
    key: Option<&Once>,
    name: CallName,
) -> Result<WireStartCall, InvalidCall> {
    let parts = call.start_parts();
    let (_target, item) = wire::workflow_target_and_item(&inner.specs, call, key, name)?;
    let version = crate::link::narrowed::<u16, i16>("version", parts.version);
    let deadline = match item.deadline.0 {
        WorkflowStartDeadline::OfVersion => StartDeadlineWire::OfVersion {},
        WorkflowStartDeadline::NoDeadline => StartDeadlineWire::NoDeadline {},
        WorkflowStartDeadline::At(instant) => StartDeadlineWire::At { instant },
        WorkflowStartDeadline::AfterDue(duration) => StartDeadlineWire::AfterDue {
            duration: wire::wire_span(name, "deadline", duration)?,
        },
    };
    Ok(WireStartCall {
        workflow_run_id: None,
        workflow_name: wire::text(name, "workflow", parts.name)?,
        version: Some(Small(version)),
        priority_override: item.priority.map(|priority| {
            StepPriority(crate::link::narrowed::<i64, i16>(
                "priority",
                priority.get(),
            ))
        }),
        retention: item.retention,
        plain_input: item.input,
        due: due_of(item.due.0),
        deadline,
        once: key.map(|key| once_of(name, key)).transpose()?,
        run_limit: item.run_limit,
        trace: crate::trace_context::context_trace(name, "input")?,
        started_at: None,
    })
}

/// The `RunLimitFull` of a recorded send or start refusal. The recorded refusal carries the limit name and the
/// maximum that held places when the call was refused.
fn recorded_run_limit_full(
    subject: ReasonSubject,
    limit_name: String,
    max_open: i32,
) -> AnyRefusal {
    AnyRefusal::RunLimitFull(RunLimitFull {
        limit: limit_name,
        max_open: crate::link::narrowed::<i32, u32>("recorded run limit full max_open", max_open),
        subject,
        detail: "run limit full".to_owned(),
    })
}

/// The refusal of a recorded send or start as the reason of the recorded call. A key conflict is not here: it is an
/// answer of the keyed calls, and an unkeyed recorded call never gets it.
fn reason_of_refusal<N: FromAnyRefusal>(
    call: CallName,
    kind: NameKind,
    name: &str,
    refusal: RecordedRunRefusal,
) -> N {
    let subject = ReasonSubject {
        call,
        target: Some(ReasonTarget::Named(NamedTarget {
            kind,
            name: name.to_owned(),
        })),
    };
    match refusal {
        RecordedRunRefusal::RunLimitFull {
            limit_name,
            max_open,
            ..
        } => from_any(recorded_run_limit_full(subject, limit_name, max_open)),
        RecordedRunRefusal::InputRefused { cause } => reason_of_invalid(InvalidCall {
            code: InvalidCallCode::InputRefused,
            field: "input".to_owned(),
            subject,
            detail: cause,
        }),
        RecordedRunRefusal::KeyConflict { .. } => crate::link::defect(
            format!("{call:?}"),
            "a recorded call without a key got a key conflict from the core".to_owned(),
        ),
    }
}

/// `WorkflowContext::send`.
pub(crate) async fn send<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
    let name = CallName::Send;
    let wire_call = send_call_of(&inner.specs, &call, None)
        .map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let answer = inner
        .dispatch_named(name, WireContextCall::Send(wire_call))
        .await
        .map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    match send_answer(name, answer) {
        RecordedSend::Sent { task_run_id, .. } => Ok(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: false,
        }),
        RecordedSend::KeyReplayed { task_run_id, .. } => Ok(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: true,
        }),
        RecordedSend::Refused(refusal) => Err(reason_of_refusal(
            name,
            NameKind::Task,
            call.task_name(),
            refusal,
        )),
    }
}

/// `WorkflowContext::send_keyed`.
pub(crate) async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    key: Once,
) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
    let name = CallName::Send;
    let wire_call = send_call_of(&inner.specs, &call, Some(&key))
        .map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let answer = inner
        .dispatch_named(name, WireContextCall::Send(wire_call))
        .await
        .map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    match send_answer(name, answer) {
        RecordedSend::Sent { task_run_id, .. } => Ok(KeyedSent::Sent(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: false,
        })),
        RecordedSend::KeyReplayed { task_run_id, .. } => Ok(KeyedSent::Sent(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: true,
        })),
        RecordedSend::Refused(RecordedRunRefusal::KeyConflict {
            existing_run_id, ..
        }) => Ok(KeyedSent::KeyConflict(KeyConflict {
            run: crate::calls::task_ref_of_core(call.task_name(), existing_run_id),
        })),
        RecordedSend::Refused(refusal) => Err(reason_of_refusal(
            name,
            NameKind::Task,
            call.task_name(),
            refusal,
        )),
    }
}

/// `WorkflowContext::start`.
pub(crate) async fn start<S: StartCall>(
    inner: &DurableInner,
    call: S,
) -> Result<Started<S::Run>, RecordedNewRunReason> {
    let name = CallName::Start;
    let wire_call =
        start_call_of(inner, &call, None).map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let answer = inner
        .dispatch_named(name, WireContextCall::Start(wire_call))
        .await
        .map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let parts = call.start_parts();
    match start_answer(name, answer) {
        RecordedStart::Started {
            workflow_run_id, ..
        } => Ok(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: false,
        }),
        RecordedStart::KeyReplayed {
            workflow_run_id, ..
        } => Ok(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: true,
        }),
        RecordedStart::Refused(refusal) => Err(reason_of_refusal(
            name,
            NameKind::Workflow,
            parts.name,
            refusal,
        )),
    }
}

/// `WorkflowContext::start_keyed`.
pub(crate) async fn start_keyed<S: StartCall>(
    inner: &DurableInner,
    call: S,
    key: Once,
) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
    let name = CallName::Start;
    let wire_call = start_call_of(inner, &call, Some(&key))
        .map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let answer = inner
        .dispatch_named(name, WireContextCall::Start(wire_call))
        .await
        .map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let parts = call.start_parts();
    match start_answer(name, answer) {
        RecordedStart::Started {
            workflow_run_id, ..
        } => Ok(KeyedStarted::Started(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: false,
        })),
        RecordedStart::KeyReplayed {
            workflow_run_id, ..
        } => Ok(KeyedStarted::Started(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: true,
        })),
        RecordedStart::Refused(RecordedRunRefusal::KeyConflict {
            existing_run_id, ..
        }) => Ok(KeyedStarted::KeyConflict(KeyConflict {
            run: call.run_of(workflow_id_of_core(existing_run_id)),
        })),
        RecordedStart::Refused(refusal) => Err(reason_of_refusal(
            name,
            NameKind::Workflow,
            parts.name,
            refusal,
        )),
    }
}

fn workflow_id_of_core(id: Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))
}

// ---------------------------------------------------------------------------------------------------------------------
// The other run of a recorded call
// ---------------------------------------------------------------------------------------------------------------------

/// The run that a recorded signal, read or command names: its id and the definition that the caller's ref names.
#[derive(Debug, Clone)]
pub struct OtherRun {
    id: RunId,
    /// The name of the definition of the ref; empty for a ref made by `of_id`.
    name: String,
    form: RunForm,
}

impl OtherRun {
    pub(crate) fn of<R: crate::run_ops::RunOps>(run: &R) -> OtherRun {
        OtherRun {
            id: run.to_run_id(),
            name: run.definition_name().to_owned(),
            form: R::RUN_FORM,
        }
    }

    /// A durable-function run ref of any types (`request_end` and `move_to_version` name only the run).
    pub(crate) fn of_durable<In, T, E>(run: &DurableRunRef<In, T, E>) -> OtherRun {
        OtherRun {
            id: run.run_id(),
            name: run.workflow_name_str().to_owned(),
            form: RunForm::Workflow(RefFormWire::DurableFunction),
        }
    }

    /// The workflow run `id`, of a definition that the caller does not name.
    pub(crate) fn workflow_of_id(id: Uuid) -> OtherRun {
        OtherRun {
            id: RunId::Workflow(workflow_id_of_core(id)),
            name: String::new(),
            form: RunForm::Workflow(RefFormWire::DurableFunction),
        }
    }

    pub(crate) fn id(&self) -> &RunId {
        &self.id
    }

    /// The kind of the definition of the run.
    pub(crate) fn name_kind(&self) -> NameKind {
        match self.id {
            RunId::Task(_) => NameKind::Task,
            RunId::Workflow(_) => NameKind::Workflow,
        }
    }

    /// The definition that the ref names, for the core to compare it with the run.
    pub(crate) fn ref_definition(&self, call: CallName) -> Result<RefDefinitionWire, InvalidCall> {
        match self.name.is_empty() {
            true => Ok(RefDefinitionWire::NotKnown {}),
            false => Ok(RefDefinitionWire::Named {
                name: wire::text(call, "run", &self.name)?,
            }),
        }
    }

    /// The workflow and the form that the ref names, for the core to compare them with the run.
    pub(crate) fn expected_workflow(
        &self,
        call: CallName,
    ) -> Result<ExpectedWorkflowWire, InvalidCall> {
        let form = match self.form {
            RunForm::Workflow(form) => form,
            RunForm::Task => crate::link::defect(
                format!("{call:?}"),
                "a call on a workflow run was given a task run".to_owned(),
            ),
        };
        Ok(ExpectedWorkflowWire {
            definition: self.ref_definition(call)?,
            form,
        })
    }

    pub(crate) fn uuid(&self) -> Uuid {
        match &self.id {
            RunId::Task(id) => id.to_core().uuid(),
            RunId::Workflow(id) => id.to_core().uuid(),
        }
    }

    fn workflow_run(&self) -> Option<&WorkflowRunId> {
        match &self.id {
            RunId::Workflow(id) => Some(id),
            RunId::Task(_) => None,
        }
    }

    pub(crate) fn subject(&self, call: CallName) -> ReasonSubject {
        ReasonSubject {
            call,
            target: Some(ReasonTarget::Run(self.id.clone())),
        }
    }

    /// Where the workflow run lives, for a call on it. A run lives in the retention class that its start named, and a
    /// child run in the class of its root, so the retention of its definition does not say where it lives. The core
    /// finds the run by its id.
    pub(crate) fn workflow_location(&self) -> RunLocationWire {
        RunLocationWire {
            workflow_run_id: self.uuid(),
            retention: LocationRetentionWire::NotKnown,
        }
    }

    /// Where the task run lives, for a call on it: as [`Self::workflow_location`].
    pub(crate) fn task_location(&self) -> TaskLocationWire {
        TaskLocationWire {
            task_run_id: self.uuid(),
            retention: LocationRetentionWire::NotKnown,
        }
    }
}

/// The refusal `RunOfAnotherDefinition`: `found` is the definition that the run has, of the kind of the run.
pub(crate) fn run_of_another_definition(
    kind: NameKind,
    found: &horsies_core::refusal::RegisteredName,
    subject: ReasonSubject,
    call: CallName,
) -> AnyRefusal {
    AnyRefusal::RunOfAnotherDefinition(RunOfAnotherDefinition {
        found: NamedTarget {
            kind,
            name: found.as_str().to_owned(),
        },
        subject,
        detail: format!("{call:?}: the target run belongs to another definition"),
    })
}

fn absence_refusal(
    call: CallName,
    subject: ReasonSubject,
    absence: WorkflowAbsenceReason,
) -> AnyRefusal {
    match absence {
        WorkflowAbsenceReason::RunNotFound => AnyRefusal::RunNotFound(RunNotFound {
            subject,
            detail: "the run is not found".to_owned(),
        }),
        WorkflowAbsenceReason::RunDroppedByRetention => {
            AnyRefusal::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: "the run was dropped by retention".to_owned(),
            })
        }
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            AnyRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: format!("{call:?}: the run is not found yet and may still commit"),
            })
        }
    }
}

/// The refusal of a recorded read. `read_kind` is the kind of the run that the read named: the definition that the run
/// has, when it is another one, is of the same kind.
fn read_refusal_any(
    call: CallName,
    read_kind: NameKind,
    subject: ReasonSubject,
    refusal: RecordedReadRefusal,
) -> AnyRefusal {
    match refusal {
        RecordedReadRefusal::RunNotFound => {
            absence_refusal(call, subject, WorkflowAbsenceReason::RunNotFound)
        }
        RecordedReadRefusal::RunNotFoundMayStillCommit => absence_refusal(
            call,
            subject,
            WorkflowAbsenceReason::RunNotFoundMayStillCommit,
        ),
        RecordedReadRefusal::RunDroppedByRetention => {
            absence_refusal(call, subject, WorkflowAbsenceReason::RunDroppedByRetention)
        }
        RecordedReadRefusal::RunOfAnotherDefinition { found } => {
            run_of_another_definition(read_kind, &found, subject, call)
        }
    }
}

pub(crate) fn end_kind_of_workflow_state(
    call: CallName,
    state: CoreWorkflowRunState,
) -> RunEndKind {
    match state {
        CoreWorkflowRunState::Completed => RunEndKind::Completed,
        CoreWorkflowRunState::Failed => RunEndKind::Failed,
        CoreWorkflowRunState::Cancelled => RunEndKind::Cancelled,
        CoreWorkflowRunState::Expired => RunEndKind::DeadlinePassed,
        CoreWorkflowRunState::Active
        | CoreWorkflowRunState::Paused
        | CoreWorkflowRunState::Quarantined
        | CoreWorkflowRunState::Ending
        | CoreWorkflowRunState::QuarantinedWhileEnding
        | CoreWorkflowRunState::QuarantinedWhilePaused => crate::link::defect(
            format!("{call:?}"),
            format!("RunAlreadyEnded names the state {state:?}, which is no end"),
        ),
    }
}

fn state_code_of_workflow_state(state: CoreWorkflowRunState) -> RunStateCode {
    RunStateCode::Workflow(crate::mirror::workflow_run_state_code_of_core(
        state.state_code(),
    ))
}

// ---------------------------------------------------------------------------------------------------------------------
// signal
// ---------------------------------------------------------------------------------------------------------------------

fn signal_refusal_any(
    call: CallName,
    subject: ReasonSubject,
    refusal: CoreSignalRefusal,
) -> AnyRefusal {
    match refusal {
        CoreSignalRefusal::RunEnding => {
            AnyRefusal::SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding {
                subject,
                detail: "the target workflow run is ending".to_owned(),
            })
        }
        CoreSignalRefusal::RunEnded { end, ended_at } => {
            AnyRefusal::RunAlreadyEnded(RunAlreadyEnded {
                end: crate::mirror::run_end_kind_of_core(end),
                ended_at,
                subject,
                detail: "the target workflow run has ended".to_owned(),
            })
        }
        CoreSignalRefusal::RunOfAnotherDefinition { found } => {
            run_of_another_definition(NameKind::Workflow, &found, subject, call)
        }
        CoreSignalRefusal::NotDeclared => AnyRefusal::InvalidCall(InvalidCall {
            code: InvalidCallCode::SignalNotDeclared,
            field: "signal".to_owned(),
            subject,
            detail: "the signal is not declared on the target workflow".to_owned(),
        }),
        CoreSignalRefusal::BufferFull { buffer_limit } => {
            AnyRefusal::SignalBufferFull(SignalBufferFull {
                buffer_limit,
                subject,
                detail: format!("the signal buffer is full (limit {buffer_limit})"),
            })
        }
        CoreSignalRefusal::DedupKeyConflict { first_sent_at } => {
            AnyRefusal::SignalDedupKeyConflict(SignalDedupKeyConflict {
                first_sent_at,
                subject,
                detail: "the dedup key was used for another signal".to_owned(),
            })
        }
        CoreSignalRefusal::PayloadOverLimit {
            stored_bytes,
            limit_bytes,
        } => AnyRefusal::InvalidCall(InvalidCall {
            code: InvalidCallCode::ValueTooLarge,
            field: "payload".to_owned(),
            subject,
            detail: format!(
                "the signal payload of {stored_bytes} bytes is over the limit of {limit_bytes}"
            ),
        }),
    }
}

/// `WorkflowContext::signal`.
pub(crate) async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: LostReplyRepair>(
    inner: &DurableInner,
    run: &W,
    signal: SignalCall<P, R, K>,
) -> Result<Signaled<R>, RecordedSignalReason> {
    let call = CallName::Signal;
    let target = OtherRun::of(run);
    let invalid = reason_of_invalid::<RecordedSignalReason>;
    let location = target.workflow_location();
    let retention = location.retention;
    let signal = wire::signal_wire(call, signal).map_err(invalid)?;
    // The core needs a client UUIDv7 as the request id; a recorded new id repeats on replay, so a replay of the call
    // finds its recorded step by the digest of the call (which holds no request id) and mints nothing.
    let request_id = inner.answer(call, inner.handle.new_id().await).await;
    let expected_workflow_name = match target.name.is_empty() {
        true => None,
        false => Some(wire::text(call, "run", &target.name).map_err(invalid)?),
    };
    let wire_call = WireSignalCall {
        target: location,
        expected_workflow_name,
        signal_name: signal.name,
        payload: wire::user_json(call, "payload", signal.payload.as_bytes().to_vec())
            .map_err(invalid)?,
        match_key: match signal.match_key {
            Some(key) => MatchKeyWire::Key { key },
            None => MatchKeyWire::NoKey {},
        },
        dedup: match signal.dedup_key {
            Some(key) => DedupWire::ByKey { key },
            None => DedupWire::ByRequestId {},
        },
        request_id,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::Signal(wire_call))
        .await
        .map_err(invalid)?;
    match signal_answer(call, answer) {
        RecordedSignal::Accepted { answer, .. } => {
            Ok(crate::calls::signaled_with_retention(answer, retention))
        }
        RecordedSignal::Refused(RecordedSignalRefusal::Absent(absence)) => Err(from_any(
            absence_refusal(call, target.subject(call), absence),
        )),
        RecordedSignal::Refused(RecordedSignalRefusal::Signal(refusal)) => Err(from_any(
            signal_refusal_any(call, target.subject(call), refusal),
        )),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

fn signal_or_start_refusal_any(
    call: CallName,
    workflow_name: &str,
    refusal: RecordedSignalOrStartRefusal,
) -> Result<AnyRefusal, Uuid> {
    let subject = ReasonSubject {
        call,
        target: Some(ReasonTarget::Named(NamedTarget {
            kind: NameKind::Workflow,
            name: workflow_name.to_owned(),
        })),
    };
    match refusal {
        RecordedSignalOrStartRefusal::KeyRunEnding { workflow_run_id } => {
            Ok(AnyRefusal::KeyRunEnding(KeyRunEnding {
                run: workflow_id_of_core(workflow_run_id),
                subject,
                detail: "the workflow run of the key is ending".to_owned(),
            }))
        }
        RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: Some(window_ends_at),
        } => Ok(AnyRefusal::KeyRunEndedInsideWindow(
            KeyRunEndedInsideWindow {
                ended_run: workflow_id_of_core(workflow_run_id),
                window_ends_at,
                subject,
                detail: "the workflow run of the key ended inside the key window".to_owned(),
            },
        )),
        RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: None,
        } => Ok(AnyRefusal::KeyRunEndedKeyKeptForever(
            KeyRunEndedKeyKeptForever {
                ended_run: workflow_id_of_core(workflow_run_id),
                subject,
                detail: "the workflow run of the key ended and its key is kept forever".to_owned(),
            },
        )),
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::KeyConflict {
            existing_run_id,
            ..
        }) => Err(existing_run_id),
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::RunLimitFull {
            limit_name,
            max_open,
            ..
        }) => Ok(recorded_run_limit_full(subject, limit_name, max_open)),
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::InputRefused { cause }) => {
            Ok(AnyRefusal::InvalidCall(InvalidCall {
                code: InvalidCallCode::InputRefused,
                field: "input".to_owned(),
                subject,
                detail: cause,
            }))
        }
        RecordedSignalOrStartRefusal::Signal(
            refusal @ (CoreSignalRefusal::NotDeclared
            | CoreSignalRefusal::BufferFull { .. }
            | CoreSignalRefusal::DedupKeyConflict { .. }
            | CoreSignalRefusal::PayloadOverLimit { .. }),
        ) => Ok(signal_refusal_any(call, subject, refusal)),
        RecordedSignalOrStartRefusal::Signal(
            refusal @ (CoreSignalRefusal::RunEnding
            | CoreSignalRefusal::RunEnded { .. }
            | CoreSignalRefusal::RunOfAnotherDefinition { .. }),
        ) => crate::link::defect(
            format!("{call:?}"),
            format!(
                "the open run of the key answered {refusal:?}, which the reasons of signal_or_start do not list"
            ),
        ),
    }
}

/// `WorkflowContext::signal_or_start`.
pub(crate) async fn signal_or_start<
    S: StartCall,
    P: Value,
    R: Send + 'static,
    K: LostReplyRepair,
>(
    inner: &DurableInner,
    call: S,
    key: Once,
    signal: SignalCall<P, R, K>,
) -> Result<SignaledOrStarted<S::Run, R>, RecordedSignalOrStartReason> {
    let name = CallName::SignalOrStart;
    let invalid = reason_of_invalid::<RecordedSignalOrStartReason>;
    let start = start_call_named(inner, &call, Some(&key), name).map_err(invalid)?;
    let signal = wire::signal_wire(name, signal).map_err(invalid)?;
    let wire_call = WireSignalOrStartCall {
        start,
        signal_name: signal.name,
        payload: wire::user_json(name, "payload", signal.payload.as_bytes().to_vec())
            .map_err(invalid)?,
        match_key: match signal.match_key {
            Some(key) => MatchKeyWire::Key { key },
            None => MatchKeyWire::NoKey {},
        },
        dedup: match signal.dedup_key {
            Some(key) => DedupWire::ByKey { key },
            None => DedupWire::ByRequestId {},
        },
    };
    let (answer, receiver_retention) = inner
        .dispatch_signal_or_start_named(name, wire_call)
        .await
        .map_err(invalid)?;
    let run_of = |id: Uuid| call.run_of(workflow_id_of_core(id));
    match answer {
        RecordedSignalOrStart::StartedWithSignal {
            workflow_run_id,
            delivery,
            buffered,
            sent,
            ..
        } => {
            let retention = receiver_retention.unwrap_or_else(|| {
                crate::link::defect(
                    format!("{name:?}"),
                    "core answered started_with_signal with no receiver retention".to_owned(),
                )
            });
            let delivery = match delivery {
                horsies_core::host::SignalDelivery::Delivered => SignalDelivery::Delivered,
                horsies_core::host::SignalDelivery::Buffered => SignalDelivery::Buffered,
            };
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            Ok(SignaledOrStarted::StartedWithSignal(StartedWithSignal {
                run: run_of(workflow_run_id),
                sent: Signaled::of_core(sent, delivery, buffered, retention.into()),
            }))
        }
        RecordedSignalOrStart::SignaledOpenRun {
            workflow_run_id,
            answer,
            ..
        } => {
            let retention = receiver_retention.unwrap_or_else(|| {
                crate::link::defect(
                    format!("{name:?}"),
                    "core answered signaled_open_run with no receiver retention".to_owned(),
                )
            });
            Ok(SignaledOrStarted::SignaledOpenRun(SignaledOpenRun {
                run: run_of(workflow_run_id),
                sent: crate::calls::signaled_with_retention(answer, retention.into()),
            }))
        }
        RecordedSignalOrStart::Refused(refusal) => {
            match signal_or_start_refusal_any(name, call.start_parts().name, refusal) {
                Ok(any) => Err(from_any(any)),
                Err(existing) => Ok(SignaledOrStarted::KeyConflict(KeyConflict {
                    run: run_of(existing),
                })),
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// state, published
// ---------------------------------------------------------------------------------------------------------------------

fn read_target_of(call: CallName, target: &OtherRun) -> Result<ReadTargetWire, InvalidCall> {
    match &target.id {
        RunId::Task(_) => Ok(ReadTargetWire::TaskRun {
            run: target.task_location(),
            expected: target.ref_definition(call)?,
        }),
        RunId::Workflow(_) => Ok(ReadTargetWire::WorkflowRun {
            run: target.workflow_location(),
            expected: target.expected_workflow(call)?,
        }),
    }
}

async fn read_other_run<N: FromAnyRefusal>(
    inner: &DurableInner,
    call: CallName,
    target: &OtherRun,
    what: ReadWhatWire,
) -> Result<RecordedRead, N> {
    let wire_call = ReadOtherRunCall {
        target: read_target_of(call, target).map_err(reason_of_invalid::<N>)?,
        what,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::ReadOtherRun(wire_call))
        .await
        .map_err(reason_of_invalid::<N>)?;
    match read_answer(call, answer) {
        RecordedRead::Refused(refusal) => Err(from_any(read_refusal_any(
            call,
            target.name_kind(),
            target.subject(call),
            refusal,
        ))),
        read @ (RecordedRead::WorkflowState { .. }
        | RecordedRead::TaskState { .. }
        | RecordedRead::WorkflowPublished { .. }
        | RecordedRead::TaskPublished { .. }
        | RecordedRead::NotPublished) => Ok(read),
    }
}

/// The state of a task run from a recorded read.
pub(crate) fn task_state_of(read: RecordedRead) -> Result<TaskRunState, RecordedRead> {
    match read {
        RecordedRead::TaskState { state } => Ok(crate::state_map::task_run_state_of(&state)),
        other @ (RecordedRead::WorkflowState { .. }
        | RecordedRead::WorkflowPublished { .. }
        | RecordedRead::TaskPublished { .. }
        | RecordedRead::NotPublished
        | RecordedRead::Refused(_)) => Err(other),
    }
}

/// The state of a workflow run (a durable function or a graph) from a recorded read.
pub(crate) fn workflow_state_of(read: RecordedRead) -> Result<WorkflowRunState, RecordedRead> {
    match read {
        RecordedRead::WorkflowState { state } => {
            Ok(crate::state_map::workflow_run_state_of(&state))
        }
        other @ (RecordedRead::TaskState { .. }
        | RecordedRead::WorkflowPublished { .. }
        | RecordedRead::TaskPublished { .. }
        | RecordedRead::NotPublished
        | RecordedRead::Refused(_)) => Err(other),
    }
}

/// `WorkflowContext::state`.
pub(crate) async fn state<R: RunRef>(
    inner: &DurableInner,
    run: &R,
) -> Result<R::State, RecordedReadReason> {
    let call = CallName::State;
    let target = OtherRun::of(run);
    let read =
        read_other_run::<RecordedReadReason>(inner, call, &target, ReadWhatWire::State {}).await?;
    match R::recorded_state_of(read) {
        Ok(state) => Ok(state),
        Err(read) => crate::link::defect(
            format!("{call:?}"),
            format!("the core answered a state read with {read:?}"),
        ),
    }
}

/// `WorkflowContext::published`.
pub(crate) async fn published<R: RunRef, V: Value>(
    inner: &DurableInner,
    run: &R,
    value: PublishedValue<V>,
) -> Result<PublishedAnswer<V>, RecordedValueReadReason> {
    let call = CallName::Published;
    let target = OtherRun::of(run);
    let what = ReadWhatWire::PublishedValue {
        value_name: wire::text(call, "value", value.name())
            .map_err(reason_of_invalid::<RecordedValueReadReason>)?,
    };
    let (stored, root) =
        match read_other_run::<RecordedValueReadReason>(inner, call, &target, what).await? {
            RecordedRead::NotPublished => return Ok(PublishedAnswer::NotPublishedYet),
            RecordedRead::TaskPublished { stored_value, .. } => (
                stored_value,
                CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(target.uuid())),
            ),
            RecordedRead::WorkflowPublished {
                stored_value,
                codec_root,
                ..
            } => (
                stored_value,
                CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(codec_root)),
            ),
            other @ (RecordedRead::WorkflowState { .. }
            | RecordedRead::TaskState { .. }
            | RecordedRead::Refused(_)) => crate::link::defect(
                format!("{call:?}"),
                format!("the core answered a published read with {other:?}"),
            ),
        };
    let context = CoreCodecContext {
        root,
        role: CoreCodecRole::PublishedValue,
    };
    inner.reading(|| {
        match value_of_another_run(
            inner.codec.as_ref(),
            &stored,
            &context,
            UnreadableRecord::RecordedCall,
        ) {
            DecodedValue::Decoded(plain) => match crate::json_values::value_of_json::<V>(&plain) {
                Ok(decoded) => Ok(PublishedAnswer::Published(decoded)),
                Err(cause) => crate::link::unreadable_record(
                    UnreadableRecord::RecordedCall,
                    std::any::type_name::<V>(),
                    format!("the published value of a recorded read does not decode: {cause}"),
                ),
            },
            DecodedValue::Erased(_) => Err(from_any(AnyRefusal::ValueErased(ValueErased {
                subject: target.subject(call),
                detail: "the stored value was erased".to_owned(),
            }))),
        }
    })
}

/// A stored value of another run, after the value codec of this app: its plain bytes, or that it was erased.
///
/// A value that the codec refuses (its `decode` panics) and bytes with no codec header end the wake-up as the
/// unreadable record `record`, as a value of the run's own journal does. An encoded value in an app that has no codec
/// is a defect.
pub(crate) fn value_of_another_run(
    codec: &dyn CoreValueCodec,
    stored: &[u8],
    context: &CoreCodecContext,
    record: UnreadableRecord,
) -> DecodedValue {
    match decode_stored_bytes(Some(codec), stored, context) {
        Ok(plain) => DecodedValue::Decoded(plain),
        Err(ValueCodecError::Erased(erased)) => DecodedValue::Erased(erased),
        Err(
            refused @ (ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::MalformedHeader { .. }),
        ) => crate::link::unreadable_record(record, context.role.as_str(), refused.to_string()),
        Err(
            other @ (ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::StoredSizeExceeded { .. }
            | ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }),
        ) => crate::link::defect(
            "ValueCodec".to_owned(),
            format!("the stored value did not decode: {other}"),
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// reply
// ---------------------------------------------------------------------------------------------------------------------

/// `WorkflowContext::reply`. A second reply to one signal is a defect of the body.
pub(crate) async fn reply<P, R: Value>(
    inner: &DurableInner,
    received: &SignalReceived<P, R>,
    value: R,
) {
    let call = CallName::Reply;
    let plain = match crate::json_values::json_bytes_of(&value) {
        Ok(plain) => plain,
        Err(cause) => {
            inner.defect_unless_unwinding(crate::HorsiesDefect {
                subject: format!("{call:?}"),
                cause: format!("the reply value does not encode: {cause}"),
            });
            return;
        }
    };
    match inner
        .answer_unless_unwinding(call, inner.handle.reply(received.core.clone(), plain).await)
        .await
    {
        None | Some(RecordedReply::Replied) => {}
        Some(RecordedReply::AlreadyReplied { replied_at_micros }) => {
            inner.defect_unless_unwinding(crate::HorsiesDefect {
                subject: format!("{call:?}"),
                cause: format!(
                    "the signal has a reply already (replied at {replied_at_micros} microseconds); a second reply is a defect of the body"
                ),
            });
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// commands: cancel, pause, resume, unblock, fail, request_end, move_to_version
// ---------------------------------------------------------------------------------------------------------------------

/// The refusal of a command whose record is gone, so the core cannot say if the command was applied.
fn record_dropped_by_retention(subject: ReasonSubject) -> AnyRefusal {
    AnyRefusal::RunDroppedByRetention(RunDroppedByRetention {
        subject,
        detail: "the record of the command was dropped by retention".to_owned(),
    })
}

fn command_refusal_any(
    call: CallName,
    subject: ReasonSubject,
    run: Option<&WorkflowRunId>,
    refusal: CommandRefusal,
) -> AnyRefusal {
    match refusal {
        CommandRefusal::NotAllowedInState { state } => {
            AnyRefusal::CommandNotAllowedInState(CommandNotAllowedInState {
                state: state_code_of_workflow_state(state),
                subject,
                detail: "the state of the run does not allow the command".to_owned(),
            })
        }
        CommandRefusal::RunAlreadyEnded { state, ended_at } => {
            AnyRefusal::RunAlreadyEnded(RunAlreadyEnded {
                end: end_kind_of_workflow_state(call, state),
                ended_at,
                subject,
                detail: "the run has ended".to_owned(),
            })
        }
        CommandRefusal::NotQuarantined { .. } => AnyRefusal::NotQuarantined(NotQuarantined {
            subject,
            detail: "the run is in no quarantine".to_owned(),
        }),
        CommandRefusal::QuarantineNotCurrent { current } => {
            let current = match run {
                Some(run) => QuarantineId::of_core_in(run, current),
                None => QuarantineId::of_core(current),
            };
            AnyRefusal::QuarantineNotCurrent(QuarantineNotCurrent {
                current: Some(current),
                subject,
                detail: "the quarantine is not the current one of the run".to_owned(),
            })
        }
        CommandRefusal::CommandOnOwnRun => AnyRefusal::CommandOnOwnRun(CommandOnOwnRun {
            subject,
            detail: "a run cannot command itself".to_owned(),
        }),
        CommandRefusal::VersionMoveChangesRunLimit { .. } => {
            AnyRefusal::VersionMoveChangesRunLimit(VersionMoveChangesRunLimit {
                subject,
                detail: "the version has other run limit facts".to_owned(),
            })
        }
        CommandRefusal::VersionMoveDropsBufferedSignal { signal, .. } => {
            AnyRefusal::VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal {
                signal,
                subject,
                detail: "the version does not accept a signal that the run buffers".to_owned(),
            })
        }
        CommandRefusal::VersionNotRegistered { version } => AnyRefusal::InvalidCall(InvalidCall {
            code: InvalidCallCode::CountOutOfRange,
            field: "version".to_owned(),
            subject,
            detail: format!("the version {version} is not registered"),
        }),
        CommandRefusal::RequestRecordLostToRetention { .. } => record_dropped_by_retention(subject),
        CommandRefusal::RunOfAnotherDefinition { found } => {
            run_of_another_definition(NameKind::Workflow, &found, subject, call)
        }
    }
}

/// The answer of a recorded command on a workflow run, or the reason `N` of its refusal.
async fn command_workflow_run<N: FromAnyRefusal>(
    inner: &DurableInner,
    call: CallName,
    target: &OtherRun,
    action: CommandActionWire,
    reason: &str,
) -> Result<CommandAnswer, N> {
    let wire_call = CommandCall {
        target: target.workflow_location(),
        expected: target
            .expected_workflow(call)
            .map_err(reason_of_invalid::<N>)?,
        action,
        reason: operator_reason_text(call, reason).map_err(reason_of_invalid::<N>)?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::CommandWorkflowRun(wire_call))
        .await
        .map_err(reason_of_invalid::<N>)?;
    match command_answer(call, answer) {
        RecordedWorkflowCommand::Answered(answer) => Ok(answer),
        RecordedWorkflowCommand::Refused(refusal) => Err(from_any(command_refusal_any(
            call,
            target.subject(call),
            target.workflow_run(),
            refusal,
        ))),
        RecordedWorkflowCommand::Absent(absence) => Err(from_any(absence_refusal(
            call,
            target.subject(call),
            absence,
        ))),
    }
}

fn applied_of(call: CallName, answer: CommandAnswer) -> CommandApplied {
    match answer {
        CommandAnswer::Applied { applied_at } | CommandAnswer::AlreadyApplied { applied_at } => {
            CommandApplied::Applied { applied_at }
        }
        CommandAnswer::AlreadyInTargetState { .. } => CommandApplied::AlreadyInTargetState,
        CommandAnswer::VersionMoveRecorded { .. } => crate::link::defect(
            format!("{call:?}"),
            "a command that moves no version answered VersionMoveRecorded".to_owned(),
        ),
    }
}

fn ending_policy_of(steps: RunningSteps) -> EndingTaskPolicyWire {
    match steps {
        RunningSteps::StopRunningSteps => EndingTaskPolicyWire::IncludeRunning,
        RunningSteps::LetRunningStepsFinish => EndingTaskPolicyWire::WaitingOrClaimedOnly,
    }
}

/// `WorkflowContext::cancel` of a workflow run.
pub(crate) async fn cancel_workflow<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    how: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::CancelRun;
    let action = CommandActionWire::Cancel {
        running_steps: ending_policy_of(how),
    };
    command_workflow_run::<N>(inner, call, target, action, reason)
        .await
        .map(|answer| applied_of(call, answer))
}

/// `WorkflowContext::pause`.
pub(crate) async fn pause<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::PauseWorkflowRun;
    command_workflow_run::<N>(inner, call, target, CommandActionWire::Pause {}, reason)
        .await
        .map(|answer| applied_of(call, answer))
}

/// `WorkflowContext::resume`.
pub(crate) async fn resume<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::ResumeWorkflowRun;
    command_workflow_run::<N>(inner, call, target, CommandActionWire::Resume {}, reason)
        .await
        .map(|answer| applied_of(call, answer))
}

/// `WorkflowContext::unblock`.
pub(crate) async fn unblock<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    quarantine: &QuarantineId,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::UnblockWorkflowRun;
    let event_seq = quarantine.to_core().event_seq();
    let quarantine = match LongText::new(event_seq) {
        Ok(checked) => checked,
        Err(refused) => crate::link::defect(
            format!("{call:?}"),
            format!("the quarantine id is refused: {refused}"),
        ),
    };
    command_workflow_run::<N>(
        inner,
        call,
        target,
        CommandActionWire::Unblock { quarantine },
        reason,
    )
    .await
    .map(|answer| applied_of(call, answer))
}

/// `WorkflowContext::fail`.
pub(crate) async fn fail<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::FailWorkflowRun;
    let action = CommandActionWire::Fail {
        running_steps: ending_policy_of(running_steps),
    };
    command_workflow_run::<N>(inner, call, target, action, reason)
        .await
        .map(|answer| applied_of(call, answer))
}

/// The operator reason of a command: 1 to the maximum of the core (the same check as the commands of the app).
fn operator_reason_text(
    call: CallName,
    reason: &str,
) -> Result<horsies_core::operations::wire::context::members::ReasonText, InvalidCall> {
    wire::operator_reason(call, reason)?;
    wire::text(call, "reason", reason)
}

/// The window of an end request: above 0, in whole microseconds.
fn window_wire(
    call: CallName,
    window: Duration,
) -> Result<horsies_core::operations::wire::context::request_members::DurationMicros, InvalidCall> {
    if window.is_zero() {
        return Err(wire::invalid_call(
            call,
            InvalidCallCode::DurationOutOfRange,
            "window",
            "the window is above 0",
        ));
    }
    wire::wire_span(call, "window", window)
}

/// `WorkflowContext::move_to_version`. A move to the version that the run holds (or has pending) answers the version
/// that the caller named.
pub(crate) async fn move_to_version<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    version: u16,
    reason: &str,
) -> Result<VersionMoveRecorded, N> {
    let call = CallName::MoveWorkflowToVersion;
    let wire_version = match i16::try_from(version) {
        Ok(checked) if checked >= 1 => Small(checked),
        Ok(_) | Err(_) => {
            return Err(reason_of_invalid(wire::invalid_call(
                call,
                InvalidCallCode::CountOutOfRange,
                "version",
                format!("the version {version} is outside 1..=32,767"),
            )));
        }
    };
    let action = CommandActionWire::MoveToVersion {
        version: wire_version,
    };
    match command_workflow_run::<N>(inner, call, target, action, reason).await? {
        CommandAnswer::VersionMoveRecorded { version, .. } => Ok(VersionMoveRecorded {
            version: crate::state_map::version_of(version),
        }),
        CommandAnswer::Applied { .. }
        | CommandAnswer::AlreadyApplied { .. }
        | CommandAnswer::AlreadyInTargetState { .. } => Ok(VersionMoveRecorded { version }),
    }
}

/// `WorkflowContext::request_end`.
pub(crate) async fn request_end<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    window: Duration,
    reason: &str,
) -> Result<EndRequestAnswer, N> {
    let call = CallName::RequestWorkflowEnd;
    let wire_call = RequestEndCall {
        target: target.workflow_location(),
        expected: target
            .expected_workflow(call)
            .map_err(reason_of_invalid::<N>)?,
        window: window_wire(call, window).map_err(reason_of_invalid::<N>)?,
        reason: operator_reason_text(call, reason).map_err(reason_of_invalid::<N>)?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::RequestEnd(wire_call))
        .await
        .map_err(reason_of_invalid::<N>)?;
    match end_request_answer(call, answer) {
        RecordedEndRequest::Answered(answer) => Ok(match answer {
            CoreEndRequestAnswer::Recorded { window_ends_at }
            | CoreEndRequestAnswer::AlreadyApplied { window_ends_at } => {
                EndRequestAnswer::EndRequestRecorded { window_ends_at }
            }
            CoreEndRequestAnswer::AlreadyRequested { window_ends_at } => {
                EndRequestAnswer::EarlierEndRequestKept { window_ends_at }
            }
        }),
        RecordedEndRequest::Refused(refusal) => Err(from_any(end_request_refusal_any(
            call,
            target.subject(call),
            refusal,
        ))),
        RecordedEndRequest::Absent(absence) => Err(from_any(absence_refusal(
            call,
            target.subject(call),
            absence,
        ))),
    }
}

fn end_request_refusal_any(
    call: CallName,
    subject: ReasonSubject,
    refusal: CoreEndRequestRefusal,
) -> AnyRefusal {
    match refusal {
        CoreEndRequestRefusal::NotAllowedInState { state } => command_refusal_any(
            call,
            subject,
            None,
            CommandRefusal::NotAllowedInState { state },
        ),
        CoreEndRequestRefusal::RunAlreadyEnded { state, ended_at } => command_refusal_any(
            call,
            subject,
            None,
            CommandRefusal::RunAlreadyEnded { state, ended_at },
        ),
        CoreEndRequestRefusal::CommandOnOwnRun => {
            command_refusal_any(call, subject, None, CommandRefusal::CommandOnOwnRun)
        }
        CoreEndRequestRefusal::RequestRecordLostToRetention { .. } => {
            record_dropped_by_retention(subject)
        }
        CoreEndRequestRefusal::RunOfAnotherDefinition { found } => {
            run_of_another_definition(NameKind::Workflow, &found, subject, call)
        }
    }
}

/// `WorkflowContext::cancel` of a task run.
pub(crate) async fn cancel_task<N: FromAnyRefusal>(
    inner: &DurableInner,
    target: &OtherRun,
    how: CancelScope,
    reason: &str,
) -> Result<CommandApplied, N> {
    let call = CallName::CancelRun;
    let scope = match how {
        CancelScope::StopIfRunning => CancelScopeWire::StopIfRunning,
        CancelScope::OnlyIfNotRunning => CancelScopeWire::OnlyIfNotRunning,
    };
    let wire_call = CancelTaskCall {
        target: target.task_location(),
        expected: target
            .ref_definition(call)
            .map_err(reason_of_invalid::<N>)?,
        scope,
        reason: operator_reason_text(call, reason).map_err(reason_of_invalid::<N>)?,
    };
    let subject = target.subject(call);
    let answer = inner
        .dispatch_named(call, WireContextCall::CancelTaskRun(wire_call))
        .await
        .map_err(reason_of_invalid::<N>)?;
    match task_cancel_answer(call, answer) {
        RecordedTaskRunCancel::Applied { applied_at, .. } => {
            Ok(CommandApplied::Applied { applied_at })
        }
        RecordedTaskRunCancel::AlreadyCancelling { .. } => Ok(CommandApplied::AlreadyInTargetState),
        RecordedTaskRunCancel::AlreadyEnded { outcome, ended_at } => {
            Err(from_any(AnyRefusal::RunAlreadyEnded(RunAlreadyEnded {
                end: crate::mirror::run_end_kind_of_core(outcome),
                ended_at,
                subject,
                detail: "the task run has ended".to_owned(),
            })))
        }
        RecordedTaskRunCancel::RefusedTaskRunning => Err(from_any(
            AnyRefusal::CancelRefusedTaskRunning(CancelRefusedTaskRunning {
                subject,
                detail: "the body of the task run is running".to_owned(),
            }),
        )),
        RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun { workflow_run_id } => Err(from_any(
            AnyRefusal::TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun {
                workflow_run: workflow_id_of_core(workflow_run_id),
                subject,
                detail: "the task run is a step of a workflow run, which its workflow run commands"
                    .to_owned(),
            }),
        )),
        RecordedTaskRunCancel::RunOfAnotherDefinition { found } => Err(from_any(
            run_of_another_definition(NameKind::Task, &found, subject, call),
        )),
        RecordedTaskRunCancel::Absent(absence) => {
            Err(from_any(absence_refusal(call, subject, absence)))
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;
    use crate::HorsiesDefect;

    fn subject() -> ReasonSubject {
        ReasonSubject {
            call: CallName::Signal,
            target: None,
        }
    }

    fn instant() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc
            .with_ymd_and_hms(2026, 12, 17, 12, 0, 0)
            .single()
            .expect("a valid instant")
    }

    /// The defect that `attempt` panics with.
    fn defect_of(attempt: impl FnOnce() + std::panic::UnwindSafe) -> HorsiesDefect {
        let caught = std::panic::catch_unwind(attempt).expect_err("the call is a defect");
        caught
            .downcast_ref::<HorsiesDefect>()
            .expect("the payload is a HorsiesDefect")
            .clone()
    }

    struct Ships;

    #[crate::task]
    impl crate::Task for Ships {
        const NAME: &'static str = "ships";
        type Input = i64;
        type Output = i64;
        type Error = crate::NoError;

        fn spec() -> crate::TaskSpec<Self> {
            crate::TaskSpec::new(crate::Execution::Shared, std::time::Duration::from_secs(30))
                .queue(crate::Queue::new("fast", 7))
                .retry(crate::Retry::fixed(4, std::time::Duration::from_secs(1)))
        }

        async fn run(
            _attempt: crate::Attempt,
            input: i64,
        ) -> Result<i64, crate::AttemptStop<crate::NoError>> {
            Ok(input)
        }
    }

    /// Another program of the same database can have registered the task, and then the core sends the run.
    #[test]
    fn a_send_of_a_task_that_the_definitions_do_not_list_has_the_facts_of_its_definition() {
        use crate::Task;

        let specs = CallSpecs {
            tasks: Vec::new(),
            database_steps: Vec::new(),
            workflows: Vec::new(),
            stored_value_limit: crate::registry::StoredValueLimit::Bytes(1 << 20),
        };
        let request = send_call_of(&specs, &Ships::call(1), None).expect("a request");
        assert_eq!(
            (request.priority, request.max_attempts),
            (Small(7), Small(4))
        );
        let named = send_call_of(&specs, &Ships::call(1).priority(3), None).expect("a request");
        assert_eq!((named.priority, named.max_attempts), (Small(3), Small(4)));
    }

    #[test]
    fn a_send_to_a_named_queue_has_the_priority_of_that_queue_and_not_of_the_queue_of_its_task() {
        use crate::Task;

        const BULK: crate::Queue = crate::Queue::new("bulk", 90);
        let specs = CallSpecs {
            tasks: Vec::new(),
            database_steps: Vec::new(),
            workflows: Vec::new(),
            stored_value_limit: crate::registry::StoredValueLimit::Bytes(1 << 20),
        };
        let request = |call: TaskCall<i64, i64, crate::NoError>| {
            send_call_of(&specs, &call, None).expect("a request")
        };
        assert_eq!(request(Ships::call(1).queue(BULK)).priority, Small(90));
        assert_eq!(
            request(Ships::call(1).queue(BULK).priority(3)).priority,
            Small(3)
        );
    }

    #[test]
    fn a_recorded_signal_refusal_becomes_the_reason_of_its_code() {
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::BufferFull { buffer_limit: 7 },
        ));
        assert!(
            matches!(reason, RecordedSignalReason::SignalBufferFull(ref full) if full.buffer_limit == 7)
        );
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::DedupKeyConflict {
                first_sent_at: instant(),
            },
        ));
        assert!(matches!(
            reason,
            RecordedSignalReason::SignalDedupKeyConflict(_)
        ));
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::RunEnding,
        ));
        assert!(matches!(
            reason,
            RecordedSignalReason::SignalRefusedWorkflowRunEnding(_)
        ));
        let ended_at = chrono::Utc::now();
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::RunEnded {
                end: horsies_core::catalog::RunEndKind::Completed,
                ended_at,
            },
        ));
        assert!(
            matches!(reason, RecordedSignalReason::RunAlreadyEnded(ref found)
            if found.end == RunEndKind::Completed && found.ended_at == ended_at)
        );
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::NotDeclared,
        ));
        assert!(
            matches!(reason, RecordedSignalReason::InvalidCall(ref invalid) if invalid.code == RecordedSignalInvalid::SignalNotDeclared)
        );
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::PayloadOverLimit {
                stored_bytes: 9,
                limit_bytes: 4,
            },
        ));
        assert!(
            matches!(reason, RecordedSignalReason::InvalidCall(ref invalid) if invalid.code == RecordedSignalInvalid::ValueTooLarge)
        );
    }

    #[test]
    fn a_recorded_signal_refusal_of_another_definition_names_the_definition_that_the_run_has() {
        let found = horsies_core::refusal::RegisteredName::new("dur.peer".to_owned())
            .expect("a registered name");
        let reason: RecordedSignalReason = from_any(signal_refusal_any(
            CallName::Signal,
            subject(),
            CoreSignalRefusal::RunOfAnotherDefinition { found },
        ));
        match reason {
            RecordedSignalReason::RunOfAnotherDefinition(other) => {
                assert_eq!(other.found.kind, NameKind::Workflow);
                assert_eq!(other.found.name, "dur.peer");
            }
            other => panic!("expected RunOfAnotherDefinition, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_command_and_a_recorded_end_request_of_a_graph_run_name_the_graph() {
        let found = || {
            horsies_core::refusal::RegisteredName::new("wf.graph".to_owned())
                .expect("a registered name")
        };
        let the_graph = NamedTarget {
            kind: NameKind::Workflow,
            name: "wf.graph".to_owned(),
        };
        let moved: RecordedVersionMoveReason = from_any(command_refusal_any(
            CallName::MoveWorkflowToVersion,
            subject(),
            None,
            CommandRefusal::RunOfAnotherDefinition { found: found() },
        ));
        match moved {
            RecordedVersionMoveReason::RunOfAnotherDefinition(other) => {
                assert_eq!(other.found, the_graph);
            }
            other => panic!("expected RunOfAnotherDefinition, got {other:?}"),
        }
        let ended: RecordedRequestEndReason = from_any(end_request_refusal_any(
            CallName::RequestWorkflowEnd,
            subject(),
            CoreEndRequestRefusal::RunOfAnotherDefinition { found: found() },
        ));
        match ended {
            RecordedRequestEndReason::RunOfAnotherDefinition(other) => {
                assert_eq!(other.found, the_graph);
            }
            other => panic!("expected RunOfAnotherDefinition, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_read_refusal_of_another_definition_names_the_definition_with_the_kind_of_the_read_run()
     {
        let found = horsies_core::refusal::RegisteredName::new("work.peer".to_owned())
            .expect("a registered name");
        let reason: RecordedReadReason = from_any(read_refusal_any(
            CallName::State,
            NameKind::Task,
            subject(),
            RecordedReadRefusal::RunOfAnotherDefinition { found },
        ));
        match reason {
            RecordedReadReason::RunOfAnotherDefinition(other) => {
                assert_eq!(other.found.kind, NameKind::Task);
                assert_eq!(other.found.name, "work.peer");
            }
            other => panic!("expected RunOfAnotherDefinition, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_absence_becomes_the_reason_of_its_code() {
        let reason: RecordedReadReason = from_any(absence_refusal(
            CallName::State,
            subject(),
            WorkflowAbsenceReason::RunNotFound,
        ));
        assert!(matches!(reason, RecordedReadReason::RunNotFound(_)));
        let reason: RecordedReadReason = from_any(absence_refusal(
            CallName::State,
            subject(),
            WorkflowAbsenceReason::RunDroppedByRetention,
        ));
        assert!(matches!(
            reason,
            RecordedReadReason::RunDroppedByRetention(_)
        ));
        let reason: RecordedReadReason = from_any(absence_refusal(
            CallName::State,
            subject(),
            WorkflowAbsenceReason::RunNotFoundMayStillCommit,
        ));
        assert!(matches!(
            reason,
            RecordedReadReason::RunNotFoundMayStillCommit(_)
        ));
    }

    #[test]
    fn a_recorded_command_refusal_becomes_the_reason_of_its_code() {
        let reason: RecordedWorkflowCommandReason = from_any(command_refusal_any(
            CallName::PauseWorkflowRun,
            subject(),
            None,
            CommandRefusal::NotAllowedInState {
                state: CoreWorkflowRunState::Quarantined,
            },
        ));
        assert!(matches!(
            reason,
            RecordedWorkflowCommandReason::CommandNotAllowedInState(_)
        ));
        let reason: RecordedWorkflowCommandReason = from_any(command_refusal_any(
            CallName::CancelRun,
            subject(),
            None,
            CommandRefusal::RunAlreadyEnded {
                state: CoreWorkflowRunState::Failed,
                ended_at: instant(),
            },
        ));
        assert!(matches!(
            reason,
            RecordedWorkflowCommandReason::RunAlreadyEnded(ref ended) if ended.end == RunEndKind::Failed && ended.ended_at == instant()
        ));
        let reason: RecordedWorkflowCommandReason = from_any(command_refusal_any(
            CallName::PauseWorkflowRun,
            subject(),
            None,
            CommandRefusal::CommandOnOwnRun,
        ));
        assert!(matches!(
            reason,
            RecordedWorkflowCommandReason::CommandOnOwnRun(_)
        ));
        let reason: RecordedUnblockReason = from_any(command_refusal_any(
            CallName::UnblockWorkflowRun,
            subject(),
            None,
            CommandRefusal::NotQuarantined {
                state: CoreWorkflowRunState::Active,
            },
        ));
        assert!(matches!(reason, RecordedUnblockReason::NotQuarantined(_)));
        let reason: RecordedVersionMoveReason = from_any(command_refusal_any(
            CallName::MoveWorkflowToVersion,
            subject(),
            None,
            CommandRefusal::VersionMoveChangesRunLimit { version: 2 },
        ));
        assert!(matches!(
            reason,
            RecordedVersionMoveReason::VersionMoveChangesRunLimit(_)
        ));
    }

    #[test]
    fn a_recorded_quarantine_not_current_names_the_run_in_its_current_quarantine_id() {
        let id = uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0011);
        let run = workflow_id_of_core(id);
        let event = horsies_core::operations::reads::QuarantineId::from_event_seq(7);
        let reason: RecordedUnblockReason = from_any(command_refusal_any(
            CallName::UnblockWorkflowRun,
            subject(),
            Some(&run),
            CommandRefusal::QuarantineNotCurrent { current: event },
        ));
        match reason {
            RecordedUnblockReason::QuarantineNotCurrent(found) => {
                let want = QuarantineId::of_core_in(&run, event);
                assert_eq!(
                    found.current.as_ref().map(|q| q.to_string()),
                    Some(want.to_string())
                );
            }
            other => panic!("expected QuarantineNotCurrent, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_version_move_to_a_version_that_is_not_registered_is_an_invalid_call() {
        let reason: RecordedVersionMoveReason = from_any(command_refusal_any(
            CallName::MoveWorkflowToVersion,
            subject(),
            None,
            CommandRefusal::VersionNotRegistered { version: 3 },
        ));
        match reason {
            RecordedVersionMoveReason::InvalidCall(invalid) => {
                assert_eq!(invalid.code, RecordedMoveVersionInvalid::CountOutOfRange);
                assert_eq!(invalid.field, "version");
                assert!(invalid.detail.contains('3'), "{}", invalid.detail);
            }
            other => panic!("expected InvalidCall, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_command_whose_record_was_dropped_is_the_reason_of_a_dropped_run() {
        let reason: RecordedWorkflowCommandReason = from_any(command_refusal_any(
            CallName::PauseWorkflowRun,
            subject(),
            None,
            CommandRefusal::RequestRecordLostToRetention {
                deleted_below: instant(),
            },
        ));
        assert!(matches!(
            reason,
            RecordedWorkflowCommandReason::RunDroppedByRetention(_)
        ));
    }

    #[test]
    fn a_recorded_end_request_refusal_becomes_the_reason_of_its_code() {
        let reason: RecordedRequestEndReason = from_any(end_request_refusal_any(
            CallName::RequestWorkflowEnd,
            subject(),
            CoreEndRequestRefusal::NotAllowedInState {
                state: CoreWorkflowRunState::Paused,
            },
        ));
        assert!(matches!(
            reason,
            RecordedRequestEndReason::CommandNotAllowedInState(_)
        ));
        let reason: RecordedRequestEndReason = from_any(end_request_refusal_any(
            CallName::RequestWorkflowEnd,
            subject(),
            CoreEndRequestRefusal::RunAlreadyEnded {
                state: CoreWorkflowRunState::Completed,
                ended_at: instant(),
            },
        ));
        assert!(
            matches!(reason, RecordedRequestEndReason::RunAlreadyEnded(ref ended) if ended.end == RunEndKind::Completed)
        );
        let reason: RecordedRequestEndReason = from_any(end_request_refusal_any(
            CallName::RequestWorkflowEnd,
            subject(),
            CoreEndRequestRefusal::RequestRecordLostToRetention {
                deleted_below: Some(instant()),
            },
        ));
        assert!(matches!(
            reason,
            RecordedRequestEndReason::RunDroppedByRetention(_)
        ));
    }

    #[test]
    fn a_recorded_send_refused_by_a_full_run_limit_names_the_limit_and_its_maximum() {
        let reason: RecordedNewRunReason = reason_of_refusal(
            CallName::Send,
            NameKind::Task,
            "echo",
            RecordedRunRefusal::RunLimitFull {
                run_limit_id: 1,
                limit_name: "echo_limit".to_owned(),
                limit_key_digest: Uuid::nil(),
                max_open: 3,
            },
        );
        match reason {
            RecordedNewRunReason::RunLimitFull(full) => {
                assert_eq!(full.limit, "echo_limit");
                assert_eq!(full.max_open, 3);
                assert_eq!(full.detail, "run limit full");
                assert_eq!(full.subject.call, CallName::Send);
            }
            other => panic!("expected RunLimitFull, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_start_refused_by_a_full_run_limit_names_the_limit_and_its_maximum() {
        let reason: RecordedKeyedNewRunReason = reason_of_refusal(
            CallName::Start,
            NameKind::Workflow,
            "greeter",
            RecordedRunRefusal::RunLimitFull {
                run_limit_id: 2,
                limit_name: "greeter_limit".to_owned(),
                limit_key_digest: Uuid::nil(),
                max_open: 2,
            },
        );
        match reason {
            RecordedKeyedNewRunReason::RunLimitFull(full) => {
                assert_eq!(full.limit, "greeter_limit");
                assert_eq!(full.max_open, 2);
                assert_eq!(full.subject.call, CallName::Start);
            }
            other => panic!("expected RunLimitFull, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_signal_or_start_refused_by_a_full_run_limit_is_a_reason() {
        let reason = signal_or_start_refusal_any(
            CallName::SignalOrStart,
            "greeter",
            RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::RunLimitFull {
                run_limit_id: 3,
                limit_name: "greeter_limit".to_owned(),
                limit_key_digest: Uuid::nil(),
                max_open: 4,
            }),
        )
        .expect("a reason");
        match from_any::<RecordedSignalOrStartReason>(reason) {
            RecordedSignalOrStartReason::RunLimitFull(full) => {
                assert_eq!(full.limit, "greeter_limit");
                assert_eq!(full.max_open, 4);
                assert_eq!(full.detail, "run limit full");
            }
            other => panic!("expected RunLimitFull, got {other:?}"),
        }
    }

    #[test]
    fn a_recorded_send_refused_for_its_input_becomes_an_invalid_call_with_the_cause() {
        let reason: RecordedNewRunReason = reason_of_refusal(
            CallName::Send,
            NameKind::Task,
            "echo",
            RecordedRunRefusal::InputRefused {
                cause: "not json".to_owned(),
            },
        );
        assert!(
            matches!(reason, RecordedNewRunReason::InvalidCall(ref invalid) if invalid.detail == "not json")
        );
    }

    #[test]
    fn a_zero_window_and_an_empty_reason_are_refused_before_the_core_with_their_own_codes() {
        let window =
            window_wire(CallName::RequestWorkflowEnd, Duration::ZERO).expect_err("a zero window");
        assert_eq!(window.code, InvalidCallCode::DurationOutOfRange);
        assert_eq!(window.field, "window");
        assert!(window_wire(CallName::RequestWorkflowEnd, Duration::from_secs(60)).is_ok());
        let reason =
            operator_reason_text(CallName::PauseWorkflowRun, "").expect_err("an empty reason");
        assert_eq!(reason.field, "reason");
        assert!(operator_reason_text(CallName::PauseWorkflowRun, "for the test").is_ok());
        let as_reason: RecordedRequestEndReason = reason_of_invalid(window);
        assert!(
            matches!(as_reason, RecordedRequestEndReason::InvalidCall(ref invalid) if invalid.code == RecordedRequestEndInvalid::DurationOutOfRange)
        );
    }

    #[test]
    fn a_recorded_signal_or_start_refusal_becomes_a_reason_or_a_key_conflict() {
        let run = Uuid::from_u128(5);
        let ended = signal_or_start_refusal_any(
            CallName::SignalOrStart,
            "greeter",
            RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id: run,
                window_ends_at: None,
            },
        )
        .expect("a reason");
        assert!(matches!(
            from_any::<RecordedSignalOrStartReason>(ended),
            RecordedSignalOrStartReason::KeyRunEndedKeyKeptForever(_)
        ));
        let windowed = signal_or_start_refusal_any(
            CallName::SignalOrStart,
            "greeter",
            RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id: run,
                window_ends_at: Some(instant()),
            },
        )
        .expect("a reason");
        assert!(matches!(
            from_any::<RecordedSignalOrStartReason>(windowed),
            RecordedSignalOrStartReason::KeyRunEndedInsideWindow(_)
        ));
        let conflict = signal_or_start_refusal_any(
            CallName::SignalOrStart,
            "greeter",
            RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::KeyConflict {
                key_digest: Uuid::nil(),
                existing_run_id: run,
                existing: horsies_core::host::ReplayedRunState::Open,
            }),
        );
        assert_eq!(conflict.expect_err("a key conflict is an answer"), run);
    }
}
