//! The recorded sends and starts of a workflow context (`WorkflowContext::send`, `send_keyed`, `start`,
//! `start_keyed`).
//!
//! A durable body journals these calls through the core's context calls (`ContextCall::Send`, `ContextCall::Start`),
//! not through the attempt operations of [`CallRunner`](crate::link::CallRunner): the core answers a recorded call
//! with `RecordedSend` and `RecordedStart`, and a recorded call has no lost reply. What the two paths share is the
//! request that the client builds from the call (`wire::task_target_and_item`, `wire::workflow_target_and_item`, with
//! the run limit, the retention and the checks of every field) and the refs that the answer names (`calls`). The
//! conversion of the shared request to the context's own wire members is here, and nowhere else.

use horsies_core::host::{ContextAnswer, RecordedRunRefusal, RecordedSend, RecordedStart};
use horsies_core::operations::wire::context::calls::WireContextCall;
use horsies_core::operations::wire::context::request_members::{
    DeadlineScopeWire, DeclaredLimitWire, DueWire as ContextDueWire, KeepWire, OnceWire as ContextOnceWire,
    StartDeadlineWire, TaskDeadlineWire as ContextDeadlineWire,
};
use horsies_core::operations::wire::context::requests::{SendCall, StartCall as WireStartCall};
use horsies_core::operations::wire::context::scalars::{Small, StepPriority};
use horsies_core::operations::wire::families::sends::values::{
    DeadlineScope, RunLimitWire, TaskSendDeadline, TaskSendDue, WorkflowStartDeadline,
};
use horsies_core::operations::wire::scalars::Decimal;
use uuid::Uuid;

use crate::calls::reason_of_invalid;
use crate::code_sets::*;
use crate::definitions::{HorsiesError, Once, StartCall, TaskCall, Value};
use crate::durable_calls::DurableInner;
use crate::outcomes::{KeyConflict, KeyedSent, KeyedStarted, Sent, Started};
use crate::reasons::*;
use crate::refusal_map::{from_any, AnyRefusal, FromAnyRefusal};
use crate::runs::{TaskRunRef, WorkflowRunId};
use crate::wire;

fn declared_limit_of(
    call: CallName,
    limit: Option<&RunLimitWire>,
    creating_run: Uuid,
) -> Result<Option<DeclaredLimitWire>, InvalidCall> {
    limit
        .map(|limit| {
            let declared = limit.declared(Some(creating_run));
            Ok(DeclaredLimitWire {
                limit_name: wire::text(call, "limit", &declared.limit_name)?,
                scope: declared.scope.into(),
                limit_key_digest: declared.limit_key_digest,
            })
        })
        .transpose()
}

fn due_of(due: TaskSendDue) -> ContextDueWire {
    match due {
        TaskSendDue::Immediate => ContextDueWire::Immediate {},
        TaskSendDue::At(instant) => ContextDueWire::At { instant },
        TaskSendDue::AfterDelay(delay) => ContextDueWire::AfterDelay {
            delay: horsies_core::operations::wire::scalars::Span::new(delay).unwrap_or_else(|refused| {
                crate::link::defect("recorded delay".to_owned(), format!("the checked delay is refused: {refused}"))
            }),
        },
    }
}

fn once_of(call: CallName, key: &Once) -> Result<ContextOnceWire, InvalidCall> {
    let keep = match key.keep_length() {
        None => KeepWire::Forever {},
        Some(length) => {
            let span = wire::wire_span(call, "key.keep", length)?;
            let micros = crate::link::narrowed::<u128, i64>("key.keep", span.get().as_micros());
            let micros = Decimal::new(micros)
                .map_err(|refused| wire::invalid_call(call, InvalidCallCode::DurationOutOfRange, "key.keep", refused.to_string()))?;
            KeepWire::AfterEnd { micros }
        }
    };
    Ok(ContextOnceWire { key: wire::text(call, "key", key.key())?, keep })
}

fn send_call_of<In: Value, T, E>(
    inner: &DurableInner,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
) -> Result<SendCall, InvalidCall> {
    let name = CallName::Send;
    let (_target, item) = wire::task_target_and_item(&inner.specs, call, key, name)?;
    let max_attempts = inner
        .specs
        .task(call.task_name())
        .map(|spec| crate::link::narrowed::<u32, i16>("max_attempts", spec.max_attempts))
        .unwrap_or(1);
    let priority = item.priority.map(|priority| crate::link::narrowed::<i64, i16>("priority", priority.get())).unwrap_or(50);
    let deadline = match call.options().deadline.as_ref() {
        None => None,
        Some(deadline) => Some(match wire::task_send_deadline_of(name, deadline)? {
            TaskSendDeadline::AfterDue { duration, scope } => ContextDeadlineWire::AfterDue {
                duration: wire::wire_span(name, "deadline", duration)?,
                scope: scope_of(scope),
            },
            TaskSendDeadline::At { instant, scope } => ContextDeadlineWire::At { instant, scope: scope_of(scope) },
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
        declared_run_limit: declared_limit_of(name, item.run_limit.as_ref(), inner.handle.workflow_run_id())?,
        trace: None,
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
    let name = CallName::Start;
    let parts = call.start_parts();
    let (_target, item) = wire::workflow_target_and_item(&inner.specs, call, key, name)?;
    let version = crate::link::narrowed::<u16, i16>("version", parts.version);
    let deadline = match item.deadline.0 {
        WorkflowStartDeadline::OfVersion => StartDeadlineWire::OfVersion {},
        WorkflowStartDeadline::At(instant) => StartDeadlineWire::At { instant },
        WorkflowStartDeadline::AfterDue(duration) => {
            StartDeadlineWire::AfterDue { duration: wire::wire_span(name, "deadline", duration)? }
        }
    };
    Ok(WireStartCall {
        workflow_run_id: None,
        workflow_name: wire::text(name, "workflow", parts.name)?,
        version: Some(Small(version)),
        priority_override: item.priority.map(|priority| StepPriority(crate::link::narrowed::<i64, i16>("priority", priority.get()))),
        retention: item.retention,
        plain_input: item.input,
        due: due_of(item_due(&item.due)),
        deadline,
        once: key.map(|key| once_of(name, key)).transpose()?,
        declared_run_limit: declared_limit_of(name, item.run_limit.as_ref(), inner.handle.workflow_run_id())?,
        trace: None,
        started_at: None,
    })
}

fn item_due(due: &horsies_core::operations::wire::families::sends::values::DueWire) -> TaskSendDue {
    due.0.clone()
}

/// The refusal of a recorded send or start as the reason of the recorded call. A key conflict is not here: it is an
/// answer of the keyed calls, and an unkeyed recorded call never gets it.
fn reason_of_refusal<N: FromAnyRefusal>(
    call: CallName,
    kind: NameKind,
    name: &str,
    limit: Option<(&str, u32)>,
    refusal: RecordedRunRefusal,
) -> N {
    let subject = ReasonSubject { call, target: Some(ReasonTarget::Named(NamedTarget { kind, name: name.to_owned() })) };
    match refusal {
        RecordedRunRefusal::RunLimitFull { .. } => {
            let (limit, max_open) = limit.unwrap_or(("", 0));
            from_any(AnyRefusal::RunLimitFull(RunLimitFull {
                limit: limit.to_owned(),
                max_open,
                subject,
                detail: "the run limit of the call is full".to_owned(),
            }))
        }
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

fn unexpected_answer(call: CallName, answer: &ContextAnswer) -> ! {
    crate::link::defect(format!("{call:?}"), format!("the core answered a recorded call with {answer:?}"))
}

/// `WorkflowContext::send`.
pub(crate) async fn send<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
    let name = CallName::Send;
    let wire_call = send_call_of(inner, &call, None).map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let answer = inner.dispatch_named(name, WireContextCall::Send(wire_call)).await.map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    match answer {
        ContextAnswer::Sent(RecordedSend::Sent { task_run_id, .. }) => {
            Ok(Sent { run: crate::calls::task_ref_of_core(call.task_name(), task_run_id), already_sent: false })
        }
        ContextAnswer::Sent(RecordedSend::KeyReplayed { task_run_id, .. }) => {
            Ok(Sent { run: crate::calls::task_ref_of_core(call.task_name(), task_run_id), already_sent: true })
        }
        ContextAnswer::Sent(RecordedSend::Refused(refusal)) => Err(reason_of_refusal(
            name,
            NameKind::Task,
            call.task_name(),
            task_limit(inner, call.task_name()),
            refusal,
        )),
        other => unexpected_answer(name, &other),
    }
}

/// `WorkflowContext::send_keyed`.
pub(crate) async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    key: Once,
) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
    let name = CallName::Send;
    let wire_call = send_call_of(inner, &call, Some(&key)).map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let answer =
        inner.dispatch_named(name, WireContextCall::Send(wire_call)).await.map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    match answer {
        ContextAnswer::Sent(RecordedSend::Sent { task_run_id, .. }) => Ok(KeyedSent::Sent(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: false,
        })),
        ContextAnswer::Sent(RecordedSend::KeyReplayed { task_run_id, .. }) => Ok(KeyedSent::Sent(Sent {
            run: crate::calls::task_ref_of_core(call.task_name(), task_run_id),
            already_sent: true,
        })),
        ContextAnswer::Sent(RecordedSend::Refused(RecordedRunRefusal::KeyConflict { existing_run_id, .. })) => {
            Ok(KeyedSent::KeyConflict(KeyConflict { run: crate::calls::task_ref_of_core(call.task_name(), existing_run_id) }))
        }
        ContextAnswer::Sent(RecordedSend::Refused(refusal)) => Err(reason_of_refusal(
            name,
            NameKind::Task,
            call.task_name(),
            task_limit(inner, call.task_name()),
            refusal,
        )),
        other => unexpected_answer(name, &other),
    }
}

fn task_limit<'a>(inner: &'a DurableInner, task: &str) -> Option<(&'a str, u32)> {
    inner
        .specs
        .task(task)
        .and_then(|spec| spec.run_limit.as_ref())
        .map(|limit| (limit.name, limit.initial_max_open))
}

fn workflow_limit<'a>(inner: &'a DurableInner, name: &str, version: u16) -> Option<(&'a str, u32)> {
    inner
        .specs
        .workflow(name, version)
        .and_then(|spec| spec.run_limit.as_ref())
        .map(|limit| (limit.name, limit.initial_max_open))
}

/// `WorkflowContext::start`.
pub(crate) async fn start<S: StartCall>(inner: &DurableInner, call: S) -> Result<Started<S::Run>, RecordedNewRunReason> {
    let name = CallName::Start;
    let wire_call = start_call_of(inner, &call, None).map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let answer = inner.dispatch_named(name, WireContextCall::Start(wire_call)).await.map_err(reason_of_invalid::<RecordedNewRunReason>)?;
    let parts = call.start_parts();
    match answer {
        ContextAnswer::Started(RecordedStart::Started { workflow_run_id, .. }) => {
            Ok(Started { run: call.run_of(workflow_id_of_core(workflow_run_id)), already_started: false })
        }
        ContextAnswer::Started(RecordedStart::KeyReplayed { workflow_run_id, .. }) => {
            Ok(Started { run: call.run_of(workflow_id_of_core(workflow_run_id)), already_started: true })
        }
        ContextAnswer::Started(RecordedStart::Refused(refusal)) => Err(reason_of_refusal(
            name,
            NameKind::Workflow,
            parts.name,
            workflow_limit(inner, parts.name, parts.version),
            refusal,
        )),
        other => unexpected_answer(name, &other),
    }
}

/// `WorkflowContext::start_keyed`.
pub(crate) async fn start_keyed<S: StartCall>(
    inner: &DurableInner,
    call: S,
    key: Once,
) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
    let name = CallName::Start;
    let wire_call = start_call_of(inner, &call, Some(&key)).map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let answer =
        inner.dispatch_named(name, WireContextCall::Start(wire_call)).await.map_err(reason_of_invalid::<RecordedKeyedNewRunReason>)?;
    let parts = call.start_parts();
    match answer {
        ContextAnswer::Started(RecordedStart::Started { workflow_run_id, .. }) => Ok(KeyedStarted::Started(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: false,
        })),
        ContextAnswer::Started(RecordedStart::KeyReplayed { workflow_run_id, .. }) => Ok(KeyedStarted::Started(Started {
            run: call.run_of(workflow_id_of_core(workflow_run_id)),
            already_started: true,
        })),
        ContextAnswer::Started(RecordedStart::Refused(RecordedRunRefusal::KeyConflict { existing_run_id, .. })) => {
            Ok(KeyedStarted::KeyConflict(KeyConflict { run: call.run_of(workflow_id_of_core(existing_run_id)) }))
        }
        ContextAnswer::Started(RecordedStart::Refused(refusal)) => Err(reason_of_refusal(
            name,
            NameKind::Workflow,
            parts.name,
            workflow_limit(inner, parts.name, parts.version),
            refusal,
        )),
        other => unexpected_answer(name, &other),
    }
}

fn workflow_id_of_core(id: Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))
}
