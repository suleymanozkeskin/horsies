//! The requests of the core, made from the v9 calls.
//!
//! This module is the one place where the client fills the request types of the core (`Int`, `Text`, `UserJson`,
//! the wire values). A change of how the core makes its scalars changes the helpers at the top of this file and
//! nothing else. Every value is checked by the core in `ClientCore::build`, which reads the request back: a value
//! outside its bound is an `InvalidCall`, never a panic.

use std::any::Any;

use horsies_core::operations::wire::families::reads::MaxWait;
use horsies_core::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest, SendTaskRequest,
    SignalOrStartWorkflowRequest, SignalWire, SignalWorkflowRequest, StartWorkflowBatchRequest,
    StartWorkflowRequest, TaskItem, TaskPriority, TaskTarget, WakeUpPriority, WorkflowItem,
    WorkflowTarget, WorkflowVersion,
};
use horsies_core::operations::wire::families::sends::values::{
    DeadlineScope, DueWire, OnceWire, PayloadWire, RetentionDays, RetentionWire, RunLimitWire,
    SendOnce, TaskDeadlineWire, TaskSendDeadline, TaskSendDue, WorkflowDeadlineWire,
    WorkflowStartDeadline,
};
use horsies_core::operations::wire::scalars::{
    micros_of_instant, Int, Items, Span, Text, UserJson,
};
use horsies_core::operations::wire::shape::JSON_INTEGER_MAXIMUM;
use horsies_core::refusal::RegisteredName;

use crate::definitions::{Deadline, Once, SignalCall, TaskCall, Value, WorkflowCall};
use crate::registry::{Bound, CallSpecs, KeyFn, RunLimitData, ScopeData};
use crate::results::{CallName, InvalidCall, InvalidCallCode, RefusalSubject};
use crate::runs::WorkflowRunRef;

// ---------------------------------------------------------------------------------------------------------------------
// The scalars of the core, in one place
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn int<const MIN: i64, const MAX: i64>(
    call: CallName,
    field: &str,
    value: i64,
) -> Result<Int<MIN, MAX>, InvalidCall> {
    Int::new(value).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

pub(crate) fn text<const MAX: usize>(
    call: CallName,
    field: &str,
    value: &str,
) -> Result<Text<MAX>, InvalidCall> {
    Text::new(value.to_owned()).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

pub(crate) fn user_json(
    call: CallName,
    field: &str,
    bytes: Vec<u8>,
) -> Result<UserJson, InvalidCall> {
    let text = String::from_utf8(bytes).map_err(|cause| {
        invalid_call(
            call,
            InvalidCallCode::InputRefused,
            field,
            cause.to_string(),
        )
    })?;
    UserJson::new(text).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

pub(crate) fn max_wait(call: CallName, wait: std::time::Duration) -> Result<MaxWait, InvalidCall> {
    MaxWait::new(wait).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            "max_wait",
            refused.to_string(),
        )
    })
}

pub(crate) fn retention_wire(
    call: CallName,
    retention: crate::definitions::Retention,
) -> Result<RetentionWire, InvalidCall> {
    match retention.period_days() {
        None => Ok(RetentionWire::Forever),
        Some(days) => {
            let days_i16 = i16::try_from(days).map_err(|_| {
                invalid_call(
                    call,
                    InvalidCallCode::CountOutOfRange,
                    "retention",
                    format!("{days} days is outside the retention bound"),
                )
            })?;
            let checked = RetentionDays::new(days_i16).map_err(|refused| {
                invalid_call(
                    call,
                    crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
                    "retention",
                    refused.to_string(),
                )
            })?;
            Ok(RetentionWire::Days(checked))
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The requests that the core gives no constructor for
// ---------------------------------------------------------------------------------------------------------------------

/// The members of a request whose record has no public constructor. The record is read from them by the reader of the
/// wire, which checks every v9 bound; a value outside its bound is an `InvalidCall`, a shape of the request that the
/// reader does not know is a defect of this client.
pub(crate) struct Args {
    members: serde_json::Map<String, serde_json::Value>,
    out: horsies_core::operations::wire::WireOut,
}

impl Args {
    pub(crate) fn new() -> Args {
        Args {
            members: serde_json::Map::new(),
            out: horsies_core::operations::wire::WireOut::new(),
        }
    }

    /// A member that is a plain JSON value (a text, a number, `null`).
    pub(crate) fn plain(mut self, name: &str, value: serde_json::Value) -> Args {
        self.members.insert(name.to_owned(), value);
        self
    }

    /// A member that the core writes in its wire form.
    pub(crate) fn typed<W: horsies_core::operations::wire::WriteWire>(
        mut self,
        name: &str,
        value: &W,
    ) -> Args {
        let written = value.write(&mut self.out);
        self.members.insert(name.to_owned(), written);
        self
    }

    /// A member that is a user value of the wire (a JSON text in a value slot).
    pub(crate) fn user_value(mut self, name: &str, bytes: &[u8]) -> Args {
        let slot = self.out.slot(bytes);
        self.members.insert(name.to_owned(), slot);
        self
    }

    /// The member `key` of a run limit list: the value of the key field of the input (a JSON text or integer).
    pub(crate) fn limit_key_value(mut self, value: &serde_json::Value) -> Args {
        let slot = self.out.slot(value.to_string().as_bytes());
        self.members.insert(
            "key".to_owned(),
            serde_json::json!({"kind": "input_value", "value": slot}),
        );
        self
    }

    /// The member `key` of a run limit list: the runs that one run created.
    pub(crate) fn limit_key_run(mut self, run: &horsies_core::refusal::RunId) -> Args {
        let written = horsies_core::operations::wire::WriteWire::write(run, &mut self.out);
        self.members.insert(
            "key".to_owned(),
            serde_json::json!({"kind": "creating_run", "run": written}),
        );
        self
    }

    /// Reads the request record `R` of `call` from the members.
    pub(crate) fn read<R: horsies_core::operations::wire::ReadWire>(
        self,
        call: CallName,
    ) -> Result<R, InvalidCall> {
        use horsies_core::operations::wire::{ReadFailure, Reader, ValueArea};
        let args = serde_json::Value::Object(self.members);
        let values = self.out.into_values();
        match R::read(&Reader::root(&args, ValueArea::new(&values))) {
            Ok(request) => Ok(request),
            Err(ReadFailure::Value(refused)) => Err(InvalidCall {
                code: crate::mirror::invalid_call_code_of_core(refused.code),
                field: refused.field.map_or_else(
                    || "request".to_owned(),
                    |field| field.text(horsies_core::client::ClientFamily::Rust),
                ),
                subject: RefusalSubject { call, target: None },
                detail: refused.detail,
            }),
            Err(ReadFailure::Shape(shape)) => crate::link::defect(
                format!("{call:?}"),
                format!("the request of the client does not read: {shape:?}"),
            ),
        }
    }
}

/// An integer of a request, in the bound that its type names.
pub(crate) fn int_of<const MIN: i64, const MAX: i64>(
    call: CallName,
    field: &str,
    value: i64,
) -> Result<Int<MIN, MAX>, InvalidCall> {
    int(call, field, value)
}

/// The items of a batch request, in the bound of the wire.
pub(crate) fn items<T, const MAX: usize>(
    call: CallName,
    field: &str,
    items: Vec<T>,
) -> Result<Items<T, MAX>, InvalidCall> {
    Items::new(items).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

/// The member `expected` of a command: the name of the definition that the ref of the call names, or `null` for a ref
/// that names none (`of_id`).
pub(crate) fn expected_member(name: &str) -> serde_json::Value {
    match name.is_empty() {
        true => serde_json::Value::Null,
        false => serde_json::Value::String(name.to_owned()),
    }
}

/// The core id of a run of either kind.
pub(crate) fn core_run_id(run: &crate::results::RunId) -> horsies_core::refusal::RunId {
    match run {
        crate::results::RunId::Task(id) => horsies_core::refusal::RunId::Task(id.to_core()),
        crate::results::RunId::Workflow(id) => horsies_core::refusal::RunId::Workflow(id.to_core()),
    }
}

/// A length of time that the wire holds. Nothing is cut off or replaced.
///
/// Errors: `InvalidCall` with `DURATION_NOT_WHOLE_MICROSECONDS` for a part below one microsecond, and with
/// `DURATION_OUT_OF_RANGE` for a length above the wire range. Pure.
pub(crate) fn wire_span(
    call: CallName,
    field: &str,
    duration: std::time::Duration,
) -> Result<Span<JSON_INTEGER_MAXIMUM>, InvalidCall> {
    Span::new(duration).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

/// An instant that the wire holds. Nothing is cut off or replaced.
///
/// Errors: `InvalidCall` with `TIME_NOT_WHOLE_MICROSECONDS` for a part below one microsecond, `TIME_BEFORE_MINIMUM`
/// before the Unix epoch, and `DUE_TIME_OVER_MAXIMUM` above the wire range. Pure.
pub(crate) fn wire_instant(
    call: CallName,
    field: &str,
    instant: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, InvalidCall> {
    micros_of_instant(instant)
        .map(|_| instant)
        .map_err(|refused| {
            invalid_call(
                call,
                crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
                field,
                refused.to_string(),
            )
        })
}

/// A length of time as the JSON integer of microseconds that the wire holds.
///
/// Errors: the refusals of [`wire_span`]. Pure.
pub(crate) fn duration_micros(
    call: CallName,
    field: &str,
    duration: std::time::Duration,
) -> Result<serde_json::Value, InvalidCall> {
    let span = wire_span(call, field, duration)?;
    Ok(serde_json::Value::from(crate::link::narrowed::<u128, u64>(
        field,
        span.get().as_micros(),
    )))
}

/// A time bound whose length or instant the wire holds.
///
/// Errors: the refusals of [`wire_span`] and [`wire_instant`]. Pure.
pub(crate) fn wire_bound(call: CallName, field: &str, bound: Bound) -> Result<Bound, InvalidCall> {
    match bound {
        Bound::After(duration) => {
            wire_span(call, field, duration).map(|span| Bound::After(span.get()))
        }
        Bound::At(instant) => wire_instant(call, field, instant).map(Bound::At),
    }
}

/// A count of the core as the 32-bit count of v9. A count above 32 bits is a defect of the call: v9 has no value
/// for it.
pub(crate) fn count_u32(call: CallName, field: &str, count: u64) -> u32 {
    match u32::try_from(count) {
        Ok(count) => count,
        Err(_) => crate::link::defect(
            format!("{call:?}"),
            format!("{field} is {count}, above the 32 bits that v9 holds"),
        ),
    }
}

/// The operator reason of a command, checked by the core type.
pub(crate) fn operator_reason(
    call: CallName,
    reason: &str,
) -> Result<horsies_core::operations::commands::types::OperatorReason, InvalidCall> {
    horsies_core::operations::commands::types::OperatorReason::new(reason.to_owned()).map_err(
        |refused| {
            let (code, field) = refused.invalid_call();
            invalid_call(
                call,
                crate::mirror::invalid_call_code_of_core(code),
                &field.text(horsies_core::client::ClientFamily::Rust),
                refused.to_string(),
            )
        },
    )
}

// ---------------------------------------------------------------------------------------------------------------------
// Refusals of a call that fails before it reaches the core
// ---------------------------------------------------------------------------------------------------------------------

/// The `InvalidCall` of `call` for the argument `field`.
pub(crate) fn invalid_call(
    call: CallName,
    code: InvalidCallCode,
    field: &str,
    detail: impl Into<String>,
) -> InvalidCall {
    InvalidCall {
        code,
        field: field.to_owned(),
        subject: RefusalSubject { call, target: None },
        detail: detail.into(),
    }
}

pub(crate) fn registered_name(
    call: CallName,
    field: &str,
    name: &str,
) -> Result<RegisteredName, InvalidCall> {
    RegisteredName::new(name.to_owned()).map_err(|refused| {
        invalid_call(
            call,
            InvalidCallCode::NameInvalid,
            field,
            refused.to_string(),
        )
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// A task send
// ---------------------------------------------------------------------------------------------------------------------

fn once_wire(call: CallName, key: &Once) -> Result<OnceWire, InvalidCall> {
    let once = match key.keep() {
        None => SendOnce::forever(key.key()),
        Some(keep) => {
            let span = wire_span(call, "key.keep", keep)?;
            let micros = crate::link::narrowed::<u128, u64>("key.keep", span.get().as_micros());
            SendOnce::from_micros(key.key(), micros)
        }
    };
    match once {
        Ok(once) => Ok(OnceWire(once)),
        Err(
            horsies_core::operations::wire::families::sends::values::SendOnceError::KeepOverflow {
                ..
            },
        ) => Err(invalid_call(
            call,
            InvalidCallCode::DurationOutOfRange,
            "key.keep",
            "key window is above the maximum",
        )),
        Err(refused) => Err(invalid_call(
            call,
            InvalidCallCode::TextSizeOutOfRange,
            "key",
            refused.to_string(),
        )),
    }
}

/// The deadline of a task call as the core holds it.
///
/// Errors: the refusals of [`wire_bound`] for the field `deadline`. Pure.
pub(crate) fn task_send_deadline_of(
    call: CallName,
    deadline: &Deadline,
) -> Result<TaskSendDeadline, InvalidCall> {
    let scope = match deadline.covers_every_attempt() {
        true => DeadlineScope::BeforeEveryAttempt,
        false => DeadlineScope::BeforeFirstAttempt,
    };
    Ok(match wire_bound(call, "deadline", deadline.start_by())? {
        Bound::After(duration) => TaskSendDeadline::AfterDue { duration, scope },
        Bound::At(instant) => TaskSendDeadline::At { instant, scope },
    })
}

fn deadline_wire(call: CallName, deadline: &Deadline) -> Result<TaskDeadlineWire, InvalidCall> {
    task_send_deadline_of(call, deadline).map(TaskDeadlineWire)
}

fn due_wire(call: CallName, delay: Option<Bound>) -> Result<DueWire, InvalidCall> {
    let due = match delay {
        None => TaskSendDue::Immediate,
        Some(bound) => match wire_bound(call, "delay", bound)? {
            Bound::After(delay) => TaskSendDue::AfterDelay(delay),
            Bound::At(instant) => TaskSendDue::At(instant),
        },
    };
    Ok(DueWire(due))
}

/// The length of a workflow deadline as the core holds it.
///
/// Errors: the refusals of [`wire_span`] for the field `deadline`. Pure.
pub(crate) fn workflow_start_deadline_of(
    call: CallName,
    after: Option<std::time::Duration>,
) -> Result<WorkflowStartDeadline, InvalidCall> {
    match after {
        Some(after) => wire_span(call, "deadline", after)
            .map(|span| WorkflowStartDeadline::AfterDue(span.get())),
        None => Ok(WorkflowStartDeadline::OfVersion),
    }
}

pub(crate) fn run_limit_wire_of(
    call: CallName,
    subject_field: &str,
    limit: Option<&RunLimitData>,
    input: &dyn Any,
) -> Result<Option<RunLimitWire>, InvalidCall> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let name = registered_name(call, subject_field, limit.name)?;
    Ok(Some(match &limit.scope {
        ScopeData::WholeLimit => RunLimitWire::Whole { limit: name },
        ScopeData::CreatingRun => RunLimitWire::CreatingRun { limit: name },
        ScopeData::InputField { field, key } => {
            let value = match key {
                KeyFn::Text(key) => key(input).map(|text| serde_json::to_vec(&text)),
                KeyFn::Int(key) => key(input).map(|number| serde_json::to_vec(&number)),
            };
            let bytes = match value {
                Some(Ok(bytes)) => bytes,
                Some(Err(cause)) => {
                    return Err(invalid_call(
                        call,
                        InvalidCallCode::InputRefused,
                        "input",
                        cause.to_string(),
                    ))
                }
                None => {
                    return Err(invalid_call(
                        call,
                        InvalidCallCode::InputRefused,
                        "input",
                        "the run limit key reads another input type",
                    ))
                }
            };
            RunLimitWire::InputField {
                limit: name,
                field: text(call, "input", field)?,
                value: user_json(call, "input", bytes)?,
            }
        }
    }))
}

/// The target and the item of the send of `call`, with the idempotency key `key` when it has one.
///
/// Errors: `InvalidCall` for an input that does not encode, a key window outside bounds, or a name that
/// the core refuses.
pub(crate) fn task_target_and_item<In: 'static, T, E>(
    specs: &CallSpecs,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<(TaskTarget, TaskItem), InvalidCall> {
    let entry = specs.task(call.task_name());
    let options = call.options();
    let input = match call.encoded_input() {
        Ok(bytes) => user_json(name_of_call, "input", bytes.clone())?,
        Err(cause) => {
            return Err(invalid_call(
                name_of_call,
                InvalidCallCode::InputRefused,
                "input",
                cause.clone(),
            ))
        }
    };
    let (retention, run_limit) = match entry {
        Some(entry) => (
            options.retention.unwrap_or(entry.retention),
            run_limit_wire_of(
                name_of_call,
                "task",
                entry.run_limit.as_ref(),
                call.input() as &dyn Any,
            )?,
        ),
        None => (
            options
                .retention
                .unwrap_or(crate::definitions::Retention::forever()),
            None,
        ),
    };
    let priority: Option<TaskPriority> = options
        .priority
        .map(|priority| int(name_of_call, "priority", i64::from(priority)))
        .transpose()?;
    let queue = options
        .queue
        .map(|queue| text(name_of_call, "queue", queue.name()))
        .transpose()?;
    let retention = retention_wire(name_of_call, retention)?;
    let target = TaskTarget {
        name: registered_name(name_of_call, "task", call.task_name())?,
    };
    let item = TaskItem {
        input,
        priority,
        queue,
        retention,
        due: due_wire(name_of_call, options.delay)?,
        deadline: options
            .deadline
            .as_ref()
            .map(|deadline| deadline_wire(name_of_call, deadline))
            .transpose()?,
        key: key.map(|key| once_wire(name_of_call, key)).transpose()?,
        run_limit,
        sent_at: None,
        run: None,
    };
    Ok((target, item))
}

/// The request of the core for the send of `call`, with the idempotency key `key` when it has one.
pub(crate) fn send_task_request<In: 'static, T, E>(
    specs: &CallSpecs,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<SendTaskRequest, InvalidCall> {
    let (task, item) = task_target_and_item(specs, call, key, name_of_call)?;
    Ok(SendTaskRequest {
        task,
        trace: None,
        item,
    })
}

/// The request of the core for the send of a batch of `calls`, each with its key. Every item names the task of the
/// first one.
pub(crate) fn send_task_batch_request<In: 'static, T, E>(
    specs: &CallSpecs,
    calls: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<SendTaskBatchRequest, InvalidCall> {
    let call_name = CallName::SendBatch;
    let mut target = None;
    let mut items = Vec::with_capacity(calls.len());
    for (call, key) in calls {
        if let Some(first) = calls.first() {
            if first.0.task_name() != call.task_name() {
                return Err(invalid_call(
                    call_name,
                    InvalidCallCode::BatchItemOfAnotherDefinition,
                    "items",
                    "every item of a batch is a call of one task",
                ));
            }
        }
        let (item_target, item) = task_target_and_item(specs, call, *key, call_name)?;
        target.get_or_insert(item_target);
        items.push(item);
    }
    match target {
        Some(task) => Ok(SendTaskBatchRequest {
            task,
            trace: None,
            items: crate::wire::items(call_name, "items", items)?,
        }),
        None => Err(invalid_call(
            call_name,
            InvalidCallCode::CountOutOfRange,
            "items",
            "a batch holds 1 to 1,000 items",
        )),
    }
}

/// The target and item of starting `call`, with optional idempotency key `key`.
pub(crate) fn workflow_target_and_item<In: 'static, T, E>(
    specs: &CallSpecs,
    call: &WorkflowCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<(WorkflowTarget, WorkflowItem), InvalidCall> {
    let entry = specs.workflow(call.workflow_name(), call.workflow_version());
    let options = call.options();
    let input = match call.encoded_input() {
        Ok(bytes) => user_json(name_of_call, "input", bytes.clone())?,
        Err(cause) => {
            return Err(invalid_call(
                name_of_call,
                InvalidCallCode::InputRefused,
                "input",
                cause.clone(),
            ))
        }
    };
    let (retention, run_limit) = match entry {
        Some(entry) => (
            options.retention.unwrap_or(entry.retention),
            run_limit_wire_of(
                name_of_call,
                "workflow",
                entry.run_limit.as_ref(),
                call.input() as &dyn Any,
            )?,
        ),
        None => (
            options
                .retention
                .unwrap_or(crate::definitions::Retention::forever()),
            None,
        ),
    };
    let priority: Option<WakeUpPriority> = options
        .priority
        .map(|priority| int(name_of_call, "priority", i64::from(priority)))
        .transpose()?;
    let version: WorkflowVersion =
        int(name_of_call, "version", i64::from(call.workflow_version()))?;
    let retention = retention_wire(name_of_call, retention)?;
    let target = WorkflowTarget {
        name: registered_name(name_of_call, "workflow", call.workflow_name())?,
        version: Some(version),
    };
    let deadline =
        WorkflowDeadlineWire(workflow_start_deadline_of(name_of_call, options.deadline)?);
    let item = WorkflowItem {
        input,
        priority,
        retention,
        due: due_wire(name_of_call, options.delay)?,
        deadline,
        key: key.map(|key| once_wire(name_of_call, key)).transpose()?,
        run_limit,
        started_at: None,
        run: None,
    };
    Ok((target, item))
}

pub(crate) fn start_workflow_request<In: 'static, T, E>(
    specs: &CallSpecs,
    call: &WorkflowCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<StartWorkflowRequest, InvalidCall> {
    let (workflow, item) = workflow_target_and_item(specs, call, key, name_of_call)?;
    Ok(StartWorkflowRequest {
        workflow,
        trace: None,
        item,
    })
}

pub(crate) fn start_workflow_batch_request<In: 'static, T, E>(
    specs: &CallSpecs,
    calls: &[(&WorkflowCall<In, T, E>, Option<&Once>)],
) -> Result<StartWorkflowBatchRequest, InvalidCall> {
    let call_name = CallName::StartBatch;
    let mut target = None;
    let mut items = Vec::with_capacity(calls.len());
    for (call, key) in calls {
        if let Some(first) = calls.first() {
            if first.0.workflow_name() != call.workflow_name()
                || first.0.workflow_version() != call.workflow_version()
            {
                return Err(invalid_call(
                    call_name,
                    InvalidCallCode::BatchItemOfAnotherDefinition,
                    "items",
                    "every item of a batch is a call of one workflow version",
                ));
            }
        }
        let (item_target, item) = workflow_target_and_item(specs, call, *key, call_name)?;
        target.get_or_insert(item_target);
        items.push(item);
    }
    match target {
        Some(workflow) => Ok(StartWorkflowBatchRequest {
            workflow,
            trace: None,
            items: crate::wire::items(call_name, "items", items)?,
        }),
        None => Err(invalid_call(
            call_name,
            InvalidCallCode::CountOutOfRange,
            "items",
            "a batch holds 1 to 1,000 items",
        )),
    }
}

pub(crate) fn signal_wire<P: Value, R>(
    call: CallName,
    signal: SignalCall<P, R>,
) -> Result<SignalWire, InvalidCall> {
    let (name, payload, match_key, dedup_key) = signal.parts();
    let payload_text = serde_json::to_string(&payload).map_err(|cause| {
        invalid_call(
            call,
            InvalidCallCode::PayloadRefused,
            "signal",
            cause.to_string(),
        )
    })?;
    let payload = PayloadWire::new(payload_text).map_err(|refused| {
        invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            "signal",
            refused.to_string(),
        )
    })?;
    Ok(SignalWire {
        name: text(call, "signal", name)?,
        payload,
        match_key: match_key
            .as_deref()
            .map(|k| text(call, "match_key", k))
            .transpose()?,
        dedup_key: dedup_key
            .as_deref()
            .map(|k| text(call, "dedup_key", k))
            .transpose()?,
    })
}

pub(crate) fn signal_workflow_request<In, T, E, P: Value, R>(
    run: &WorkflowRunRef<In, T, E>,
    signal: SignalCall<P, R>,
) -> Result<SignalWorkflowRequest, InvalidCall> {
    let call = CallName::Signal;
    let workflow = registered_name(call, "run", run.workflow_name())?;
    let signal = signal_wire(call, signal)?;
    Ok(SignalWorkflowRequest {
        run: run.id().to_core(),
        workflow,
        signal,
        request: None,
    })
}

pub(crate) fn signal_or_start_request<In: 'static, T, E, P: Value, R>(
    specs: &CallSpecs,
    call: &WorkflowCall<In, T, E>,
    key: &Once,
    signal: SignalCall<P, R>,
) -> Result<SignalOrStartWorkflowRequest, InvalidCall> {
    let call_name = CallName::SignalOrStart;
    let (workflow, item) = workflow_target_and_item(specs, call, Some(key), call_name)?;
    let signal = signal_wire(call_name, signal)?;
    Ok(SignalOrStartWorkflowRequest {
        workflow,
        trace: None,
        item,
        signal,
    })
}

pub(crate) fn rerun_task_request<In, T, E>(
    source: &crate::runs::TaskRunRef<In, T, E>,
    key: Option<&Once>,
    reason: &str,
) -> Result<RerunTaskRunRequest, InvalidCall> {
    let call = CallName::Rerun;
    let reason = text(call, "reason", reason)?;
    let key = match key {
        Some(key) => Some(once_wire(call, key)?),
        None => None,
    };
    Ok(RerunTaskRunRequest {
        source: source.id().to_core(),
        reason,
        key,
        trace: None,
        run: None,
    })
}

pub(crate) fn rerun_workflow_request<In, T, E>(
    source: &WorkflowRunRef<In, T, E>,
    key: Option<&Once>,
    reason: &str,
) -> Result<RerunWorkflowRunRequest, InvalidCall> {
    let call = CallName::Rerun;
    let reason = text(call, "reason", reason)?;
    let key = match key {
        Some(key) => Some(once_wire(call, key)?),
        None => None,
    };
    Ok(RerunWorkflowRunRequest {
        source: source.id().to_core(),
        reason,
        key,
        trace: None,
        run: None,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::{DateTime, TimeZone, Utc};

    use super::*;
    use crate::definitions::Deadline;

    const CALL: CallName = CallName::Send;

    fn code_of<A: std::fmt::Debug>(refused: Result<A, InvalidCall>) -> InvalidCallCode {
        match refused {
            Err(invalid) => invalid.code,
            Ok(accepted) => panic!("the value was accepted: {accepted:?}"),
        }
    }

    fn above_wire_range() -> Duration {
        let micros = u64::try_from(JSON_INTEGER_MAXIMUM).expect("the maximum is positive") + 1;
        Duration::from_micros(micros)
    }

    fn instant_with_nanos(nanos: u32) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000, nanos)
            .single()
            .expect("a valid instant")
    }

    #[test]
    fn duration_micros_writes_a_whole_microsecond_length() {
        let written = duration_micros(CALL, "window", Duration::from_micros(1_500_000));
        assert_eq!(written.expect("accepted"), serde_json::json!(1_500_000_u64));
    }

    #[test]
    fn duration_micros_refuses_a_part_below_one_microsecond() {
        let refused = duration_micros(CALL, "window", Duration::new(1, 1_500));
        assert_eq!(
            code_of(refused),
            InvalidCallCode::DurationNotWholeMicroseconds
        );
    }

    #[test]
    fn duration_micros_refuses_a_length_above_the_wire_range() {
        let refused = duration_micros(CALL, "window", above_wire_range());
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    #[test]
    fn duration_micros_refuses_a_whole_second_length_over_64_bits_of_microseconds() {
        let refused = duration_micros(CALL, "window", Duration::from_secs(u64::MAX));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    #[test]
    fn wire_instant_keeps_a_whole_microsecond_instant() {
        let instant = instant_with_nanos(123_456_000);
        assert_eq!(
            wire_instant(CALL, "delay", instant).expect("accepted"),
            instant
        );
    }

    #[test]
    fn wire_instant_refuses_a_part_below_one_microsecond() {
        let refused = wire_instant(CALL, "delay", instant_with_nanos(123_456_789));
        assert_eq!(code_of(refused), InvalidCallCode::TimeNotWholeMicroseconds);
    }

    #[test]
    fn a_task_deadline_of_a_length_with_a_part_below_one_microsecond_is_refused() {
        let deadline = Deadline::first_attempt(Duration::new(5, 7));
        let refused = task_send_deadline_of(CALL, &deadline);
        assert_eq!(
            code_of(refused),
            InvalidCallCode::DurationNotWholeMicroseconds
        );
    }

    #[test]
    fn a_task_deadline_of_an_instant_with_a_part_below_one_microsecond_is_refused() {
        let deadline = Deadline::every_attempt(instant_with_nanos(1));
        let refused = task_send_deadline_of(CALL, &deadline);
        assert_eq!(code_of(refused), InvalidCallCode::TimeNotWholeMicroseconds);
    }

    #[test]
    fn a_delay_above_the_wire_range_is_refused() {
        let refused = due_wire(CALL, Some(Bound::After(above_wire_range())));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    #[test]
    fn a_key_window_with_a_part_below_one_microsecond_is_refused() {
        let refused = once_wire(CALL, &Once::new("key", Duration::new(1, 1)));
        assert_eq!(
            code_of(refused),
            InvalidCallCode::DurationNotWholeMicroseconds
        );
    }

    #[test]
    fn a_workflow_deadline_above_the_wire_range_is_refused() {
        let refused = workflow_start_deadline_of(CALL, Some(above_wire_range()));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }
}
