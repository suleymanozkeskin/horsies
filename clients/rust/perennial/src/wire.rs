//! The requests of the core, made from the calls: the scalars, the time and key helpers, and the request members.
//! The builders of the whole request of each call are with the call (they read the call's options).
//!
//! This module is the one place where the client fills the request types of the core (`Int`, `Text`, `UserJson`,
//! the wire values). A change of how the core makes its scalars changes the helpers at the top of this file and
//! nothing else. Every value is checked by the core in `ClientCore::run_request`, which reads the request back: a value
//! outside its bound is an `InvalidCall`, never a panic.

use perennial_core::operations::wire::context::request_members::ChildRunDeadline;
use perennial_core::operations::wire::families::reads::MaxWait;
use perennial_core::operations::wire::families::sends::requests::{
    QueueOption, RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest,
    SendTaskRequest, SignalOrStartWorkflowRequest, SignalWire, SignalWorkflowRequest,
    StartWorkflowBatchRequest, StartWorkflowRequest, TaskItem, TaskPriority, TaskTarget,
    WakeUpPriority, WorkflowItem, WorkflowTarget, WorkflowVersion,
};
use perennial_core::operations::wire::families::sends::values::{
    DeadlineScope, DueWire, OnceWire, PayloadWire, RetentionDays, RetentionWire, RunLimitWire,
    SendOnce, TaskDeadlineWire, TaskSendDeadline, TaskSendDue, WorkflowDeadlineWire,
    WorkflowStartDeadline,
};
use perennial_core::operations::wire::match_key::MatchKeyWire;
use perennial_core::operations::wire::scalars::{
    Int, Items, KeyTextWire, Span, Text, UserJson, UserJsonRefused, micros_of_instant,
};
use perennial_core::operations::wire::shape::JSON_INTEGER_MAXIMUM;
use perennial_core::refusal::{RegisteredName, TextHasNul};
use perennial_core::values::JsonText;

use crate::definitions::{Once, RunDeadline, SignalCall, StartBy, StartCall, TaskCall, Value};
use crate::json_values::EncodedInput;
use crate::reasons::{CallName, InvalidCall, InvalidCallCode, ReasonSubject};
use crate::refusal_map::RefusedBatch;
use crate::registry::{Bound, CallSpecs, RunLimitData, ScopeData};
use crate::runs::{TaskRunId, WorkflowRunId};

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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
    user_value(call, field, UserJson::new(text))
}

/// The user value `made` of the member `field` of `call`, or its refusal.
fn user_value(
    call: CallName,
    field: &str,
    made: Result<UserJson, UserJsonRefused>,
) -> Result<UserJson, InvalidCall> {
    made.map_err(|refused| {
        invalid_call(
            call,
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

pub(crate) fn key_text_wire(
    call: CallName,
    field: &str,
    bytes: &[u8],
) -> Result<KeyTextWire, InvalidCall> {
    KeyTextWire::new(bytes).map_err(|refused| {
        invalid_call(
            call,
            InvalidCallCode::InputRefused,
            field,
            refused.to_string(),
        )
    })
}

/// `length` rounded up to the next whole microsecond. Pure. A length that the microseconds of [`std::time::Duration::from_micros`]
/// cannot hold is over every bound of a wait, so it keeps only its whole seconds and the bound refuses it.
fn rounded_up_to_microseconds(length: std::time::Duration) -> std::time::Duration {
    match u64::try_from(length.as_nanos().div_ceil(1_000)) {
        Ok(micros) => std::time::Duration::from_micros(micros),
        Err(_above_u64) => std::time::Duration::from_secs(length.as_secs()),
    }
}

/// The bound of a wait, rounded up to the next whole microsecond: the time left until a deadline has a part below one
/// microsecond, and no wait bound is stored. A length that is stored keeps the strict rule.
pub(crate) fn max_wait(call: CallName, wait: std::time::Duration) -> Result<MaxWait, InvalidCall> {
    MaxWait::new(rounded_up_to_microseconds(wait)).map_err(|refused| {
        invalid_call(
            call,
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
                    crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
/// wire, which checks every bound; a value outside its bound is an `InvalidCall`, a shape of the request that the
/// reader does not know is a defect of this client.
pub(crate) struct Args {
    members: serde_json::Map<String, serde_json::Value>,
    out: perennial_core::operations::wire::WireOut,
}

impl Args {
    pub(crate) fn new() -> Args {
        Args {
            members: serde_json::Map::new(),
            out: perennial_core::operations::wire::WireOut::new(),
        }
    }

    /// A member that is a plain JSON value (a text, a number, `null`).
    pub(crate) fn plain(mut self, name: &str, value: serde_json::Value) -> Args {
        self.members.insert(name.to_owned(), value);
        self
    }

    /// A member that the core writes in its wire form.
    pub(crate) fn typed<W: perennial_core::operations::wire::WriteWire>(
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
    pub(crate) fn limit_key_run(mut self, run: &perennial_core::refusal::RunId) -> Args {
        let written = perennial_core::operations::wire::WriteWire::write(run, &mut self.out);
        self.members.insert(
            "key".to_owned(),
            serde_json::json!({"kind": "creating_run", "run": written}),
        );
        self
    }

    /// Reads the request record `R` of `call` from the members.
    pub(crate) fn read<R: perennial_core::operations::wire::ReadWire>(
        self,
        call: CallName,
    ) -> Result<R, InvalidCall> {
        use perennial_core::operations::wire::{ReadFailure, Reader, ValueArea};
        let args = serde_json::Value::Object(self.members);
        let values = self.out.into_values();
        match R::read(&Reader::root(&args, ValueArea::new(&values))) {
            Ok(request) => Ok(request),
            Err(ReadFailure::Value(refused)) => Err(InvalidCall {
                code: crate::link::invalid_call_code_of_core(refused.code),
                field: refused.field.map_or_else(
                    || "request".to_owned(),
                    |field| field.text(perennial_core::client::ClientFamily::Rust),
                ),
                subject: ReasonSubject { call, target: None },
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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
pub(crate) fn core_run_id(run: &crate::reasons::RunId) -> perennial_core::refusal::RunId {
    match run {
        crate::reasons::RunId::Task(id) => perennial_core::refusal::RunId::Task(id.to_core()),
        crate::reasons::RunId::Workflow(id) => {
            perennial_core::refusal::RunId::Workflow(id.to_core())
        }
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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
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
                crate::link::invalid_call_code_of_core(refused.invalid_call()),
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

/// A count of the core as the 32-bit count of the client. A count above 32 bits is a defect of the call: the client has no
/// value for it.
pub(crate) fn count_u32(call: CallName, field: &str, count: u64) -> u32 {
    match u32::try_from(count) {
        Ok(count) => count,
        Err(_) => crate::link::defect(
            format!("{call:?}"),
            format!("{field} is {count}, above the 32 bits that the client holds"),
        ),
    }
}

/// The operator reason of a command, checked by the core type.
pub(crate) fn operator_reason(
    call: CallName,
    reason: &str,
) -> Result<perennial_core::operations::commands::types::OperatorReason, InvalidCall> {
    perennial_core::operations::commands::types::OperatorReason::new(reason.to_owned()).map_err(
        |refused| {
            let (code, field) = refused.invalid_call();
            invalid_call(
                call,
                crate::link::invalid_call_code_of_core(code),
                &field.text(perennial_core::client::ClientFamily::Rust),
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
        subject: ReasonSubject { call, target: None },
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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// A task send
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn once_wire(call: CallName, key: &Once) -> Result<OnceWire, InvalidCall> {
    let once = match key.keep_length() {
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
            perennial_core::operations::wire::families::sends::values::SendOnceError::KeepOverflow {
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
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
            "key",
            refused.to_string(),
        )),
    }
}

/// The start bound of a task call as the core holds it.
///
/// Errors: the refusals of [`wire_bound`] for the field `start_by`. Pure.
pub(crate) fn task_send_deadline_of(
    call: CallName,
    start_by: &StartBy<Bound>,
) -> Result<TaskSendDeadline, InvalidCall> {
    let (time, scope) = match start_by {
        StartBy::FirstAttempt(time) => (*time, DeadlineScope::BeforeFirstAttempt),
        StartBy::EveryAttempt(time) => (*time, DeadlineScope::BeforeEveryAttempt),
    };
    Ok(match wire_bound(call, "start_by", time)? {
        Bound::After(duration) => TaskSendDeadline::AfterDue { duration, scope },
        Bound::At(instant) => TaskSendDeadline::At { instant, scope },
    })
}

pub(crate) fn deadline_wire(
    call: CallName,
    start_by: &StartBy<Bound>,
) -> Result<TaskDeadlineWire, InvalidCall> {
    task_send_deadline_of(call, start_by).map(TaskDeadlineWire)
}

pub(crate) fn due_wire(call: CallName, delay: Option<Bound>) -> Result<DueWire, InvalidCall> {
    let due = match delay {
        None => TaskSendDue::Immediate,
        Some(bound) => match wire_bound(call, "delay", bound)? {
            Bound::After(delay) => TaskSendDue::AfterDelay(delay),
            Bound::At(instant) => TaskSendDue::At(instant),
        },
    };
    Ok(DueWire(due))
}

/// The deadline of a workflow start as the core holds it. `call_deadline` is the deadline that the call chose (none:
/// the deadline of the version; `RunDeadline::NoDeadline`: the run has none, also when its version declares one).
///
/// Errors: the refusals of [`wire_span`] for the field `deadline`. Pure.
pub(crate) fn workflow_start_deadline_of(
    call: CallName,
    call_deadline: Option<RunDeadline>,
) -> Result<WorkflowStartDeadline, InvalidCall> {
    match call_deadline {
        None => Ok(WorkflowStartDeadline::OfVersion),
        Some(RunDeadline::NoDeadline) => Ok(WorkflowStartDeadline::NoDeadline),
        Some(RunDeadline::After(after)) => wire_span(call, "deadline", after)
            .map(|span| WorkflowStartDeadline::AfterDue(span.get())),
    }
}

/// The deadline of a child workflow run as the core holds it: the rule of [`workflow_start_deadline_of`].
///
/// Errors: the refusals of [`wire_span`] for the field `deadline`. Pure.
pub(crate) fn child_run_deadline_of(
    call: CallName,
    call_deadline: Option<RunDeadline>,
) -> Result<ChildRunDeadline, InvalidCall> {
    match call_deadline {
        None => Ok(ChildRunDeadline::OfVersion),
        Some(RunDeadline::NoDeadline) => Ok(ChildRunDeadline::NoDeadline),
        Some(RunDeadline::After(after)) => {
            wire_span(call, "deadline", after).map(|span| ChildRunDeadline::AfterDue(span.get()))
        }
    }
}

pub(crate) fn run_limit_wire_of(
    call: CallName,
    subject_field: &str,
    limit: Option<&RunLimitData>,
    input: &[u8],
) -> Result<Option<RunLimitWire>, InvalidCall> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let name = registered_name(call, subject_field, limit.name)?;
    Ok(Some(match &limit.scope {
        ScopeData::WholeLimit => RunLimitWire::Whole { limit: name },
        ScopeData::CreatingRun => RunLimitWire::CreatingRun { limit: name },
        ScopeData::InputField { field } => RunLimitWire::InputField {
            limit: name,
            field: text(call, "input", field)?,
            value: key_text_wire(
                call,
                "input",
                limit_key_text_of(call, field, input)?.as_bytes(),
            )?,
        },
    }))
}

/// The canonical key text of a run limit keyed by the top-level field `field` of the input whose JSON is `input`: the
/// key of every path that keys a run by an input field (a send, a recorded call, a durable step, a graph node). The
/// core reads the key of a code schedule from its stored input by the same rule.
///
/// Errors: `INPUT_REFUSED` when the input has no such field, or its value is neither a text nor an integer in the signed
/// 64-bit range. Pure.
pub(crate) fn limit_key_text_of(
    call: CallName,
    field: &str,
    input: &[u8],
) -> Result<perennial_core::host::CanonicalKeyText, InvalidCall> {
    perennial_core::host::input_field_key_text(input, field).map_err(|refused| {
        invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "input",
            refused.to_string(),
        )
    })
}

/// The JSON text of the encoded input of a call, or why it does not encode.
fn input_text(call: CallName, encoded: &EncodedInput) -> Result<&JsonText, InvalidCall> {
    encoded
        .as_ref()
        .map_err(|cause| invalid_call(call, InvalidCallCode::InputRefused, "input", cause.clone()))
}

/// The queue that a send names. A name with a NUL character is refused here; the core answers every other name that is not
/// registered. Pure.
fn queue_option(call: CallName, queue: &str) -> Result<QueueOption, InvalidCall> {
    TextHasNul::check(queue)
        .map(|()| QueueOption(queue.to_owned()))
        .map_err(|refused| {
            invalid_call(
                call,
                crate::link::invalid_call_code_of_core(refused.invalid_call()),
                "queue",
                refused.to_string(),
            )
        })
}

/// Builds one `TaskItem` using an already-resolved task call spec.
fn task_item_with_entry<In, T, E>(
    entry: Option<&crate::registry::TaskCallSpec>,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<TaskItem, InvalidCall> {
    let options = call.options();
    let input_json = input_text(name_of_call, call.encoded_input())?;
    let input = user_value(name_of_call, "input", UserJson::of_text(input_json))?;
    let run_limit = match entry {
        Some(entry) => run_limit_wire_of(
            name_of_call,
            "task",
            entry.run_limit.as_ref(),
            input_json.get().as_bytes(),
        )?,
        None => None,
    };
    let priority: Option<TaskPriority> = options
        .priority
        .map(|priority| int(name_of_call, "priority", i64::from(priority)))
        .transpose()?;
    let queue = options
        .queue
        .map(|queue| queue_option(name_of_call, queue.name()))
        .transpose()?;
    let retention = options
        .retention
        .map(|retention| retention_wire(name_of_call, retention))
        .transpose()?;
    Ok(TaskItem {
        input,
        priority,
        queue,
        retention,
        due: due_wire(name_of_call, options.delay)?,
        deadline: options
            .start_by
            .as_ref()
            .map(|start_by| deadline_wire(name_of_call, start_by))
            .transpose()?,
        key: key.map(|key| once_wire(name_of_call, key)).transpose()?,
        run_limit,
        sent_at: None,
        run: None,
    })
}

/// The target and the item of the send of `call`, with the idempotency key `key` when it has one.
///
/// Errors: `InvalidCall` for an input that does not encode, a key window outside bounds, or a name that the core
/// refuses. Pure.
pub(crate) fn task_target_and_item<In, T, E>(
    specs: &CallSpecs,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<(TaskTarget, TaskItem), InvalidCall> {
    let entry = specs.task(call.task_name());
    let item = task_item_with_entry(entry, call, key, name_of_call)?;
    let target = TaskTarget {
        name: registered_name(name_of_call, "task", call.task_name())?,
    };
    Ok((target, item))
}

/// The request of the core for the send of `call`, with the idempotency key `key` when it has one.
pub(crate) fn send_task_request<In, T, E>(
    specs: &CallSpecs,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<SendTaskRequest, InvalidCall> {
    let (task, item) = task_target_and_item(specs, call, key, name_of_call)?;
    Ok(SendTaskRequest {
        task,
        trace: crate::trace_context::send_trace(),
        item,
    })
}

/// The refusal of the item `index` of a batch, from 0, for the check `cause`.
fn refused_item(index: usize, cause: InvalidCall) -> RefusedBatch {
    RefusedBatch::Item {
        item: crate::link::narrowed("batch item", index),
        cause,
    }
}

/// The request of the core for the send of a batch of `calls`, each with its key. Every item is a call of the task of
/// the first one.
///
/// Errors: the item that fails a check and its check, or the refusal of the whole batch.
pub(crate) fn send_task_batch_request<In, T, E>(
    specs: &CallSpecs,
    calls: &[(&TaskCall<In, T, E>, Option<&Once>)],
) -> Result<SendTaskBatchRequest, RefusedBatch> {
    let call_name = CallName::SendBatch;
    let Some((first_call, _)) = calls.first() else {
        return Err(RefusedBatch::Whole(invalid_call(
            call_name,
            InvalidCallCode::BatchEmpty,
            "items",
            "a batch holds 1 to 1,000 items",
        )));
    };
    let first_name = first_call.task_name();
    let entry = specs.task(first_name);
    let mut target: Option<TaskTarget> = None;
    let mut items = Vec::with_capacity(calls.len());
    for (index, (call, key)) in calls.iter().enumerate() {
        if call.task_name() != first_name {
            return Err(RefusedBatch::Whole(invalid_call(
                call_name,
                InvalidCallCode::BatchItemOfAnotherDefinition,
                "items",
                "every item of a batch is a call of one task",
            )));
        }
        let item = task_item_with_entry(entry, call, *key, call_name)
            .map_err(|cause| refused_item(index, cause))?;
        if target.is_none() {
            let name = registered_name(call_name, "task", first_name)
                .map_err(|cause| refused_item(index, cause))?;
            target = Some(TaskTarget { name });
        }
        items.push(item);
    }
    let task = target.unwrap_or_else(|| unreachable!("non-empty calls builds target on index 0"));
    Ok(SendTaskBatchRequest {
        task,
        trace: crate::trace_context::send_trace(),
        items: self::items(call_name, "items", items).map_err(RefusedBatch::Whole)?,
    })
}

/// Builds one `WorkflowItem` using an already-resolved workflow call spec.
fn workflow_item_with_entry<S: StartCall>(
    entry: Option<&crate::registry::WorkflowCallSpec>,
    call: &S,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<WorkflowItem, InvalidCall> {
    let parts = call.start_parts();
    let options = parts.options;
    let input_json = input_text(name_of_call, parts.encoded_input)?;
    let input = user_value(name_of_call, "input", UserJson::of_text(input_json))?;
    let run_limit = match entry {
        Some(entry) => run_limit_wire_of(
            name_of_call,
            "workflow",
            entry.run_limit.as_ref(),
            input_json.get().as_bytes(),
        )?,
        None => None,
    };
    let priority: Option<WakeUpPriority> = options
        .priority
        .map(|priority| int(name_of_call, "priority", i64::from(priority)))
        .transpose()?;
    let retention = options
        .retention
        .map(|retention| retention_wire(name_of_call, retention))
        .transpose()?;
    let deadline =
        WorkflowDeadlineWire(workflow_start_deadline_of(name_of_call, options.deadline)?);
    Ok(WorkflowItem {
        input,
        priority,
        retention,
        due: due_wire(name_of_call, options.delay)?,
        deadline,
        key: key.map(|key| once_wire(name_of_call, key)).transpose()?,
        run_limit,
        started_at: None,
        run: None,
    })
}

/// The target and the item of the start of `call`, with the idempotency key `key` when it has one.
pub(crate) fn workflow_target_and_item<S: StartCall>(
    specs: &CallSpecs,
    call: &S,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<(WorkflowTarget, WorkflowItem), InvalidCall> {
    let parts = call.start_parts();
    let entry = specs.workflow(parts.name, parts.version);
    let item = workflow_item_with_entry(entry, call, key, name_of_call)?;
    let version: WorkflowVersion = int(name_of_call, "version", i64::from(parts.version))?;
    let target = WorkflowTarget {
        name: registered_name(name_of_call, "workflow", parts.name)?,
        version,
        form: parts.form,
    };
    Ok((target, item))
}

/// The request of the core for the start of `call`, with the idempotency key `key` when it has one.
pub(crate) fn start_workflow_request<S: StartCall>(
    specs: &CallSpecs,
    call: &S,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<StartWorkflowRequest, InvalidCall> {
    let (workflow, item) = workflow_target_and_item(specs, call, key, name_of_call)?;
    Ok(StartWorkflowRequest {
        workflow,
        trace: crate::trace_context::send_trace(),
        item,
    })
}

/// The request of the core for the start of a batch of `calls`, each with its key. Every item is a call of the
/// workflow version of the first one.
///
/// Errors: the item that fails a check and its check, or the refusal of the whole batch.
pub(crate) fn start_workflow_batch_request<S: StartCall>(
    specs: &CallSpecs,
    calls: &[(&S, Option<&Once>)],
) -> Result<StartWorkflowBatchRequest, RefusedBatch> {
    let call_name = CallName::StartBatch;
    let Some((first_call, _)) = calls.first() else {
        return Err(RefusedBatch::Whole(invalid_call(
            call_name,
            InvalidCallCode::BatchEmpty,
            "items",
            "a batch holds 1 to 1,000 items",
        )));
    };
    let first_parts = first_call.start_parts();
    let entry = specs.workflow(first_parts.name, first_parts.version);
    let mut target: Option<WorkflowTarget> = None;
    let mut items = Vec::with_capacity(calls.len());
    for (index, (call, key)) in calls.iter().enumerate() {
        let parts = call.start_parts();
        if first_parts.name != parts.name || first_parts.version != parts.version {
            return Err(RefusedBatch::Whole(invalid_call(
                call_name,
                InvalidCallCode::BatchItemOfAnotherDefinition,
                "items",
                "every item of a batch is a call of one workflow version",
            )));
        }
        let item = workflow_item_with_entry(entry, *call, *key, call_name)
            .map_err(|cause| refused_item(index, cause))?;
        if target.is_none() {
            let version: WorkflowVersion = int(call_name, "version", i64::from(parts.version))
                .map_err(|cause| refused_item(index, cause))?;
            let name = registered_name(call_name, "workflow", parts.name)
                .map_err(|cause| refused_item(index, cause))?;
            target = Some(WorkflowTarget {
                name,
                version,
                form: parts.form,
            });
        }
        items.push(item);
    }
    let workflow =
        target.unwrap_or_else(|| unreachable!("non-empty calls builds target on index 0"));
    Ok(StartWorkflowBatchRequest {
        workflow,
        trace: crate::trace_context::send_trace(),
        items: self::items(call_name, "items", items).map_err(RefusedBatch::Whole)?,
    })
}

/// The match key of a send or a wait of a signal. The type of the signal ([`crate::MatchKey`]) gives a key exactly
/// when its declaration requires one, so the key says what the declaration says.
pub(crate) fn match_key_wire(
    call: CallName,
    key: Option<&str>,
) -> Result<MatchKeyWire, InvalidCall> {
    match key {
        Some(key) => Ok(MatchKeyWire::Key {
            key: text(call, "match_key", key)?,
        }),
        None => Ok(MatchKeyWire::NoKey {}),
    }
}

/// The signal member of a request.
pub(crate) fn signal_wire<P: Value, R, K>(
    call: CallName,
    signal: SignalCall<P, R, K>,
) -> Result<SignalWire, InvalidCall> {
    let (name, payload, match_key, dedup_key) = signal.parts();
    let payload_text = crate::json_values::json_text_of(&payload)
        .map_err(|cause| invalid_call(call, InvalidCallCode::PayloadRefused, "signal", cause))?;
    let payload = PayloadWire::of_text(&payload_text).map_err(|refused| {
        invalid_call(
            call,
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
            "signal",
            refused.to_string(),
        )
    })?;
    Ok(SignalWire {
        name: text(call, "signal", name)?,
        payload,
        match_key: match_key_wire(call, match_key.as_deref())?,
        dedup_key: dedup_key
            .as_deref()
            .map(|key| text(call, "dedup_key", key))
            .transpose()?,
    })
}

/// The request of the core for a signal to the run `run` of the workflow and the form that `named` names.
pub(crate) fn signal_workflow_request<P: Value, R, K>(
    run: &WorkflowRunId,
    named: crate::run_ops::NamedWorkflow<'_>,
    signal: SignalCall<P, R, K>,
) -> Result<SignalWorkflowRequest, InvalidCall> {
    let call = CallName::Signal;
    let workflow = match named.name.is_empty() {
        true => None,
        false => Some(registered_name(call, "run", named.name)?),
    };
    let signal = signal_wire(call, signal)?;
    Ok(SignalWorkflowRequest {
        run: run.to_core(),
        workflow,
        form: named.form,
        signal,
        request: None,
    })
}

/// The request of the core for a signal to the run that the key `key` names, started by `call` when none exists.
pub(crate) fn signal_or_start_request<S: StartCall, P: Value, R, K>(
    specs: &CallSpecs,
    call: &S,
    key: &Once,
    signal: SignalCall<P, R, K>,
) -> Result<SignalOrStartWorkflowRequest, InvalidCall> {
    let call_name = CallName::SignalOrStart;
    let (workflow, item) = workflow_target_and_item(specs, call, Some(key), call_name)?;
    let signal = signal_wire(call_name, signal)?;
    Ok(SignalOrStartWorkflowRequest {
        workflow,
        trace: crate::trace_context::send_trace(),
        item,
        signal,
    })
}

/// The request of the core for the rerun of the task run `source`.
pub(crate) fn rerun_task_request(
    source: &TaskRunId,
    key: Option<&Once>,
    reason: &str,
    task: Option<&str>,
) -> Result<RerunTaskRunRequest, InvalidCall> {
    let call = CallName::Rerun;
    let reason = operator_reason(call, reason)?;
    let key = key.map(|key| once_wire(call, key)).transpose()?;
    let task = task
        .map(|name| registered_name(call, "task", name))
        .transpose()?;
    Ok(RerunTaskRunRequest {
        source: source.to_core(),
        reason,
        key,
        trace: crate::trace_context::send_trace(),
        run: None,
        task,
    })
}

/// The request of the core for the rerun of the workflow run `source`.
pub(crate) fn rerun_workflow_request(
    source: &WorkflowRunId,
    key: Option<&Once>,
    reason: &str,
    workflow: Option<(&str, u16, perennial_core::definitions::WorkflowForm)>,
    form: Option<perennial_core::definitions::WorkflowForm>,
) -> Result<RerunWorkflowRunRequest, InvalidCall> {
    let call = CallName::Rerun;
    let reason = operator_reason(call, reason)?;
    let key = key.map(|key| once_wire(call, key)).transpose()?;
    let workflow = match workflow {
        None => None,
        Some((name, version, form)) => Some(WorkflowTarget {
            name: registered_name(call, "workflow", name)?,
            version: int(call, "workflow", i64::from(version))?,
            form,
        }),
    };
    Ok(RerunWorkflowRunRequest {
        source: source.to_core(),
        reason,
        key,
        trace: crate::trace_context::send_trace(),
        run: None,
        workflow,
        form,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::{DateTime, TimeZone, Utc};

    use super::*;

    const CALL: CallName = CallName::Send;

    fn code_of<A: std::fmt::Debug>(refused: Result<A, InvalidCall>) -> InvalidCallCode {
        match refused {
            Err(invalid) => invalid.code,
            Ok(accepted) => panic!("the value was accepted: {accepted:?}"),
        }
    }

    /// The code of a refusal of a whole batch.
    fn batch_code_of<A: std::fmt::Debug>(refused: Result<A, RefusedBatch>) -> InvalidCallCode {
        match refused {
            Err(RefusedBatch::Whole(invalid)) => invalid.code,
            other @ (Err(RefusedBatch::Item { .. }) | Ok(_)) => {
                panic!("the whole batch is refused: {other:?}")
            }
        }
    }

    /// The item, the code and the field of a refusal of one item of a batch.
    fn item_refusal_of<A: std::fmt::Debug>(
        refused: Result<A, RefusedBatch>,
    ) -> (u32, InvalidCallCode, String) {
        match refused {
            Err(RefusedBatch::Item { item, cause }) => (item, cause.code, cause.field),
            other @ (Err(RefusedBatch::Whole(_)) | Ok(_)) => {
                panic!("one item is refused: {other:?}")
            }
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
    fn a_wait_bound_with_a_part_below_one_microsecond_is_rounded_up() {
        let bound = max_wait(CALL, Duration::new(4, 999_873_412)).expect("accepted");
        assert_eq!(bound.get(), Duration::new(4, 999_874_000));
        let shortest = max_wait(CALL, Duration::from_nanos(1)).expect("accepted");
        assert_eq!(shortest.get(), Duration::from_micros(1));
    }

    #[test]
    fn a_wait_bound_of_whole_microseconds_and_a_zero_bound_stay_as_they_are() {
        for length in [Duration::ZERO, Duration::from_micros(1_500_000)] {
            assert_eq!(max_wait(CALL, length).expect("accepted").get(), length);
        }
    }

    #[test]
    fn a_wait_bound_above_its_maximum_is_refused() {
        for length in [above_wire_range(), Duration::MAX] {
            let refused = max_wait(CALL, length);
            assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
        }
    }

    #[test]
    fn a_start_bound_of_a_length_with_a_part_below_one_microsecond_is_refused() {
        let start_by = StartBy::FirstAttempt(Duration::new(5, 7)).to_bound();
        let refused = task_send_deadline_of(CALL, &start_by);
        assert_eq!(
            code_of(refused),
            InvalidCallCode::DurationNotWholeMicroseconds
        );
    }

    #[test]
    fn a_start_bound_of_an_instant_with_a_part_below_one_microsecond_is_refused() {
        let start_by = StartBy::EveryAttempt(instant_with_nanos(1)).to_bound();
        let refused = task_send_deadline_of(CALL, &start_by);
        assert_eq!(code_of(refused), InvalidCallCode::TimeNotWholeMicroseconds);
    }

    #[test]
    fn a_delay_above_the_wire_range_is_refused() {
        let refused = due_wire(CALL, Some(Bound::After(above_wire_range())));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    #[test]
    fn a_key_window_with_a_part_below_one_microsecond_is_refused() {
        let refused = once_wire(CALL, &Once::keep("key", Duration::new(1, 1)));
        assert_eq!(
            code_of(refused),
            InvalidCallCode::DurationNotWholeMicroseconds
        );
    }

    #[test]
    fn a_workflow_deadline_above_the_wire_range_is_refused() {
        let refused =
            workflow_start_deadline_of(CALL, Some(RunDeadline::After(above_wire_range())));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    // ---- the deadline of a workflow start

    #[test]
    fn a_workflow_start_without_a_chosen_deadline_takes_the_version_deadline() {
        let none = workflow_start_deadline_of(CALL, None).expect("accepted");
        assert!(matches!(none, WorkflowStartDeadline::OfVersion));
    }

    #[test]
    fn a_workflow_start_with_a_chosen_length_counts_it_from_the_due_time() {
        let after =
            workflow_start_deadline_of(CALL, Some(RunDeadline::After(Duration::from_secs(30))))
                .expect("accepted");
        assert!(
            matches!(after, WorkflowStartDeadline::AfterDue(length) if length == Duration::from_secs(30))
        );
    }

    #[test]
    fn no_deadline_is_the_core_form_of_no_deadline_whatever_the_version_declares() {
        let none =
            workflow_start_deadline_of(CALL, Some(RunDeadline::NoDeadline)).expect("accepted");
        assert!(matches!(none, WorkflowStartDeadline::NoDeadline));
    }

    #[test]
    fn a_child_run_deadline_is_the_choice_of_the_call_and_its_length_is_in_the_wire_range() {
        let length = Duration::from_secs(30);
        for (chosen, expected) in [
            (None, ChildRunDeadline::OfVersion),
            (Some(RunDeadline::NoDeadline), ChildRunDeadline::NoDeadline),
            (
                Some(RunDeadline::After(length)),
                ChildRunDeadline::AfterDue(length),
            ),
        ] {
            assert_eq!(child_run_deadline_of(CALL, chosen), Ok(expected));
        }
        let refused = child_run_deadline_of(CALL, Some(RunDeadline::After(above_wire_range())));
        assert_eq!(code_of(refused), InvalidCallCode::DurationOutOfRange);
    }

    // ---- the requests

    use crate::definitions::{DurableFunctionCall, Retention, Signal};
    use crate::registry::{TaskCallSpec, WorkflowCallSpec};

    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    struct Payment {
        tenant: String,
        cents: i64,
    }

    fn payment() -> Payment {
        Payment {
            tenant: "acme".to_owned(),
            cents: 500,
        }
    }

    fn charge() -> TaskCall<Payment, (), crate::definitions::NoError> {
        TaskCall::new("charge", payment())
    }

    fn specs() -> CallSpecs {
        CallSpecs::new(
            vec![TaskCallSpec {
                name: "charge",
                run_limit: Some(crate::registry::RunLimitData {
                    name: "gateway",
                    initial_max_open: 2,
                    when_full: crate::definitions::WhenFull::Wait,
                    place_reuse_delay: None,
                    scope: ScopeData::WholeLimit,
                }),
                timeout: Duration::from_secs(30),
                stored_options: None,
                queue_name: "default",
            }],
            Vec::new(),
            vec![WorkflowCallSpec {
                name: "order",
                version: 2,
                deadline: Some(Duration::from_secs(120)),
                run_limit: None,
            }],
            crate::registry::StoredValueLimit::Bytes(1 << 20),
        )
    }

    #[test]
    fn a_task_send_takes_the_limit_of_its_definition_and_names_no_option_that_its_call_left_out() {
        let (target, item) = task_target_and_item(&specs(), &charge(), None, CALL).expect("built");
        assert_eq!(target.name.as_str(), "charge");
        assert!(item.retention.is_none());
        assert!(matches!(item.run_limit, Some(RunLimitWire::Whole { .. })));
        assert!(
            item.priority.is_none()
                && item.queue.is_none()
                && item.deadline.is_none()
                && item.key.is_none()
        );
        let input = String::from_utf8(item.input.as_bytes().to_vec()).expect("text");
        assert!(input.contains("\"acme\""));
    }

    #[test]
    fn a_task_send_takes_the_options_of_its_call_over_its_definition() {
        let call = charge()
            .priority(7)
            .queue(crate::definitions::Queue::new("fast", 1))
            .retention(Retention::forever())
            .delay(Duration::from_secs(5))
            .start_by(StartBy::EveryAttempt(Duration::from_secs(60)));
        let key = Once::keep("pay-1", Duration::from_secs(3_600));
        let (_, item) = task_target_and_item(&specs(), &call, Some(&key), CALL).expect("built");
        assert_eq!(item.priority.map(|priority| priority.get()), Some(7));
        assert!(item.queue.is_some());
        assert!(matches!(item.retention, Some(RetentionWire::Forever)));
        assert!(
            matches!(item.due.0, TaskSendDue::AfterDelay(delay) if delay == Duration::from_secs(5))
        );
        assert!(item.deadline.is_some() && item.key.is_some());
    }

    #[test]
    fn a_task_send_for_a_task_that_no_definition_lists_has_no_limit_and_no_retention() {
        let call = TaskCall::<Payment, (), crate::definitions::NoError>::new("unlisted", payment());
        let (_, item) = task_target_and_item(&specs(), &call, None, CALL).expect("built");
        assert!(item.retention.is_none());
        assert!(item.run_limit.is_none());
    }

    #[test]
    fn a_task_send_refuses_a_priority_outside_its_range_and_an_input_that_does_not_encode() {
        let refused = task_target_and_item(&specs(), &charge().priority(101), None, CALL);
        assert_eq!(
            code_of(refused.map(|_| ())),
            InvalidCallCode::CountOutOfRange
        );
        let mut map = std::collections::BTreeMap::new();
        map.insert(vec![1_u8], 1_u8);
        let call = TaskCall::<_, (), crate::definitions::NoError>::new("charge", map);
        let refused = task_target_and_item(&specs(), &call, None, CALL);
        assert_eq!(code_of(refused.map(|_| ())), InvalidCallCode::InputRefused);
    }

    #[test]
    fn a_task_batch_is_one_task_and_refuses_another_task_and_an_empty_list() {
        let calls = [(&charge(), None), (&charge(), None)];
        let request = send_task_batch_request(&specs(), &calls).expect("built");
        assert_eq!(request.items.items().len(), 2);
        let other = TaskCall::<Payment, (), crate::definitions::NoError>::new("refund", payment());
        let mixed = [(&charge(), None), (&other, None)];
        let refused = send_task_batch_request(&specs(), &mixed);
        assert_eq!(
            batch_code_of(refused),
            InvalidCallCode::BatchItemOfAnotherDefinition
        );
        let empty: [(
            &TaskCall<Payment, (), crate::definitions::NoError>,
            Option<&Once>,
        ); 0] = [];
        assert_eq!(
            batch_code_of(send_task_batch_request(&specs(), &empty)),
            InvalidCallCode::BatchEmpty
        );
    }

    #[test]
    fn a_batch_names_the_item_that_fails_a_check_and_its_argument() {
        let of_priority = (1, InvalidCallCode::CountOutOfRange, "priority".to_owned());
        let task = charge().priority(101);
        let refused = send_task_batch_request(&specs(), &[(&charge(), None), (&task, None)]);
        assert_eq!(item_refusal_of(refused), of_priority);
        let start = order_call().priority(101);
        let refused =
            start_workflow_batch_request(&specs(), &[(&order_call(), None), (&start, None)]);
        assert_eq!(item_refusal_of(refused), of_priority);
    }

    fn order_call() -> DurableFunctionCall<Payment, (), crate::definitions::NoError> {
        DurableFunctionCall::new("order", 2, payment())
    }

    #[test]
    fn a_workflow_start_takes_its_version_and_the_deadline_of_its_definition() {
        let request =
            start_workflow_request(&specs(), &order_call(), None, CallName::Start).expect("built");
        assert_eq!(request.workflow.name.as_str(), "order");
        assert_eq!(request.workflow.version.get(), 2);
        assert_eq!(
            request.workflow.form,
            perennial_core::definitions::WorkflowForm::DurableFunction
        );
        assert!(matches!(
            request.item.deadline.0,
            WorkflowStartDeadline::OfVersion
        ));
        assert!(request.item.retention.is_none());
        let chosen = order_call()
            .deadline(RunDeadline::After(Duration::from_secs(10)))
            .priority(3);
        let request =
            start_workflow_request(&specs(), &chosen, None, CallName::Start).expect("built");
        assert!(matches!(
            request.item.deadline.0,
            WorkflowStartDeadline::AfterDue(_)
        ));
        assert_eq!(
            request.item.priority.map(|priority| priority.get()),
            Some(3)
        );
    }

    #[test]
    fn a_workflow_start_with_no_deadline_over_a_version_with_a_deadline_asks_for_no_deadline() {
        let call = order_call().deadline(RunDeadline::NoDeadline);
        let request =
            start_workflow_request(&specs(), &call, None, CallName::Start).expect("built");
        assert!(matches!(
            request.item.deadline.0,
            WorkflowStartDeadline::NoDeadline
        ));
    }

    #[test]
    fn a_workflow_batch_is_one_version_and_refuses_another_version_and_an_empty_list() {
        let first = order_call();
        let same = order_call();
        let request = start_workflow_batch_request(&specs(), &[(&first, None), (&same, None)])
            .expect("built");
        assert_eq!(request.items.items().len(), 2);
        let other = DurableFunctionCall::<Payment, (), crate::definitions::NoError>::new(
            "order",
            3,
            payment(),
        );
        let refused = start_workflow_batch_request(&specs(), &[(&first, None), (&other, None)]);
        assert_eq!(
            batch_code_of(refused),
            InvalidCallCode::BatchItemOfAnotherDefinition
        );
        let empty: [(
            &DurableFunctionCall<Payment, (), crate::definitions::NoError>,
            Option<&Once>,
        ); 0] = [];
        assert_eq!(
            batch_code_of(start_workflow_batch_request(&specs(), &empty)),
            InvalidCallCode::BatchEmpty
        );
    }

    /// What a ref of a durable-function run names.
    fn order_run(name: &str) -> crate::run_ops::NamedWorkflow<'_> {
        crate::run_ops::NamedWorkflow {
            name,
            form: perennial_core::operations::reads::ExpectedForm::DurableFunction,
        }
    }

    #[test]
    fn a_signal_request_holds_its_name_payload_and_keys() {
        const PAID: Signal<Payment, std::convert::Infallible> = Signal::new("paid", 8);
        const PAID_OF_ORDER: Signal<Payment, std::convert::Infallible, crate::MatchKeyRequired> =
            Signal::new("paid", 8).match_key_required();
        let run = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(9),
        ));
        let request = signal_workflow_request(
            &run,
            order_run("order"),
            PAID_OF_ORDER
                .with_match_key(payment(), "o-1")
                .dedup_key("d-1"),
        )
        .expect("built");
        assert_eq!(request.signal.name.as_str(), "paid");
        assert!(matches!(
            request.signal.match_key,
            MatchKeyWire::Key { ref key } if key.as_str() == "o-1"
        ));
        assert!(request.signal.dedup_key.is_some());
        let bare =
            signal_workflow_request(&run, order_run("order"), PAID.with(payment())).expect("built");
        assert_eq!(bare.signal.match_key, MatchKeyWire::NoKey {});
        assert!(bare.signal.dedup_key.is_none());
    }

    #[test]
    fn a_signal_request_of_an_id_only_ref_carries_no_workflow_name() {
        const PAID: Signal<Payment, std::convert::Infallible> = Signal::new("paid", 8);
        let run = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(9),
        ));
        let request =
            signal_workflow_request(&run, order_run(""), PAID.with(payment())).expect("built");
        assert!(request.workflow.is_none());
        assert_eq!(
            request.form,
            perennial_core::operations::reads::ExpectedForm::DurableFunction
        );
    }

    #[test]
    fn a_signal_or_start_request_holds_the_start_and_the_signal() {
        const PAID: Signal<Payment, std::convert::Infallible> = Signal::new("paid", 8);
        let key = Once::forever("order-1");
        let request = signal_or_start_request(&specs(), &order_call(), &key, PAID.with(payment()))
            .expect("built");
        assert!(request.item.key.is_some());
        assert_eq!(request.signal.name.as_str(), "paid");
        assert!(request.signal.dedup_key.is_none());
        let deduped = signal_or_start_request(
            &specs(),
            &order_call(),
            &key,
            PAID.with(payment()).dedup_key("payment-1"),
        )
        .expect("built");
        let dedup_key = deduped.signal.dedup_key.expect("the dedup key");
        assert_eq!(dedup_key.as_str(), "payment-1");
    }

    #[test]
    fn a_rerun_request_holds_the_source_the_reason_and_the_key() {
        let task = TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(1),
        ));
        let request = rerun_task_request(
            &task,
            Some(&Once::forever("again")),
            "gateway was down",
            Some("charge"),
        )
        .expect("built");
        assert_eq!(request.reason.as_str(), "gateway was down");
        assert!(request.key.is_some());
        let workflow = WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(2),
        ));
        let request = rerun_workflow_request(&workflow, None, "retry", None, None).expect("built");
        assert!(request.key.is_none());
        let long = "x".repeat(100_000);
        assert_eq!(
            code_of(rerun_task_request(&task, None, &long, None).map(|_| ())),
            InvalidCallCode::TextSizeOutOfRange
        );
    }

    #[test]
    fn the_key_field_of_an_input_gives_the_key_text_of_every_vector_or_a_refusal() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../core/tests/fixtures/key_text/vectors.json"
        ))
        .expect("the key text fixture is JSON");
        let vectors = fixture["vectors"].as_array().expect("vectors");
        let (mut accepted, mut refused) = (0usize, 0usize);
        for vector in vectors {
            let name = vector["name"].as_str().expect("a vector name");
            let input = serde_json::to_vec(&serde_json::json!({ "key": vector["value"] }))
                .expect("an input object");
            let answer = limit_key_text_of(CallName::Send, "key", &input);
            if vector["refused"].as_bool() == Some(true) {
                let refusal = answer.expect_err(name);
                assert_eq!(refusal.code, InvalidCallCode::InputRefused, "{name}");
                refused += 1;
                continue;
            }
            let expected = vector["key_text"].as_str().expect("a key text");
            assert_eq!(
                answer.expect(name).as_bytes(),
                expected.as_bytes(),
                "{name}"
            );
            accepted += 1;
        }
        assert_eq!(accepted, 6, "the fixture lists six accepted key vectors");
        assert_eq!(accepted + refused, vectors.len());
    }

    #[test]
    fn an_input_without_the_key_field_is_refused_by_the_name_of_the_field() {
        for input in [&br#"{"other":"a"}"#[..], &br#""a""#[..]] {
            let refusal = limit_key_text_of(CallName::Send, "tenant", input).expect_err("no field");
            assert_eq!(refusal.code, InvalidCallCode::InputRefused);
            assert!(refusal.detail.contains("tenant"), "{}", refusal.detail);
        }
    }

    #[test]
    fn call_specs_index_and_batch_request_build_target_once() {
        let specs = specs();
        assert_eq!(specs.task("charge").map(|spec| spec.name), Some("charge"));
        assert!(specs.task("missing").is_none());
        assert_eq!(
            specs
                .workflow("order", 2)
                .map(|spec| (spec.name, spec.version)),
            Some(("order", 2))
        );
        assert!(specs.workflow("order", 1).is_none());

        let call = charge();
        let batch_calls: Vec<_> = (0..500).map(|_| (&call, None)).collect();
        let req = send_task_batch_request(&specs, &batch_calls).expect("500-item batch builds");
        assert_eq!(req.task.name.as_str(), "charge");
        assert_eq!(req.items.items().len(), 500);
    }
}
