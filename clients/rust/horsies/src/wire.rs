//! The requests of the core, made from the v9 calls.
//!
//! This module is the one place where the client fills the request types of the core (`Int`, `Text`, `UserJson`,
//! the wire values). A change of how the core makes its scalars changes the helpers at the top of this file and
//! nothing else. Every value is checked by the core in `ClientCore::build`, which reads the request back: a value
//! outside its bound is an `InvalidCall`, never a panic.

use std::any::Any;

use horsies_core::operations::wire::families::sends::requests::{SendTaskRequest, TaskItem, TaskTarget};
use horsies_core::operations::wire::families::sends::values::{
    DeadlineScope, DueWire, OnceWire, RetentionWire, RunLimitWire, SendOnce, TaskDeadlineWire, TaskSendDeadline,
    TaskSendDue,
};
use horsies_core::operations::wire::scalars::{Int, Text, UserJson};
use horsies_core::refusal::RegisteredName;

use crate::definitions::{Deadline, Once, Queue, TaskCall};
use crate::registry::{Bound, KeyFn, Registry, ScopeData, TaskEntry};
use crate::results::{CallName, InvalidCall, InvalidCallCode, RefusalSubject};

// ---------------------------------------------------------------------------------------------------------------------
// The scalars of the core, in one place
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn int<const MIN: i64, const MAX: i64>(value: i64) -> Int<MIN, MAX> {
    Int(value)
}

pub(crate) fn text<const MAX: usize>(value: &str) -> Text<MAX> {
    Text(value.to_owned())
}

pub(crate) fn user_json(bytes: Vec<u8>) -> UserJson {
    UserJson(bytes)
}

// ---------------------------------------------------------------------------------------------------------------------
// Refusals of a call that fails before it reaches the core
// ---------------------------------------------------------------------------------------------------------------------

/// The `InvalidCall` of `call` for the argument `field`.
pub(crate) fn invalid_call(call: CallName, code: InvalidCallCode, field: &str, detail: impl Into<String>) -> InvalidCall {
    InvalidCall { code, field: field.to_owned(), subject: RefusalSubject { call, target: None }, detail: detail.into() }
}

pub(crate) fn registered_name(call: CallName, field: &str, name: &str) -> Result<RegisteredName, InvalidCall> {
    RegisteredName::new(name.to_owned()).map_err(|refused| invalid_call(call, InvalidCallCode::NameInvalid, field, refused.to_string()))
}

// ---------------------------------------------------------------------------------------------------------------------
// A task send
// ---------------------------------------------------------------------------------------------------------------------

fn once_wire(call: CallName, key: &Once) -> Result<OnceWire, InvalidCall> {
    let once = match key.keep() {
        None => SendOnce::forever(key.key()),
        Some(keep) if keep.subsec_nanos() == 0 => SendOnce::new(key.key(), keep.as_secs()),
        Some(_) => {
            return Err(invalid_call(call, InvalidCallCode::DurationOutOfRange, "key.keep", "a key window is a whole number of seconds"))
        }
    };
    match once {
        Ok(once) => Ok(OnceWire(once)),
        Err(refused) => Err(invalid_call(call, InvalidCallCode::TextSizeOutOfRange, "key", refused.to_string())),
    }
}

fn deadline_wire(deadline: &Deadline) -> TaskDeadlineWire {
    let scope = match deadline.covers_every_attempt() {
        true => DeadlineScope::BeforeEveryAttempt,
        false => DeadlineScope::BeforeFirstAttempt,
    };
    TaskDeadlineWire(match deadline.start_by() {
        Bound::After(duration) => TaskSendDeadline::AfterDue { duration, scope },
        Bound::At(instant) => TaskSendDeadline::At { instant, scope },
    })
}

fn due_wire(delay: Option<Bound>) -> DueWire {
    DueWire(match delay {
        None => TaskSendDue::Immediate,
        Some(Bound::After(delay)) => TaskSendDue::AfterDelay(delay),
        Some(Bound::At(instant)) => TaskSendDue::At(instant),
    })
}

fn run_limit_wire(call: CallName, entry: &TaskEntry, input: &dyn Any) -> Result<Option<RunLimitWire>, InvalidCall> {
    let Some(limit) = &entry.spec.run_limit else { return Ok(None) };
    let name = registered_name(call, "task", limit.name)?;
    Ok(Some(match limit.scope {
        ScopeData::WholeLimit => RunLimitWire::Whole { limit: name },
        ScopeData::CreatingRun => RunLimitWire::CreatingRun { limit: name, creating_run: None },
        ScopeData::InputField { field, key } => {
            let value = match key {
                KeyFn::Text(key) => key(input).map(|text| serde_json::to_vec(&text)),
                KeyFn::Int(key) => key(input).map(|number| serde_json::to_vec(&number)),
            };
            let bytes = match value {
                Some(Ok(bytes)) => bytes,
                Some(Err(cause)) => return Err(invalid_call(call, InvalidCallCode::InputRefused, "input", cause.to_string())),
                None => return Err(invalid_call(call, InvalidCallCode::InputRefused, "input", "the run limit key reads another input type")),
            };
            RunLimitWire::InputField { limit: name, field: text(field), value: user_json(bytes) }
        }
    }))
}

/// The priority of a run that sets none: the priority of its queue.
fn queue_priority(call_queue: Option<Queue>, entry: &TaskEntry) -> i64 {
    i64::from(call_queue.unwrap_or(entry.spec.execution.queue).priority())
}

/// The request of the core for the send of `call`, with the idempotency key `key` when it has one.
///
/// Errors: `InvalidCall` for an input that does not encode, a key window that is not whole seconds, or a name that
/// the core refuses. The other bounds are checked by the core when it builds the operation.
pub(crate) fn send_task_request<In: 'static, T, E>(
    registry: &Registry,
    call: &TaskCall<In, T, E>,
    key: Option<&Once>,
    name_of_call: CallName,
) -> Result<SendTaskRequest, InvalidCall> {
    let entry = registry.task(call.task_name());
    let options = call.options();
    let input = match call.encoded_input() {
        Ok(bytes) => user_json(bytes.clone()),
        Err(cause) => return Err(invalid_call(name_of_call, InvalidCallCode::InputRefused, "input", cause.clone())),
    };
    let (max_attempts, priority, retention, run_limit) = match entry {
        Some(entry) => (
            i64::from(entry.spec.retry.max_attempts()),
            options.priority.map_or_else(|| queue_priority(options.queue, entry), i64::from),
            options.retention.unwrap_or(entry.spec.retention),
            run_limit_wire(name_of_call, entry, call.input() as &dyn Any)?,
        ),
        None => (1, options.priority.map_or(50, i64::from), options.retention.unwrap_or(crate::definitions::Retention::forever()), None),
    };
    let retention = match retention.period_days() {
        None => RetentionWire::Forever,
        Some(days) => RetentionWire::Days(i16::try_from(days).unwrap_or(i16::MAX)),
    };
    Ok(SendTaskRequest {
        task: TaskTarget {
            name: registered_name(name_of_call, "task", call.task_name())?,
            queue: options.queue.map(|queue| text(queue.name())),
            max_attempts: int(max_attempts),
        },
        trace: None,
        item: TaskItem {
            input,
            priority: int(priority),
            retention,
            due: due_wire(options.delay),
            deadline: options.deadline.as_ref().map(deadline_wire),
            key: key.map(|key| once_wire(name_of_call, key)).transpose()?,
            run_limit,
            sent_at: None,
            run: None,
        },
    })
}
