//! The JSON forms of a step, child, node or run end that the model and the checker read.

use perennial::{
    CodeSet, NoError, ReasonCode, ReturnedDeclaredError, ReturnedOutcome, StepError, WaitError,
};
use serde_json::{Map, Value, json};

use crate::generated::case_model::canonical_json;
use crate::generated::palette_types::GenError;

pub const PARENT_ENDED_CAUSES: [&str; 3] = [
    "CANCELLED_BY_WORKFLOW_ENDING",
    "CANCELLED_BY_PARENT",
    "CANCELLED_BY_RUN",
];
pub const STOPPED_CAUSES: [&str; 1] = ["STOPPED_BY_WORKFLOW_CODE"];
pub const OPERATOR_CAUSES: [&str; 1] = ["CANCELLED_BY_OPERATOR"];

const CANCEL_CAUSES: [&str; 11] = [
    "TASK_RUN_CANCELLED_BY_OPERATOR",
    "CANCELLED_BY_WORKFLOW_ENDING",
    "STOPPED_BY_WORKFLOW_CODE",
    "CANCELLED_BY_OPERATOR",
    "CANCELLED_BY_RUN",
    "CANCELLED_BY_PARENT",
    "END_REQUEST_ACCEPTED_BY_CODE",
    "END_WINDOW_PASSED",
    "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE",
    "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED",
    "REFUSED_BY_RUN_LIMIT",
];

pub fn unmodelled(type_name: &str, text: &str) -> Value {
    json!({"class": "unmodelled", "type": type_name, "text": text})
}

pub fn code_text<C: CodeSet>(code: C) -> String {
    let reason: ReasonCode = code.into();
    reason.text().to_owned()
}

fn cancel_cause_view(code: &str) -> Value {
    if PARENT_ENDED_CAUSES.contains(&code) {
        json!({"class": "cancelled", "cause": "parent_ended"})
    } else if STOPPED_CAUSES.contains(&code) {
        json!({"class": "cancelled", "cause": "stopped"})
    } else if OPERATOR_CAUSES.contains(&code) {
        json!({"class": "cancelled", "cause": "operator"})
    } else {
        unmodelled("Cancelled", code)
    }
}

pub fn view_of_returned_code(detail: &str) -> Value {
    let Some(found) = returned_code_of(detail) else {
        return json!({"class": "unmodelled", "text": detail});
    };
    let code = found.as_str();
    if code == "GEN_ERROR" {
        return json!({"class": "declared_error", "code": "GEN_ERROR"});
    }
    if code == "FAILED_OUTCOME_RETURNED" {
        return json!({
            "class": "outcome_returned",
            "cause": {"class": "unmodelled", "text": detail}
        });
    }
    view_of_returned_reason_code(code, detail)
}

/// The view of the typed cause of a `FailedOutcomeReturned` end: the model's `view_json` of the outcome that the
/// body returned. The nesting of `cause` is bounded by the core's stored JSON nesting bound, which the client's
/// reader of the cause checks, so the walk is bounded.
pub fn view_of_returned_outcome(cause: &ReturnedOutcome) -> Value {
    match cause {
        ReturnedOutcome::ReturnedDeclaredError(declared) => {
            view_of_returned_declared_error(declared)
        }
        ReturnedOutcome::FailedOutcome(outcome) => {
            view_of_returned_reason_code(outcome.code.text(), outcome.code.text())
        }
        ReturnedOutcome::FailedOutcomeWithCause(nested) => json!({
            "class": "outcome_returned",
            "cause": view_of_returned_outcome(&nested.cause)
        }),
    }
}

/// A returned `GenError` shows the `error_code` of its data, as the model's `ViewDeclared` does.
fn view_of_returned_declared_error(declared: &ReturnedDeclaredError) -> Value {
    if declared.code == "GEN_ERROR"
        && let Ok(data) = serde_json::from_str::<Value>(&declared.data.text)
        && let Some(code) = data.get("error_code").and_then(Value::as_str)
    {
        return json!({"class": "declared_error", "code": code});
    }
    unmodelled("ReturnedDeclaredError", &declared.code)
}

/// The view of the reason code of a failed outcome that a body returned (never `FAILED_OUTCOME_RETURNED` here);
/// `text` is the text an unmodelled view shows.
fn view_of_returned_reason_code(code: &str, text: &str) -> Value {
    if CANCEL_CAUSES.contains(&code) {
        if PARENT_ENDED_CAUSES.contains(&code) {
            return json!({"class": "cancelled", "cause": "parent_ended"});
        }
        if STOPPED_CAUSES.contains(&code) {
            return json!({"class": "cancelled", "cause": "stopped"});
        }
        if OPERATOR_CAUSES.contains(&code) {
            return json!({"class": "cancelled", "cause": "operator"});
        }
        return json!({"class": "cancelled", "cause": code});
    }
    if code == "END_JOIN_NOT_MET" {
        return json!({"class": "end_join_not_met"});
    }
    if is_built_in_code(code) {
        return json!({"class": "system_failure", "code": code});
    }
    json!({"class": "unmodelled", "text": text})
}

fn returned_code_of(detail: &str) -> Option<String> {
    let marker = "failed outcome ";
    let start = detail.find(marker)? + marker.len();
    let rest = &detail[start..];
    let after_word = rest.find(' ')?;
    let tail = &rest[after_word..];
    let open = tail.find('(')?;
    let close = tail[open..].find(')')?;
    let code = &tail[open + 1..open + close];
    let valid = !code.is_empty()
        && code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_');
    valid.then(|| code.to_owned())
}

fn is_built_in_code(code: &str) -> bool {
    matches!(
        code,
        "UNHANDLED_EXCEPTION"
            | "RETURN_TYPE_MISMATCH"
            | "RETURN_NOT_A_TASK_RESULT"
            | "RESULT_DOES_NOT_READ_BACK"
            | "STORED_INPUT_UNREADABLE"
            | "TASK_RUN_RECORD_UNREADABLE"
            | "TASK_RUN_BEGIN_REFUSED"
            | "RESULT_TOO_LARGE"
            | "TASK_TIMEOUT"
            | "TASK_STUCK"
            | "TASK_STUCK_AFTER_RETURN"
            | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
            | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE"
            | "STEP_TRANSACTION_ABORTED"
            | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
            | "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT"
            | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
            | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
            | "ATTEMPT_LOST_WITH_WORKER"
            | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN"
            | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
            | "ATTEMPT_LOST_SEAT_DEFECT"
            | "ATTEMPT_LOST_SEAT_START_TIMED_OUT"
            | "ATTEMPT_LOST_SEAT_START_FAILED"
            | "ATTEMPT_LOST_BEFORE_BODY_START"
            | "ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED"
            | "ATTEMPT_LOST_AFTER_BODY_RETURNED"
            | "ATTEMPT_LOST_CLIENT_DEFECT"
            | "RESULT_ENCODE_RAISED"
            | "NEIGHBOUR_BLOCKED_LOOP"
            | "NEIGHBOUR_STUCK"
            | "TASK_BLOCKED_EVENT_LOOP"
            | "STEP_INPUT_REFUSED"
            | "RUN_LIMIT_FULL"
            | "CHILD_DEPTH_LIMIT_REACHED"
            | "SIGNAL_WAIT_TIMED_OUT"
            | "UNHANDLED_FAILED_OUTCOME"
            | "FAILED_OUTCOME_RETURNED"
            | "UNHANDLED_MAYBE_OUTCOME"
            | "FAILED_BY_OPERATOR"
            | "FAILED_BY_RUN"
            | "END_JOIN_NOT_MET"
    )
}

pub fn view_of_gen_error(error: &GenError) -> Value {
    json!({"class": "declared_error", "code": error.error_code()})
}

/// A system failure never has the code `FAILED_OUTCOME_RETURNED`: that end is `FailedOutcomeReturned`.
fn view_of_system_failure<C: CodeSet>(code: C) -> Value {
    json!({"class": "system_failure", "code": code_text(code)})
}

fn view_of_cancel<C: CodeSet>(code: C) -> Value {
    let text = code_text(code);
    if PARENT_ENDED_CAUSES.contains(&text.as_str()) {
        json!({"class": "cancelled", "cause": "parent_ended"})
    } else if STOPPED_CAUSES.contains(&text.as_str()) {
        json!({"class": "cancelled", "cause": "stopped"})
    } else if OPERATOR_CAUSES.contains(&text.as_str()) {
        json!({"class": "cancelled", "cause": "operator"})
    } else {
        unmodelled("Cancelled", &text)
    }
}

fn view_of_deadline<C: CodeSet>(code: C) -> Value {
    unmodelled("DeadlinePassed", &code_text(code))
}

pub trait ReasonView {
    fn view(&self) -> Value;
}

macro_rules! view_reason_set {
    ($set:ident { $($variant:ident),+ $(,)? }) => {
        impl ReasonView for perennial::sets::$set {
            fn view(&self) -> Value {
                match self {
                    $(perennial::sets::$set::$variant(reason) => { view_reason_variant!($variant, reason) },)+
                }
            }
        }
    };
}

macro_rules! view_reason_variant {
    (BuiltInFailure, $reason:expr) => {
        view_of_system_failure($reason.code)
    };
    (FailedOutcomeReturned, $reason:expr) => {
        json!({"class": "outcome_returned", "cause": view_of_returned_outcome(&$reason.cause)})
    };
    (Cancelled, $reason:expr) => {
        view_of_cancel($reason.code)
    };
    (DeadlinePassed, $reason:expr) => {
        view_of_deadline($reason.code)
    };
    (NodeSkipped, $reason:expr) => {{
        let _ = &$reason;
        json!({"class": "skipped"})
    }};
    (EndJoinNotMet, $reason:expr) => {{
        let _ = &$reason;
        json!({"class": "end_join_not_met"})
    }};
}

view_reason_set!(StepEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed
});
view_reason_set!(DurableChildEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed
});
view_reason_set!(GraphChildEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed,
    EndJoinNotMet
});
view_reason_set!(TaskRunEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed
});
view_reason_set!(DurableRunEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed
});
view_reason_set!(GraphRunEndReason {
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed,
    EndJoinNotMet
});

pub fn view_of_step_failure<N: ReasonView>(error: &StepError<GenError, N>) -> Value {
    match error {
        StepError::Failed(error) => view_of_gen_error(error),
        StepError::NotCompleted(not_completed) => not_completed.reason.view(),
    }
}

pub fn view_of_step_outcome(
    outcome: &Result<crate::generated::palette_types::TaskOutput, StepError<GenError>>,
) -> Value {
    match outcome {
        Ok(_) => json!({"class": "completed"}),
        Err(error) => view_of_step_failure(error),
    }
}

pub fn view_of_durable_child_outcome(
    outcome: &Result<
        crate::generated::palette_types::PaletteNodeValue,
        StepError<GenError, perennial::sets::DurableChildEndReason>,
    >,
) -> Value {
    match outcome {
        Ok(_) => json!({"class": "completed"}),
        Err(error) => view_of_step_failure(error),
    }
}

pub fn view_of_graph_child_outcome(
    outcome: &Result<
        crate::generated::palette_types::PaletteNodeValue,
        StepError<NoError, perennial::sets::GraphChildEndReason>,
    >,
) -> Value {
    match outcome {
        Ok(_) => json!({"class": "completed"}),
        Err(StepError::Failed(never)) => match *never {},
        Err(StepError::NotCompleted(not_completed)) => not_completed.reason.view(),
    }
}

pub fn view_of_wait_error<E, N: ReasonView>(
    error: &WaitError<E, N>,
    declared: impl Fn(&E) -> Value,
) -> Value {
    match error {
        WaitError::Failed(error) => declared(error),
        WaitError::NotCompleted(not_completed) => not_completed.reason.view(),
        WaitError::NotRead(_) => unmodelled("NotRead", ""),
    }
}

/// The model's `value_json` for a node value as raw JSON from the core.
pub fn value_json_raw(value: &Value) -> Value {
    let Some(object) = value.as_object() else {
        return unmodelled("unknown", &value.to_string());
    };
    let keys: Vec<&str> = object.keys().map(String::as_str).collect();
    match keys.as_slice() {
        ["path"] => match object.get("path") {
            Some(Value::String(path)) => json!({"path": path}),
            _ => unmodelled("WorkOut", &value.to_string()),
        },
        ["path", "entries"] | ["entries", "path"] => {
            let Some(entries) = object.get("entries").and_then(Value::as_array) else {
                return unmodelled("RunSummary", &value.to_string());
            };
            let mut parsed = Vec::with_capacity(entries.len());
            for entry in entries {
                let Some(text) = entry.as_str() else {
                    return unmodelled("RunSummary", &value.to_string());
                };
                match serde_json::from_str::<Value>(text) {
                    Ok(item) => parsed.push(item),
                    Err(_) => return unmodelled("RunSummary", &value.to_string()),
                }
            }
            let path = object.get("path").cloned().unwrap_or(Value::Null);
            json!({"path": path, "entries": parsed})
        }
        ["text"] => match object.get("text") {
            Some(Value::String(text)) => Value::String(text.clone()),
            _ => unmodelled("GenNote", &value.to_string()),
        },
        ["word"] => match object.get("word") {
            Some(Value::String(word)) => Value::String(word.clone()),
            _ => unmodelled("GenTight", &value.to_string()),
        },
        _ => unmodelled("dict", &value.to_string()),
    }
}

/// The view of a bound node outcome read from the core's outcome JSON.
pub fn view_of_raw_outcome(raw: &Value) -> Value {
    let Some(object) = raw.as_object() else {
        return unmodelled("unknown", &raw.to_string());
    };
    let kind = object.get("kind").and_then(Value::as_str).unwrap_or("");
    match kind {
        "ok" => json!({"class": "completed"}),
        "not_ended" => json!({"class": "node_not_ended"}),
        "skipped" => json!({"class": "skipped"}),
        "cancelled" => {
            if let Some(cause) = object.get("cancel_cause").and_then(Value::as_str) {
                return cancel_cause_view(cause);
            }
            if let Some(cause) = object.get("deadline_cause").and_then(Value::as_str) {
                return unmodelled("DeadlinePassed", cause);
            }
            unmodelled("Cancelled", "STEP_CANCELLED")
        }
        "kept_running" => unmodelled("ChildStepKeptRunning", "CHILD_STEP_KEPT_RUNNING"),
        "err" => {
            let code = object.get("code").and_then(Value::as_str).unwrap_or("");
            let message = object.get("message").and_then(Value::as_str).unwrap_or("");
            if code == "GEN_ERROR" {
                let Some(error_code) = object
                    .get("data")
                    .and_then(Value::as_object)
                    .and_then(|data| data.get("error_code"))
                    .and_then(Value::as_str)
                else {
                    return unmodelled("EncodedError", &raw.to_string());
                };
                return json!({"class": "declared_error", "code": error_code});
            }
            if code == "END_JOIN_NOT_MET" {
                return json!({"class": "end_join_not_met"});
            }
            if code == "FAILED_OUTCOME_RETURNED" {
                return json!({
                    "class": "outcome_returned",
                    "cause": view_of_returned_code(message)
                });
            }
            if code == "STEP_CANCELLED"
                && let Some(cause) = object.get("cancel_cause").and_then(Value::as_str)
            {
                return cancel_cause_view(cause);
            }
            if code == "NODE_SKIPPED" {
                return json!({"class": "skipped"});
            }
            json!({"class": "system_failure", "code": code})
        }
        _ => unmodelled("unknown", &raw.to_string()),
    }
}

pub fn digest_of_bound(
    bind: &[crate::generated::palette_types::BoundSpec],
    values: &[Value],
    outcomes: &[Value],
) -> Option<String> {
    if bind.is_empty() {
        return None;
    }
    let mut value_iter = values.iter();
    let mut outcome_iter = outcomes.iter();
    let mut items: Vec<Value> = Vec::with_capacity(bind.len());
    for spec in bind {
        if spec.bound == "value" {
            let value = value_iter.next().map(value_json_raw).unwrap_or(Value::Null);
            items.push(json!({"bound": "value", "node": spec.node, "value": value}));
        } else {
            let view = outcome_iter
                .next()
                .map(view_of_raw_outcome)
                .unwrap_or_else(|| unmodelled("missing", ""));
            items.push(json!({"bound": "outcome", "node": spec.node, "view": view}));
        }
    }
    Some(canonical_json(&Value::Array(items)))
}

pub fn object(pairs: Vec<(&str, Value)>) -> Value {
    let mut map = Map::new();
    for (key, value) in pairs {
        map.insert(key.to_owned(), value);
    }
    Value::Object(map)
}

/// The outcome of a task step as a value (not a reference).
pub fn task_step_failure_code(error: &GenError) -> String {
    error.error_code().to_owned()
}
