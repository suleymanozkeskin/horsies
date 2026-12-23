//! The steps that the operations of this family share: the call site of a
//! conversion, the open pools, the refusals of an argument, the record of a
//! lost command and the time of a no-op answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::broker::pools::OpenPools;
use crate::broker::repeat::{encode_text_form, TextFormKind};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::operations::commands::lost::member;
use crate::operations::{
    CallName, CallOrigin, CallSite, LostCallKeying, LostCallRecord, LostCallText, LostReplyRepair,
    StatementAccess,
};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    BoundedRunIds, CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure,
    HorsiesDefect, NonEmptyRunIds, RefusalKind, RefusalOf, RunId, RunsToReconcile,
};
use crate::workflow_engine::lifecycle::CommandIssuer;

/// The site of a command: its statements may write, and a lost reply is
/// repaired as `repair` says.
pub(crate) fn command_site(call: CallName, repair: LostReplyRepair) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: repair,
    }
}

/// The site of a read: nothing is written, and a lost reply is a lost
/// connection.
pub(crate) fn read_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The site of a write that a repeat of the same call repairs.
pub(crate) fn call_again_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::CallAgain,
    }
}

/// The pools that a call runs on.
///
/// Errors: the failure of closed pools that cannot open again.
pub(crate) fn open_pools(on: &Connected, site: &CallSite) -> Result<Arc<OpenPools>, Failure> {
    on.open_pools().map_err(|error| error.failure(site))
}

/// The refusal of an argument that failed its boundary check.
pub(crate) fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// Who issues a command that arrives from `origin`: an operator for the app,
/// a task run for the body of an attempt and for an inline step.
pub(crate) fn issuer_of(origin: CallOrigin) -> CommandIssuer {
    match origin {
        CallOrigin::App => CommandIssuer::Operator,
        CallOrigin::Attempt(attempt) => CommandIssuer::TaskRun {
            task_run_id: attempt.fence.task_run_id,
        },
        CallOrigin::InlineStep(fence) => CommandIssuer::TaskRun {
            task_run_id: fence.step_task_run.uuid(),
        },
    }
}

/// The record of a lost command: the call, no new run, and the text form that
/// holds `fields` as one JSON object with the member `"op"` set to `op`.
///
/// The text is the `OutcomeUnknown` text form with a JSON object as its
/// payload. The four older operations of this text form start their payload
/// with a tag byte below 5; a command payload starts with `{`. A payload that
/// the text form refuses (above its bound of 360 MB) falls back to a payload
/// that names the operation only; a repeat then finds the first copy by its
/// command id and cannot apply the call again.
pub(crate) fn command_record(call: CallName, op: &'static str, fields: Value) -> LostCallRecord {
    let mut members = match fields {
        Value::Object(members) => members,
        scalar @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => {
            wrapped("fields", scalar)
        }
        list @ Value::Array(_) => wrapped("fields", list),
    };
    members.insert(member::OP.to_owned(), Value::String(op.to_owned()));
    let full = text_of_payload(&Value::Object(members).to_string());
    let text = match full {
        Some(text) => text,
        None => named_text(op),
    };
    LostCallRecord::new(call, no_runs(), text, LostCallKeying::ReadsTheState)
}

/// An object that holds `value` under `name`.
fn wrapped(name: &str, value: Value) -> serde_json::Map<String, Value> {
    let mut object = serde_json::Map::new();
    object.insert(name.to_owned(), value);
    object
}

/// The lost call text of `payload`, when the text form and the lost call
/// bound accept it.
fn text_of_payload(payload: &str) -> Option<LostCallText> {
    match encode_text_form(TextFormKind::OutcomeUnknown, payload.as_bytes()) {
        Ok(text) => LostCallText::new(text).ok(),
        Err(_) => None,
    }
}

/// The text of a record that names only its operation: a few dozen bytes.
pub(super) fn named_text(op: &'static str) -> LostCallText {
    match text_of_payload(&format!("{{\"{key}\":\"{op}\"}}", key = member::OP)) {
        Some(text) => text,
        None => constant_outside_bound(),
    }
}

/// The empty list of run ids of a command.
fn no_runs() -> BoundedRunIds {
    match BoundedRunIds::new(Vec::new()) {
        Ok(ids) => ids,
        Err(_) => constant_outside_bound(),
    }
}

/// The defect of a constant of the core that is outside its own bound.
fn constant_outside_bound() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::Conversion),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::ConstantOutsideItsBound,
        },
    }
    .raise()
}

/// The failure of a call whose record retention may have deleted: the run to
/// reconcile by, or no run when the call names none (a queue, limit, schedule
/// or worker command; the subject names its target).
pub(crate) fn record_lost_to_retention(run: Option<RunId>, detail: &str) -> Failure {
    let run_ids = match run {
        Some(id) => match NonEmptyRunIds::new(vec![id]) {
            Ok(ids) => RunsToReconcile::Runs(ids),
            Err(_) => constant_outside_bound(),
        },
        None => RunsToReconcile::NoRunExists,
    };
    Failure::refused(RefusalKind::OutcomeUnknowable { run_ids }, detail)
}

/// The time of an answer of "already in the target state" that has no stored
/// time: the database time.
///
/// Errors: the failure of the read at `site`.
pub(crate) async fn no_op_time(
    on: &Connected,
    pools: &OpenPools,
    site: &CallSite,
) -> Result<DateTime<Utc>, Failure> {
    crate::broker::ops::database_time::read_database_time(pools.main(), on.statement_log())
        .await
        .map_err(|error| error.failure(site))
}

/// The argument that a page refusal names: the size, or the cursor. Pure.
pub(crate) fn page_field(
    error: &crate::core::history::reads::pages::PageRequestError,
) -> CallField {
    use crate::core::history::reads::pages::PageRequestError;
    match error {
        PageRequestError::SizeOutOfRange { .. } => CallField::PageSize,
        PageRequestError::InvalidCursor(_) | PageRequestError::CursorOfAnotherList => {
            CallField::After
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::repeat::decode_text_form;
    use serde_json::json;

    #[test]
    fn a_lost_command_record_holds_the_operation_and_its_fields_as_one_json_object() {
        let record = command_record(
            CallName::PauseQueue,
            "pause_queue",
            json!({"queue": "default", "reason": "r"}),
        );
        assert_eq!(record.call(), CallName::PauseQueue);
        assert!(record.new_runs().ids().is_empty());
        let payload = decode_text_form(TextFormKind::OutcomeUnknown, record.text().as_str())
            .expect("the text form decodes");
        assert_eq!(payload.first(), Some(&b'{'));
        let object: Value = serde_json::from_slice(&payload).expect("a JSON object");
        assert_eq!(object["op"], "pause_queue");
        assert_eq!(object["queue"], "default");
    }

    #[test]
    fn a_field_that_is_no_object_is_kept_under_the_name_fields() {
        let record = command_record(CallName::PauseQueue, "pause_queue", json!([1, 2]));
        let payload = decode_text_form(TextFormKind::OutcomeUnknown, record.text().as_str())
            .expect("the text form decodes");
        let object: Value = serde_json::from_slice(&payload).expect("a JSON object");
        assert_eq!(object["fields"], json!([1, 2]));
    }

    #[test]
    fn a_command_of_a_run_issues_as_a_task_run_from_an_attempt_and_as_an_operator_from_the_app() {
        use crate::core::lifecycle::AttemptFence;
        let id = uuid::Uuid::from_u128(7);
        let fence = AttemptFence::new(id, 1, 1, 1).expect("a fence");
        assert!(matches!(
            issuer_of(CallOrigin::App),
            CommandIssuer::Operator
        ));
        assert!(matches!(
            issuer_of(CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(fence))),
            CommandIssuer::TaskRun { task_run_id } if task_run_id == id
        ));
    }

    #[test]
    fn a_record_that_retention_swept_names_no_run_for_a_command_that_has_none() {
        let failure = record_lost_to_retention(None, "swept");
        let Failure::Refused { kind, .. } = failure else {
            panic!("a swept record without a run is a refusal");
        };
        assert_eq!(
            kind,
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::NoRunExists
            }
        );
    }
}
