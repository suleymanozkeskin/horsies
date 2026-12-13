//! The reader of the refusal record of an attempt call: the inverse of
//! [`refusal_record`](crate::operations::wire::refusal_record::refusal_record)
//! for the classes that the attempt operations answer (`attempt.output.write`,
//! `attempt.publish`, `attempt.read_published`).
//!
//! A typed body in a task child reads the record that the worker parent wrote
//! for a refusal. A class that no attempt operation answers is not read: the
//! parent never writes one for these calls, so it is a defect of the relay.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;
use uuid::Uuid;

use crate::catalog::{CodeEnum, DeployCode, InvalidCallCode, TransientCode};
use crate::operations::CallName;
use crate::refusal::{
    CallField, Refusal, RefusalDetail, RefusalKind, RefusalSubject, RunId, SubjectTarget,
    TaskRunId, WorkflowRunId,
};

/// Why a refusal record is not the record of an attempt call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RefusalRecordUnreadable {
    /// The record is no JSON object, or lacks a member that every record has.
    #[error("the refusal record has no member `{member}`")]
    MemberMissing { member: &'static str },
    /// The class is not one that an attempt operation answers.
    #[error("the refusal class `{class}` is not an answer of an attempt call")]
    ClassOutsideAttemptCalls { class: String },
    /// A code, a call name or an argument name that the catalog does not have.
    #[error("the refusal record names `{text}`, which the catalog of `{catalog}` does not have")]
    NameUnknown { catalog: &'static str, text: String },
    /// A target that no attempt operation names.
    #[error("the refusal record has a target that no attempt call names")]
    TargetUnreadable,
}

fn text_of<'a>(
    record: &'a Value,
    member: &'static str,
) -> Result<&'a str, RefusalRecordUnreadable> {
    record
        .get(member)
        .and_then(Value::as_str)
        .ok_or(RefusalRecordUnreadable::MemberMissing { member })
}

fn target_of(record: &Value) -> Result<SubjectTarget, RefusalRecordUnreadable> {
    let subject = record
        .get("subject")
        .ok_or(RefusalRecordUnreadable::MemberMissing { member: "subject" })?;
    match subject.get("target") {
        None | Some(Value::Null) => Ok(SubjectTarget::NoTarget),
        Some(target) => run_target(target),
    }
}

/// The run that `{"kind": "run", "run": {"kind": "task", "id": ...}}` names.
fn run_target(target: &Value) -> Result<SubjectTarget, RefusalRecordUnreadable> {
    let unreadable = || RefusalRecordUnreadable::TargetUnreadable;
    let (Some("run"), Some(run)) = (
        target.get("kind").and_then(Value::as_str),
        target.get("run"),
    ) else {
        return Err(unreadable());
    };
    let id = run
        .get("id")
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok())
        .ok_or_else(unreadable)?;
    match run.get("kind").and_then(Value::as_str) {
        Some("task") => Ok(SubjectTarget::Run(RunId::Task(TaskRunId::new(id)))),
        Some("workflow") => Ok(SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(id)))),
        _ => Err(unreadable()),
    }
}

fn unknown(catalog: &'static str, text: &str) -> RefusalRecordUnreadable {
    RefusalRecordUnreadable::NameUnknown {
        catalog,
        text: text.to_owned(),
    }
}

/// The class of the record, with its code for the classes that carry one.
fn kind_of(record: &Value) -> Result<RefusalKind, RefusalRecordUnreadable> {
    let class = text_of(record, "class")?;
    match class {
        "Transient" => {
            let code = text_of(record, "code")?;
            TransientCode::from_str_code(code)
                .map(RefusalKind::Transient)
                .ok_or_else(|| unknown("TransientCode", code))
        }
        "Deploy" => {
            let code = text_of(record, "code")?;
            DeployCode::from_str_code(code)
                .map(RefusalKind::Deploy)
                .ok_or_else(|| unknown("DeployCode", code))
        }
        "InvalidCall" => {
            let code = text_of(record, "code")?;
            let field = text_of(record, "field")?;
            Ok(RefusalKind::InvalidCall {
                code: InvalidCallCode::from_str_code(code)
                    .ok_or_else(|| unknown("InvalidCallCode", code))?,
                field: CallField::of_text(field).ok_or_else(|| unknown("CallField", field))?,
            })
        }
        "AttemptLostClaim" => Ok(RefusalKind::AttemptLostClaim),
        "OutputAfterLimit" => Ok(RefusalKind::OutputAfterLimit),
        "OutcomeUnknownCallAgain" => Ok(RefusalKind::OutcomeUnknownCallAgain),
        "ValueErased" => Ok(RefusalKind::ValueErased),
        other => Err(RefusalRecordUnreadable::ClassOutsideAttemptCalls {
            class: other.to_owned(),
        }),
    }
}

/// The refusal that `record` is.
///
/// Errors: [`RefusalRecordUnreadable`] for a record that is not the record of
/// a refusal that an attempt operation answers.
pub fn read_attempt_refusal(record: &Value) -> Result<Refusal, RefusalRecordUnreadable> {
    let call_text = record
        .get("subject")
        .and_then(|subject| subject.get("call"))
        .and_then(Value::as_str)
        .ok_or(RefusalRecordUnreadable::MemberMissing {
            member: "subject.call",
        })?;
    let call = CallName::ALL
        .into_iter()
        .find(|call| call.wire_value() == call_text)
        .ok_or_else(|| unknown("CallName", call_text))?;
    let detail = text_of(record, "detail")?;
    Ok(Refusal::new(
        kind_of(record)?,
        RefusalSubject {
            call,
            target: target_of(record)?,
        },
        RefusalDetail::new(detail),
    ))
}
