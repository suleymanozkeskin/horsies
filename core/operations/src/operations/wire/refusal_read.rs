//! The reader of the refusal record of a call: the inverse of
//! [`refusal_record`](crate::operations::wire::refusal_record::refusal_record)
//! for every class of [`RefusalKind`].
//!
//! A typed body in a task child reads the record that the worker parent wrote
//! for a refusal of an attempt call (`attempt.output.write`,
//! `attempt.publish`, `attempt.read_published`, and the operations of
//! `attempt.app`). The reader covers every class, so a refusal of any
//! operation reads back as the refusal that the parent made.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::operations::{CallName, LostCallKeying, LostCallRecord, LostCallText};
use perennial_core_model::catalog::{
    CodeEnum, DeployCode, InvalidCallCode, RunEndKind, TaskRunStateCode, TransientCode,
    WorkflowRunStateCode,
};
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    ApplyRefusedCause, BatchIndex, BatchItemCause, BoundedRunIds, CallField, CallerStatementCause,
    CurrentQuarantine, KeyText, NameKind, NamedTarget, NonEmptyRunIds, Refusal, RefusalCode,
    RefusalDetail, RefusalKind, RefusalSubject, RegisteredName, RunId, RunStateCode,
    RunsToReconcile, SchemaVersions, SubjectTarget, WorkflowRunId,
};
use perennial_core_model::wire::read::{
    ReadFailure, ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea,
};

/// Why a refusal record is not the record of a refusal.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RefusalRecordUnreadable {
    /// The record has not the shape that the writer gives.
    #[error("the refusal record has not its shape at {}: {}", .0.path, .0.cause.words())]
    Shape(ShapeRefused),
    /// A member is outside the bound of its type (a list or a text too long).
    #[error("the refusal record holds a value outside its bound: {detail}")]
    BoundBroken { detail: String },
}

impl From<ReadFailure> for RefusalRecordUnreadable {
    fn from(failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::Shape(shape) => Self::Shape(shape),
            ReadFailure::Value(refused) => Self::BoundBroken {
                detail: refused.detail,
            },
        }
    }
}

/// A value of the record that a bounded type refused.
fn broken(from: &Reader<'_>, what: &str) -> ReadFailure {
    from.refuse(InvalidCallCode::ValueTooLarge, what.to_owned())
}

fn count_of(from: &Reader<'_>) -> Result<u32, ReadFailure> {
    u32::try_from(from.integer()?).map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
}

fn instant_of(from: &Reader<'_>, name: &str) -> Result<DateTime<Utc>, ReadFailure> {
    DateTime::<Utc>::read(&from.member(name)?)
}

fn run_of(from: &Reader<'_>, name: &str) -> Result<RunId, ReadFailure> {
    RunId::read(&from.member(name)?)
}

fn workflow_of(from: &Reader<'_>, name: &str) -> Result<WorkflowRunId, ReadFailure> {
    WorkflowRunId::read(&from.member(name)?)
}

fn name_of(from: &Reader<'_>, name: &str) -> Result<RegisteredName, ReadFailure> {
    RegisteredName::read(&from.member(name)?)
}

fn runs_of(from: &Reader<'_>) -> Result<Vec<RunId>, ReadFailure> {
    from.items()?.iter().map(RunId::read).collect()
}

fn named_target_of(from: &Reader<'_>) -> Result<NamedTarget, ReadFailure> {
    let kind_reader = from.member("name_kind")?;
    let kind = match kind_reader.text()? {
        "TASK" => NameKind::Task,
        "WORKFLOW" => NameKind::Workflow,
        "SCHEDULE" => NameKind::Schedule,
        "QUEUE" => NameKind::Queue,
        "RUN_LIMIT" => NameKind::RunLimit,
        _ => return Err(kind_reader.shape(ShapeCause::VariantUnknown)),
    };
    Ok(NamedTarget {
        kind,
        name: name_of(from, "name")?,
    })
}

fn run_state_of(from: &Reader<'_>) -> Result<RunStateCode, ReadFailure> {
    let kind = from.member("run_kind")?;
    let state = from.member("state")?;
    match kind.text()? {
        "task" => TaskRunStateCode::read(&state).map(RunStateCode::Task),
        "workflow" => WorkflowRunStateCode::read(&state).map(RunStateCode::Workflow),
        _ => Err(kind.shape(ShapeCause::VariantUnknown)),
    }
}

/// The member `name` as the code that `parse` reads from its text.
fn code_of<C>(
    from: &Reader<'_>,
    name: &str,
    parse: fn(&str) -> Option<C>,
) -> Result<C, ReadFailure> {
    let code = from.member(name)?;
    parse(code.text()?).ok_or_else(|| code.shape(ShapeCause::VariantUnknown))
}

fn field_of(from: &Reader<'_>) -> Result<CallField, ReadFailure> {
    let field = from.member("field")?;
    CallField::of_text(field.text()?).ok_or_else(|| field.shape(ShapeCause::VariantUnknown))
}

fn invalid_call_of(from: &Reader<'_>) -> Result<(InvalidCallCode, CallField), ReadFailure> {
    Ok((
        code_of(from, "code", InvalidCallCode::from_str_code)?,
        field_of(from)?,
    ))
}

/// The class of a record that has no member besides the common ones.
fn payloadless_kind(class: &str) -> Option<RefusalKind> {
    Some(match class {
        "ScheduleNameTaken" => RefusalKind::ScheduleNameTaken,
        "RunNotFound" => RefusalKind::RunNotFound,
        "RunDroppedByRetention" => RefusalKind::RunDroppedByRetention,
        "RunDroppedOutsideRetention" => RefusalKind::RunDroppedOutsideRetention,
        "SignalRefusedWorkflowRunEnding" => RefusalKind::SignalRefusedWorkflowRunEnding,
        "AttemptLostClaim" => RefusalKind::AttemptLostClaim,
        "OutputAfterLimit" => RefusalKind::OutputAfterLimit,
        "InlineStepHasNoOutput" => RefusalKind::InlineStepHasNoOutput,
        "ScheduleWasRemoved" => RefusalKind::ScheduleWasRemoved,
        "RepeatRefusedFirstCallNotCommitted" => RefusalKind::RepeatRefusedFirstCallNotCommitted,
        "RunNotFoundMayStillCommit" => RefusalKind::RunNotFoundMayStillCommit,
        "CancelRefusedTaskRunning" => RefusalKind::CancelRefusedTaskRunning,
        "OutcomeUnknownCallAgain" => RefusalKind::OutcomeUnknownCallAgain,
        "OutcomeUnknownReadsTheState" => RefusalKind::OutcomeUnknownReadsTheState,
        "TokenOfAnotherRun" => RefusalKind::TokenOfAnotherRun,
        "WaitTargetRunsInsideWakeUp" => RefusalKind::WaitTargetRunsInsideWakeUp,
        "CommandOnOwnRun" => RefusalKind::CommandOnOwnRun,
        "VersionMoveChangesRunLimit" => RefusalKind::VersionMoveChangesRunLimit,
        "FeedPositionAheadOfReader" => RefusalKind::FeedPositionAheadOfReader,
        "ScheduleOwnedByCode" => RefusalKind::ScheduleOwnedByCode,
        "NotQuarantined" => RefusalKind::NotQuarantined,
        "RerunRefusedSourceCompleted" => RefusalKind::RerunRefusedSourceCompleted,
        "StepNotInGraph" => RefusalKind::StepNotInGraph,
        "IdRangeClosed" => RefusalKind::IdRangeClosed,
        "WorkerNotFound" => RefusalKind::WorkerNotFound,
        "ValueErased" => RefusalKind::ValueErased,
        "RerunRefusedSourceNotEnded" => RefusalKind::RerunRefusedSourceNotEnded,
        "StepNotRecordedYet" => RefusalKind::StepNotRecordedYet,
        "GraphNotBuiltYet" => RefusalKind::GraphNotBuiltYet,
        "FeedReaderNotRegistered" => RefusalKind::FeedReaderNotRegistered,
        "CommandIdReused" => RefusalKind::CommandIdReused,
        _ => return None,
    })
}

/// The classes that name runs.
fn run_payload_kind(class: &str, record: &Reader<'_>) -> Result<Option<RefusalKind>, ReadFailure> {
    Ok(Some(match class {
        "KeyConflict" => RefusalKind::KeyConflict {
            existing: run_of(record, "existing")?,
        },
        "RunOfAnotherDefinition" => RefusalKind::RunOfAnotherDefinition {
            found: named_target_of(&record.member("found")?)?,
        },
        "TaskRunIsStepOfWorkflowRun" => RefusalKind::TaskRunIsStepOfWorkflowRun {
            workflow_run: workflow_of(record, "workflow_run")?,
        },
        "RerunSourceIsChild" => RefusalKind::RerunSourceIsChild {
            root: workflow_of(record, "root")?,
        },
        "FireTimeTakenByAnotherRun" => RefusalKind::FireTimeTakenByAnotherRun {
            run: run_of(record, "run")?,
        },
        "KeyRunEnding" => RefusalKind::KeyRunEnding {
            run: workflow_of(record, "run")?,
        },
        "ChildStepKeptRunning" => RefusalKind::ChildStepKeptRunning {
            child: workflow_of(record, "child")?,
            parent_ended_at: instant_of(record, "parent_ended_at")?,
        },
        "KeyRunEndedInsideWindow" => RefusalKind::KeyRunEndedInsideWindow {
            ended_run: workflow_of(record, "ended_run")?,
            window_ends_at: instant_of(record, "window_ends_at")?,
        },
        "KeyRunEndedKeyKeptForever" => RefusalKind::KeyRunEndedKeyKeptForever {
            ended_run: workflow_of(record, "ended_run")?,
        },
        "OutcomeUnknown" => RefusalKind::OutcomeUnknown {
            lost_call: lost_call_of(&record.member("lost_call")?)?,
            why: why_of(&record.member("why")?)?,
        },
        "OutcomeUnknowable" => RefusalKind::OutcomeUnknowable {
            run_ids: runs_to_reconcile_of(&record.member("run_ids")?)?,
        },
        _ => return Ok(None),
    }))
}

fn why_of(from: &Reader<'_>) -> Result<WhyUnknown, ReadFailure> {
    let kind = from.member("kind")?;
    match kind.text()? {
        "REPLY_LOST" => Ok(WhyUnknown::ReplyLost),
        "WORK_ENDED_WITH_NO_ANSWER" => Ok(WhyUnknown::WorkEndedWithNoAnswer),
        "REPEAT_REFUSED_FIRST_MAY_ARRIVE" => Ok(WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal: code_of(from, "refusal", RefusalCode::from_wire_value)?,
            final_from: instant_of(from, "final_from")?,
        }),
        "REPEAT_REFUSED_FIRST_STILL_RUNS" => Ok(WhyUnknown::RepeatRefusedFirstStillRuns {
            refusal: code_of(from, "refusal", RefusalCode::from_wire_value)?,
        }),
        _ => Err(kind.shape(ShapeCause::VariantUnknown)),
    }
}

fn lost_call_of(from: &Reader<'_>) -> Result<LostCallRecord, ReadFailure> {
    let call = call_name_at(&from.member("call")?)?;
    let runs = BoundedRunIds::new(runs_of(&from.member("new_runs")?)?)
        .map_err(|error| broken(from, &error.to_string()))?;
    let text = LostCallText::new(from.member("text")?.text()?.to_owned())
        .map_err(|error| broken(from, &error.to_string()))?;
    let keying_member = from.member("keying")?;
    let keying = LostCallKeying::from_wire_text(keying_member.text()?)
        .ok_or_else(|| keying_member.shape(ShapeCause::VariantUnknown))?;
    Ok(LostCallRecord::new(call, runs, text, keying))
}

fn runs_to_reconcile_of(from: &Reader<'_>) -> Result<RunsToReconcile, ReadFailure> {
    let kind = from.member("kind")?;
    match kind.text()? {
        "runs" => NonEmptyRunIds::new(runs_of(&from.member("runs")?)?)
            .map(RunsToReconcile::Runs)
            .map_err(|error| broken(from, &error.to_string())),
        "no_run_exists" => Ok(RunsToReconcile::NoRunExists),
        _ => Err(kind.shape(ShapeCause::VariantUnknown)),
    }
}

/// The classes that carry a count, a time, a name or a state.
fn value_payload_kind(
    class: &str,
    record: &Reader<'_>,
) -> Result<Option<RefusalKind>, ReadFailure> {
    Ok(Some(match class {
        "SignalDedupKeyConflict" => RefusalKind::SignalDedupKeyConflict {
            first_sent_at: instant_of(record, "first_sent_at")?,
        },
        "RunAlreadyEnded" => RefusalKind::RunAlreadyEnded {
            end: RunEndKind::read(&record.member("end")?)?,
            ended_at: instant_of(record, "ended_at")?,
        },
        "RunLimitFull" => RefusalKind::RunLimitFull {
            limit: name_of(record, "limit")?,
            max_open: count_of(&record.member("max_open")?)?,
        },
        "CommandNotAllowedInState" => RefusalKind::CommandNotAllowedInState {
            state: run_state_of(&record.member("state")?)?,
        },
        "SignalBufferFull" => RefusalKind::SignalBufferFull {
            buffer_limit: count_of(&record.member("buffer_limit")?)?,
        },
        "ItemLimitReached" => RefusalKind::ItemLimitReached {
            items: count_of(&record.member("items")?)?,
        },
        "NewSegmentWithOpenSteps" => RefusalKind::NewSegmentWithOpenSteps {
            open_steps: count_of(&record.member("open_steps")?)?,
        },
        "VersionMoveDropsBufferedSignal" => RefusalKind::VersionMoveDropsBufferedSignal {
            signal: name_of(record, "signal")?,
        },
        "SignalAlreadyReplied" => RefusalKind::SignalAlreadyReplied {
            replied_at: instant_of(record, "replied_at")?,
        },
        "WorkerAlreadyDeclaredDead" => RefusalKind::WorkerAlreadyDeclaredDead {
            dead_at: instant_of(record, "dead_at")?,
        },
        "FeedGap" => RefusalKind::FeedGap {
            lowest_position: feed_position_of(&record.member("lowest_position")?)?,
        },
        "QuarantineNotCurrent" => RefusalKind::QuarantineNotCurrent {
            current: current_quarantine_of(&record.member("current")?)?,
        },
        _ => return Ok(None),
    }))
}

fn feed_position_of(from: &Reader<'_>) -> Result<FeedPositionText, ReadFailure> {
    FeedPositionText::read(&from.member("text")?)
}

fn current_quarantine_of(from: &Reader<'_>) -> Result<CurrentQuarantine, ReadFailure> {
    let kind = from.member("kind")?;
    match kind.text()? {
        "quarantine" => {
            QuarantineId::read(&from.member("quarantine_id")?).map(CurrentQuarantine::Quarantine)
        }
        "no_quarantine" => Ok(CurrentQuarantine::NoQuarantine),
        _ => Err(kind.shape(ShapeCause::VariantUnknown)),
    }
}

/// The classes that carry the cause of another class.
fn cause_payload_kind(
    class: &str,
    record: &Reader<'_>,
) -> Result<Option<RefusalKind>, ReadFailure> {
    Ok(Some(match class {
        "ApplyRefused" => RefusalKind::ApplyRefused {
            cause: apply_cause_of(&record.member("cause")?)?,
        },
        "CallerTransactionFailed" => RefusalKind::CallerTransactionFailed {
            cause: caller_cause_of(&record.member("cause")?)?,
        },
        "BatchItemRefused" => RefusalKind::BatchItemRefused {
            item: batch_index_of(record)?,
            cause: batch_cause_of(&record.member("cause")?)?,
        },
        "BatchItemRunLimitFull" => RefusalKind::BatchItemRunLimitFull {
            item: batch_index_of(record)?,
            limit: name_of(record, "limit")?,
        },
        "BatchItemKeyConflict" => RefusalKind::BatchItemKeyConflict {
            item: batch_index_of(record)?,
            existing: run_of(record, "existing")?,
        },
        _ => return Ok(None),
    }))
}

fn batch_index_of(from: &Reader<'_>) -> Result<BatchIndex, ReadFailure> {
    let item = from.member("item")?;
    let index = usize::try_from(item.integer()?)
        .map_err(|_| item.shape(ShapeCause::IntegerOutsideWireRange))?;
    BatchIndex::new(index).map_err(|error| broken(&item, &error.to_string()))
}

fn apply_cause_of(from: &Reader<'_>) -> Result<ApplyRefusedCause, ReadFailure> {
    let class = from.member("class")?;
    match class.text()? {
        "Deploy" => code_of(from, "code", DeployCode::from_str_code).map(ApplyRefusedCause::Deploy),
        "InvalidCall" => invalid_call_of(from)
            .map(|(code, field)| ApplyRefusedCause::InvalidCall { code, field }),
        _ => Err(class.shape(ShapeCause::VariantUnknown)),
    }
}

/// The cause of the class `CallerTransaction` whose code is `text`; `None` for another
/// code. Pure.
fn caller_transaction_cause_of(text: &str) -> Option<CallerStatementCause> {
    [
        CallerStatementCause::TransactionAlreadyAborted,
        CallerStatementCause::SqlstateNotClassified,
        CallerStatementCause::CallerDriverFailed,
    ]
    .into_iter()
    .find(|cause| cause.code().wire_value() == text)
}

fn caller_cause_of(from: &Reader<'_>) -> Result<CallerStatementCause, ReadFailure> {
    let class = from.member("class")?;
    match class.text()? {
        "Transient" => {
            code_of(from, "code", TransientCode::from_str_code).map(CallerStatementCause::Transient)
        }
        "Deploy" => {
            code_of(from, "code", DeployCode::from_str_code).map(CallerStatementCause::Deploy)
        }
        "CallerTransaction" => code_of(from, "code", caller_transaction_cause_of),
        _ => Err(class.shape(ShapeCause::VariantUnknown)),
    }
}

fn batch_cause_of(from: &Reader<'_>) -> Result<BatchItemCause, ReadFailure> {
    let class = from.member("class")?;
    match class.text()? {
        "InvalidCall" => {
            invalid_call_of(from).map(|(code, field)| BatchItemCause::InvalidCall { code, field })
        }
        _ => Err(class.shape(ShapeCause::VariantUnknown)),
    }
}

/// The class of the record, with the data of the class.
fn kind_of(record: &Reader<'_>) -> Result<RefusalKind, ReadFailure> {
    let class_reader = record.member("class")?;
    let class = class_reader.text()?;
    match class {
        "Transient" => {
            return code_of(record, "code", TransientCode::from_str_code)
                .map(RefusalKind::Transient)
        }
        "Deploy" => {
            return code_of(record, "code", DeployCode::from_str_code).map(RefusalKind::Deploy)
        }
        "InvalidCall" => {
            return invalid_call_of(record)
                .map(|(code, field)| RefusalKind::InvalidCall { code, field })
        }
        _ => {}
    }
    if let Some(kind) = payloadless_kind(class) {
        return Ok(kind);
    }
    if let Some(kind) = run_payload_kind(class, record)? {
        return Ok(kind);
    }
    if let Some(kind) = value_payload_kind(class, record)? {
        return Ok(kind);
    }
    cause_payload_kind(class, record)?.ok_or_else(|| class_reader.shape(ShapeCause::VariantUnknown))
}

fn schema_versions_of(from: &Reader<'_>) -> Result<SchemaVersions, ReadFailure> {
    let found = from.member("found")?.integer()?;
    let build = from.member("build")?.integer()?;
    let oldest_served = match from.optional_member("oldest_served")? {
        Some(member) => Some(member.integer()?),
        None => None,
    };
    Ok(SchemaVersions {
        found,
        build,
        oldest_served,
    })
}

fn target_of(from: &Reader<'_>) -> Result<SubjectTarget, ReadFailure> {
    let Some(target) = from.optional_member("target")? else {
        return Ok(SubjectTarget::NoTarget);
    };
    let kind = target.member("kind")?;
    match kind.text()? {
        "run" => run_of(&target, "run").map(SubjectTarget::Run),
        "named" => named_target_of(&target.member("named")?).map(SubjectTarget::Named),
        "schema_versions" => schema_versions_of(&target).map(SubjectTarget::SchemaVersions),
        _ => Err(kind.shape(ShapeCause::VariantUnknown)),
    }
}

/// The call that the text at `from` names.
///
/// Errors: a shape failure for a value that is no text or names no call.
pub(crate) fn call_name_at(from: &Reader<'_>) -> Result<CallName, ReadFailure> {
    let text = from.text()?;
    CallName::ALL
        .into_iter()
        .find(|call| call.wire_value() == text)
        .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
}

fn subject_of(from: &Reader<'_>) -> Result<RefusalSubject, ReadFailure> {
    Ok(RefusalSubject {
        call: call_name_at(&from.member("call")?)?,
        target: target_of(from)?,
    })
}

fn refusal_of(record: &Reader<'_>) -> Result<Refusal, ReadFailure> {
    let detail = record.member("detail")?;
    Ok(Refusal::new(
        kind_of(record)?,
        subject_of(&record.member("subject")?)?,
        RefusalDetail::new(detail.text()?),
    ))
}

#[cfg(test)]
mod tests;

/// The refusal that `record` is.
///
/// Errors: [`RefusalRecordUnreadable`] for a record that is not the record of
/// a refusal.
pub fn read_refusal(record: &Value) -> Result<Refusal, RefusalRecordUnreadable> {
    let reader = Reader::root(record, ValueArea::new(&[]));
    refusal_of(&reader).map_err(RefusalRecordUnreadable::from)
}
