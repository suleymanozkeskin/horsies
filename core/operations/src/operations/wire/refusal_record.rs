//! The refusal record of a refused call: the JSON that a host decoder turns
//! into the refusal class of its language.
//!
//! ```text
//! {"class": "<RefusalKind variant>", "code": "...", "retry": "...",
//!  "subject": {"call": "SEND", "target": ...}, "detail": "...",
//!  "field": "<argument, only for InvalidCall>", ...payload members}
//! ```
//! The payload members follow the data of the class. A class that has none
//! writes none.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Map, Value};

use crate::operations::wire::run::raise_unwritable;
use perennial_core_model::catalog::CodeEnum;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    ApplyRefusedCause, BatchItemCause, CallerStatementCause, CurrentQuarantine, NameKind, Refusal,
    RefusalKind, RunStateCode, RunsToReconcile, SubjectTarget,
};
use perennial_core_model::wire::scalars::*;
use perennial_core_model::wire::write::{WireOut, WriteWire};

/// The name of the class of `kind`: its variant name.
pub fn class_name(kind: &RefusalKind) -> &'static str {
    match kind {
        RefusalKind::Transient(_) => "Transient",
        RefusalKind::Deploy(_) => "Deploy",
        RefusalKind::InvalidCall { .. } => "InvalidCall",
        RefusalKind::KeyConflict { .. } => "KeyConflict",
        RefusalKind::RunOfAnotherDefinition { .. } => "RunOfAnotherDefinition",
        RefusalKind::TaskRunIsStepOfWorkflowRun { .. } => "TaskRunIsStepOfWorkflowRun",
        RefusalKind::SignalDedupKeyConflict { .. } => "SignalDedupKeyConflict",
        RefusalKind::ScheduleNameTaken => "ScheduleNameTaken",
        RefusalKind::RunNotFound => "RunNotFound",
        RefusalKind::RunDroppedByRetention => "RunDroppedByRetention",
        RefusalKind::RunDroppedOutsideRetention => "RunDroppedOutsideRetention",
        RefusalKind::RunAlreadyEnded { .. } => "RunAlreadyEnded",
        RefusalKind::SignalRefusedWorkflowRunEnding => "SignalRefusedWorkflowRunEnding",
        RefusalKind::AttemptLostClaim => "AttemptLostClaim",
        RefusalKind::OutputAfterLimit => "OutputAfterLimit",
        RefusalKind::InlineStepHasNoOutput => "InlineStepHasNoOutput",
        RefusalKind::SignalAlreadyReplied { .. } => "SignalAlreadyReplied",
        RefusalKind::ScheduleWasRemoved => "ScheduleWasRemoved",
        RefusalKind::RepeatRefusedFirstCallNotCommitted => "RepeatRefusedFirstCallNotCommitted",
        RefusalKind::RunLimitFull { .. } => "RunLimitFull",
        RefusalKind::RunNotFoundMayStillCommit => "RunNotFoundMayStillCommit",
        RefusalKind::CommandNotAllowedInState { .. } => "CommandNotAllowedInState",
        RefusalKind::CancelRefusedTaskRunning => "CancelRefusedTaskRunning",
        RefusalKind::SignalBufferFull { .. } => "SignalBufferFull",
        RefusalKind::ItemLimitReached { .. } => "ItemLimitReached",
        RefusalKind::ApplyRefused { .. } => "ApplyRefused",
        RefusalKind::OutcomeUnknown { .. } => "OutcomeUnknown",
        RefusalKind::OutcomeUnknownCallAgain => "OutcomeUnknownCallAgain",
        RefusalKind::OutcomeUnknownReadsTheState => "OutcomeUnknownReadsTheState",
        RefusalKind::OutcomeUnknowable { .. } => "OutcomeUnknowable",
        RefusalKind::CallerTransactionFailed { .. } => "CallerTransactionFailed",
        RefusalKind::RerunSourceIsChild { .. } => "RerunSourceIsChild",
        RefusalKind::TokenOfAnotherRun => "TokenOfAnotherRun",
        RefusalKind::WaitTargetRunsInsideWakeUp => "WaitTargetRunsInsideWakeUp",
        RefusalKind::CommandOnOwnRun => "CommandOnOwnRun",
        RefusalKind::NewSegmentWithOpenSteps { .. } => "NewSegmentWithOpenSteps",
        RefusalKind::VersionMoveChangesRunLimit => "VersionMoveChangesRunLimit",
        RefusalKind::VersionMoveDropsBufferedSignal { .. } => "VersionMoveDropsBufferedSignal",
        RefusalKind::FireTimeTakenByAnotherRun { .. } => "FireTimeTakenByAnotherRun",
        RefusalKind::FeedPositionAheadOfReader => "FeedPositionAheadOfReader",
        RefusalKind::ScheduleOwnedByCode => "ScheduleOwnedByCode",
        RefusalKind::BatchItemRefused { .. } => "BatchItemRefused",
        RefusalKind::BatchItemRunLimitFull { .. } => "BatchItemRunLimitFull",
        RefusalKind::BatchItemKeyConflict { .. } => "BatchItemKeyConflict",
        RefusalKind::NotQuarantined => "NotQuarantined",
        RefusalKind::QuarantineNotCurrent { .. } => "QuarantineNotCurrent",
        RefusalKind::RerunRefusedSourceCompleted => "RerunRefusedSourceCompleted",
        RefusalKind::StepNotInGraph => "StepNotInGraph",
        RefusalKind::FeedGap { .. } => "FeedGap",
        RefusalKind::IdRangeClosed => "IdRangeClosed",
        RefusalKind::WorkerNotFound => "WorkerNotFound",
        RefusalKind::WorkerAlreadyDeclaredDead { .. } => "WorkerAlreadyDeclaredDead",
        RefusalKind::ValueErased => "ValueErased",
        RefusalKind::RerunRefusedSourceNotEnded => "RerunRefusedSourceNotEnded",
        RefusalKind::KeyRunEnding { .. } => "KeyRunEnding",
        RefusalKind::KeyRunEndedInsideWindow { .. } => "KeyRunEndedInsideWindow",
        RefusalKind::KeyRunEndedKeyKeptForever { .. } => "KeyRunEndedKeyKeptForever",
        RefusalKind::StepNotRecordedYet => "StepNotRecordedYet",
        RefusalKind::GraphNotBuiltYet => "GraphNotBuiltYet",
        RefusalKind::FeedReaderNotRegistered => "FeedReaderNotRegistered",
        RefusalKind::ChildStepKeptRunning { .. } => "ChildStepKeptRunning",
        RefusalKind::CommandIdReused => "CommandIdReused",
    }
}

fn run_json(run: &perennial_core_model::refusal::RunId) -> Value {
    run.write(&mut WireOut::new())
}

fn runs_json(runs: &[perennial_core_model::refusal::RunId]) -> Value {
    Value::Array(runs.iter().map(run_json).collect())
}

fn workflow_json(run: &perennial_core_model::refusal::WorkflowRunId) -> Value {
    run.write(&mut WireOut::new())
}

fn instant_json(at: &chrono::DateTime<chrono::Utc>) -> Value {
    json!(at.timestamp_micros())
}

/// The v9 text of the kind of a registered name.
const fn name_kind_text(kind: NameKind) -> &'static str {
    match kind {
        NameKind::Task => "TASK",
        NameKind::Workflow => "WORKFLOW",
        NameKind::Schedule => "SCHEDULE",
        NameKind::Queue => "QUEUE",
        NameKind::RunLimit => "RUN_LIMIT",
    }
}

fn named_json(target: &perennial_core_model::refusal::NamedTarget) -> Value {
    json!({"name_kind": name_kind_text(target.kind), "name": target.name.as_str()})
}

fn state_json(state: &RunStateCode) -> Value {
    match state {
        RunStateCode::Task(code) => json!({"run_kind": "task", "state": code.as_str()}),
        RunStateCode::Workflow(code) => json!({"run_kind": "workflow", "state": code.as_str()}),
    }
}

fn caller_cause_json(cause: &CallerStatementCause) -> Value {
    match cause {
        CallerStatementCause::Transient(code) => {
            json!({"class": "Transient", "code": code.as_str()})
        }
        CallerStatementCause::Deploy(code) => json!({"class": "Deploy", "code": code.as_str()}),
        CallerStatementCause::TransactionAlreadyAborted
        | CallerStatementCause::SqlstateNotClassified
        | CallerStatementCause::CallerDriverFailed => json!({
            "class": "CallerTransaction",
            "code": cause.code().wire_value(),
        }),
    }
}

/// `family`: the client that reads the record, as for [`refusal_record`].
fn batch_cause_json(cause: &BatchItemCause, family: ClientFamily) -> Value {
    match cause {
        BatchItemCause::InvalidCall { code, field } => json!({
            "class": "InvalidCall",
            "code": code.as_str(),
            "field": field.text(family),
        }),
    }
}

/// `family`: the client that reads the record, as for [`refusal_record`].
fn apply_cause_json(cause: &ApplyRefusedCause, family: ClientFamily) -> Value {
    match cause {
        ApplyRefusedCause::Deploy(code) => json!({"class": "Deploy", "code": code.as_str()}),
        ApplyRefusedCause::InvalidCall { code, field } => json!({
            "class": "InvalidCall",
            "code": code.as_str(),
            "field": field.text(family),
        }),
    }
}

/// Why an outcome is unknown.
fn why_json(why: &WhyUnknown) -> Value {
    match why {
        WhyUnknown::ReplyLost => json!({"kind": "REPLY_LOST"}),
        WhyUnknown::WorkEndedWithNoAnswer => json!({"kind": "WORK_ENDED_WITH_NO_ANSWER"}),
        WhyUnknown::RepeatRefusedFirstMayArrive {
            refusal,
            final_from,
        } => json!({
            "kind": "REPEAT_REFUSED_FIRST_MAY_ARRIVE",
            "refusal": refusal.wire_value(),
            "final_from": instant_json(final_from),
        }),
        WhyUnknown::RepeatRefusedFirstStillRuns { refusal } => json!({
            "kind": "REPEAT_REFUSED_FIRST_STILL_RUNS",
            "refusal": refusal.wire_value(),
        }),
    }
}

/// The payload members of `kind` for a client of `family`: the data of its class.
#[expect(
    clippy::too_many_lines,
    reason = "one exhaustive match with one arm for each refusal kind; a split would need a wildcard arm"
)]
fn payload(kind: &RefusalKind, family: ClientFamily) -> Map<String, Value> {
    let members: Vec<(&str, Value)> = match kind {
        RefusalKind::Transient(_)
        | RefusalKind::Deploy(_)
        | RefusalKind::InvalidCall { .. }
        | RefusalKind::ScheduleNameTaken
        | RefusalKind::RunNotFound
        | RefusalKind::RunDroppedByRetention
        | RefusalKind::RunDroppedOutsideRetention
        | RefusalKind::SignalRefusedWorkflowRunEnding
        | RefusalKind::AttemptLostClaim
        | RefusalKind::OutputAfterLimit
        | RefusalKind::InlineStepHasNoOutput
        | RefusalKind::ScheduleWasRemoved
        | RefusalKind::RepeatRefusedFirstCallNotCommitted
        | RefusalKind::RunNotFoundMayStillCommit
        | RefusalKind::CancelRefusedTaskRunning
        | RefusalKind::OutcomeUnknownCallAgain
        | RefusalKind::OutcomeUnknownReadsTheState
        | RefusalKind::TokenOfAnotherRun
        | RefusalKind::WaitTargetRunsInsideWakeUp
        | RefusalKind::CommandOnOwnRun
        | RefusalKind::VersionMoveChangesRunLimit
        | RefusalKind::FeedPositionAheadOfReader
        | RefusalKind::ScheduleOwnedByCode
        | RefusalKind::NotQuarantined
        | RefusalKind::RerunRefusedSourceCompleted
        | RefusalKind::StepNotInGraph
        | RefusalKind::IdRangeClosed
        | RefusalKind::WorkerNotFound
        | RefusalKind::ValueErased
        | RefusalKind::RerunRefusedSourceNotEnded
        | RefusalKind::StepNotRecordedYet
        | RefusalKind::GraphNotBuiltYet
        | RefusalKind::FeedReaderNotRegistered
        | RefusalKind::CommandIdReused => Vec::new(),
        RefusalKind::KeyConflict { existing } => vec![("existing", run_json(existing))],
        RefusalKind::RunOfAnotherDefinition { found } => vec![("found", named_json(found))],
        RefusalKind::TaskRunIsStepOfWorkflowRun { workflow_run } => {
            vec![("workflow_run", workflow_json(workflow_run))]
        }
        RefusalKind::SignalDedupKeyConflict { first_sent_at } => {
            vec![("first_sent_at", instant_json(first_sent_at))]
        }
        RefusalKind::RunAlreadyEnded { end, ended_at } => vec![
            ("end", json!(end.as_str())),
            ("ended_at", instant_json(ended_at)),
        ],
        RefusalKind::RunLimitFull { limit, max_open } => {
            vec![
                ("limit", json!(limit.as_str())),
                ("max_open", json!(max_open)),
            ]
        }
        RefusalKind::CommandNotAllowedInState { state } => vec![("state", state_json(state))],
        RefusalKind::SignalBufferFull { buffer_limit } => {
            vec![("buffer_limit", json!(buffer_limit))]
        }
        RefusalKind::ItemLimitReached { items } => vec![("items", json!(items))],
        RefusalKind::ApplyRefused { cause } => vec![("cause", apply_cause_json(cause, family))],
        RefusalKind::OutcomeUnknown { lost_call, why } => vec![
            ("why", why_json(why)),
            (
                "lost_call",
                json!({
                    "call": lost_call.call().wire_value(),
                    "new_runs": runs_json(lost_call.new_runs().ids()),
                    "text": lost_call.text().as_str(),
                    "keying": lost_call.keying().as_str(),
                }),
            ),
        ],
        RefusalKind::OutcomeUnknowable { run_ids } => vec![(
            "run_ids",
            match run_ids {
                RunsToReconcile::Runs(runs) => {
                    json!({"kind": "runs", "runs": runs_json(runs.ids())})
                }
                RunsToReconcile::NoRunExists => json!({"kind": "no_run_exists"}),
            },
        )],
        RefusalKind::CallerTransactionFailed { cause } => vec![("cause", caller_cause_json(cause))],
        RefusalKind::RerunSourceIsChild { root } => vec![("root", workflow_json(root))],
        RefusalKind::NewSegmentWithOpenSteps { open_steps } => {
            vec![("open_steps", json!(open_steps))]
        }
        RefusalKind::VersionMoveDropsBufferedSignal { signal } => {
            vec![("signal", json!(signal.as_str()))]
        }
        RefusalKind::FireTimeTakenByAnotherRun { run } => vec![("run", run_json(run))],
        RefusalKind::BatchItemRefused { item, cause } => vec![
            ("item", json!(item.get())),
            ("cause", batch_cause_json(cause, family)),
        ],
        RefusalKind::BatchItemRunLimitFull { item, limit } => {
            vec![
                ("item", json!(item.get())),
                ("limit", json!(limit.as_str())),
            ]
        }
        RefusalKind::BatchItemKeyConflict { item, existing } => vec![
            ("item", json!(item.get())),
            ("existing", run_json(existing)),
        ],
        RefusalKind::ChildStepKeptRunning {
            child,
            parent_ended_at,
        } => vec![
            ("child", workflow_json(child)),
            ("parent_ended_at", instant_json(parent_ended_at)),
        ],
        RefusalKind::QuarantineNotCurrent { current } => vec![(
            "current",
            match current {
                CurrentQuarantine::Quarantine(id) => {
                    json!({"kind": "quarantine", "quarantine_id": id.event_seq().to_string()})
                }
                CurrentQuarantine::NoQuarantine => json!({"kind": "no_quarantine"}),
            },
        )],
        RefusalKind::FeedGap { lowest_position } => vec![(
            "lowest_position",
            json!({
                "text": match lowest_position.to_text() {
                    Ok(text) => text,
                    Err(_) => raise_unwritable(),
                },
            }),
        )],
        RefusalKind::WorkerAlreadyDeclaredDead { dead_at } => {
            vec![("dead_at", instant_json(dead_at))]
        }
        RefusalKind::SignalAlreadyReplied { replied_at } => {
            vec![("replied_at", instant_json(replied_at))]
        }
        RefusalKind::KeyRunEnding { run } => vec![("run", workflow_json(run))],
        RefusalKind::KeyRunEndedInsideWindow {
            ended_run,
            window_ends_at,
        } => vec![
            ("ended_run", workflow_json(ended_run)),
            ("window_ends_at", instant_json(window_ends_at)),
        ],
        RefusalKind::KeyRunEndedKeyKeptForever { ended_run } => {
            vec![("ended_run", workflow_json(ended_run))]
        }
    };
    members
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

fn subject_json(refusal: &Refusal) -> Value {
    let target = match &refusal.subject.target {
        SubjectTarget::NoTarget => Value::Null,
        SubjectTarget::Run(run) => json!({"kind": "run", "run": run_json(run)}),
        SubjectTarget::Named(named) => json!({"kind": "named", "named": named_json(named)}),
        SubjectTarget::SchemaVersions(versions) => json!({
            "kind": "schema_versions",
            "found": versions.found,
            "build": versions.build,
            "oldest_served": versions.oldest_served,
        }),
    };
    json!({"call": refusal.subject.call.wire_value(), "target": target})
}

/// The refusal record of `refusal`, for the family `family` of the client
/// (the text of the argument of an `InvalidCall` follows the family, also inside a cause).
pub fn refusal_record(refusal: &Refusal, family: ClientFamily) -> Value {
    let kind = &refusal.kind;
    let mut record = Map::new();
    record.insert("class".to_owned(), json!(class_name(kind)));
    record.insert("code".to_owned(), json!(kind.code().wire_value()));
    record.insert("retry".to_owned(), json!(kind.retry().as_str()));
    record.insert("subject".to_owned(), subject_json(refusal));
    record.insert("detail".to_owned(), json!(refusal.detail.as_str()));
    if let RefusalKind::InvalidCall { field, .. } = kind {
        record.insert("field".to_owned(), json!(field.text(family)));
    }
    record.extend(payload(kind, family));
    Value::Object(record)
}
