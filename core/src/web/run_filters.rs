//! The query text of the run lists as the closed filters of the operations
//! reads. A parameter that the chosen list does not take is refused with
//! 400: no combination that no list serves reaches the read.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::ops::limits::{LimitKeyFilter, LimitKeyValue, LimitRole};
use crate::broker::ops::list_runs::{
    NotCompletedEnd, OpenTaskState, RunFilter, RunSubject, RunsBefore, TaskRunScope, TaskTarget,
    WorkflowRunScope, WorkflowTarget,
};
use crate::catalog::{QuarantineReason, RunEndKind, WorkflowRunStateCode};

use super::common::{parse_whole, ApiError, QueryValues};
use super::ops_routes::LimitRunsQuery;
use super::routes::parse_enum;

/// The query parameters of `GET /api/runs`.
pub(crate) const RUN_LIST_PARAMETERS: &[&str] = &[
    "size",
    "after",
    "list",
    "task_name",
    "workflow_name",
    "version",
    "scope",
    "end",
    "state",
    "ended_as",
    "before",
    "reason",
    "of",
    "of_kind",
];

/// The parameters that only some lists take.
const LIST_SPECIFIC: &[&str] = &[
    "task_name",
    "workflow_name",
    "version",
    "scope",
    "end",
    "state",
    "ended_as",
    "before",
    "reason",
    "of",
    "of_kind",
];

/// The lists of `GET /api/runs`, by the text of `list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListName {
    TaskRuns,
    WorkflowRuns,
    Quarantined,
    NotCompletedWorkflowRuns,
    LiveTaskRuns,
    ChildrenOf,
    StepsOf,
    RerunsOf,
}

impl ListName {
    fn parse(text: &str) -> Result<Self, ApiError> {
        match text {
            "TASK_RUNS" => Ok(Self::TaskRuns),
            "WORKFLOW_RUNS" => Ok(Self::WorkflowRuns),
            "QUARANTINED" => Ok(Self::Quarantined),
            "NOT_COMPLETED_WORKFLOW_RUNS" => Ok(Self::NotCompletedWorkflowRuns),
            "LIVE_TASK_RUNS" => Ok(Self::LiveTaskRuns),
            "CHILDREN_OF" => Ok(Self::ChildrenOf),
            "STEPS_OF" => Ok(Self::StepsOf),
            "RERUNS_OF" => Ok(Self::RerunsOf),
            other => Err(ApiError::invalid(format!(
                "list {other:?} is not TASK_RUNS, WORKFLOW_RUNS, QUARANTINED, \
                 NOT_COMPLETED_WORKFLOW_RUNS, LIVE_TASK_RUNS, CHILDREN_OF, STEPS_OF or RERUNS_OF"
            ))),
        }
    }

    /// The list-specific parameters that this list takes.
    const fn takes(self) -> &'static [&'static str] {
        match self {
            Self::TaskRuns => &["task_name", "scope", "end", "before"],
            Self::WorkflowRuns => &["workflow_name", "version", "state", "ended_as", "before"],
            Self::Quarantined => &["workflow_name", "version", "reason", "before"],
            Self::NotCompletedWorkflowRuns => &["workflow_name", "version", "end", "before"],
            Self::LiveTaskRuns => &["task_name", "before"],
            Self::ChildrenOf | Self::StepsOf => &["of"],
            Self::RerunsOf => &["of", "of_kind"],
        }
    }
}

fn refuse_foreign(query: &QueryValues, list: ListName) -> Result<(), ApiError> {
    match LIST_SPECIFIC
        .iter()
        .find(|name| query.last(name).is_some() && !list.takes().contains(name))
    {
        None => Ok(()),
        Some(name) => Err(ApiError::invalid(format!(
            "the list {list:?} does not take the parameter {name}"
        ))),
    }
}

fn before_of(query: &QueryValues) -> Result<RunsBefore, ApiError> {
    match query.last("before") {
        None => Ok(RunsBefore::NoBound),
        Some(text) => DateTime::parse_from_rfc3339(text)
            .map(|time| RunsBefore::Before(time.with_timezone(&Utc)))
            .map_err(|error| {
                ApiError::invalid(format!(
                    "before must be an RFC 3339 time, got {text:?}: {error}"
                ))
            }),
    }
}

fn task_target(query: &QueryValues) -> TaskTarget {
    match query.last("task_name") {
        None => TaskTarget::EveryTask,
        Some(name) => TaskTarget::Task {
            name: name.to_owned(),
        },
    }
}

fn workflow_target(query: &QueryValues) -> Result<WorkflowTarget, ApiError> {
    match (query.last("workflow_name"), query.last("version")) {
        (None, None) => Ok(WorkflowTarget::EveryWorkflow),
        (Some(name), None) => Ok(WorkflowTarget::AllVersions {
            name: name.to_owned(),
        }),
        (Some(name), Some(version)) => {
            let version = parse_whole("version", version, 1)?;
            let version = i16::try_from(version)
                .map_err(|_| ApiError::invalid(format!("version {version} is out of range")))?;
            Ok(WorkflowTarget::OneVersion {
                name: name.to_owned(),
                version,
            })
        }
        (None, Some(_)) => Err(ApiError::invalid("version needs workflow_name")),
    }
}

fn not_completed_end(query: &QueryValues) -> Result<Option<NotCompletedEnd>, ApiError> {
    match query.last("end") {
        None => Ok(None),
        Some("FAILED") => Ok(Some(NotCompletedEnd::Failed)),
        Some("CANCELLED") => Ok(Some(NotCompletedEnd::Cancelled)),
        Some("DEADLINE_PASSED") => Ok(Some(NotCompletedEnd::DeadlinePassed)),
        Some(other) => Err(ApiError::invalid(format!(
            "end {other:?} is not FAILED, CANCELLED or DEADLINE_PASSED"
        ))),
    }
}

fn task_scope(query: &QueryValues) -> Result<TaskRunScope, ApiError> {
    let end = not_completed_end(query)?;
    let scope = query.last("scope").unwrap_or("OPEN_AND_NOT_COMPLETED");
    if end.is_some() && scope != "NOT_COMPLETED" {
        return Err(ApiError::invalid("end needs scope NOT_COMPLETED"));
    }
    match scope {
        "OPEN_AND_NOT_COMPLETED" => Ok(TaskRunScope::OpenAndNotCompleted),
        "NOT_COMPLETED" => Ok(TaskRunScope::NotCompleted(end)),
        "WAITING" => Ok(TaskRunScope::OpenInState(OpenTaskState::Waiting)),
        "WAITS_FOR_WORKFLOW_RUN" => Ok(TaskRunScope::OpenInState(
            OpenTaskState::WaitsForWorkflowRun,
        )),
        "CLAIMED" => Ok(TaskRunScope::OpenInState(OpenTaskState::Claimed)),
        "RUNNING" => Ok(TaskRunScope::OpenInState(OpenTaskState::Running)),
        "CANCELLING" => Ok(TaskRunScope::OpenInState(OpenTaskState::Cancelling)),
        other => Err(ApiError::invalid(format!(
            "scope {other:?} is not a task run scope"
        ))),
    }
}

fn workflow_scope(query: &QueryValues) -> Result<WorkflowRunScope, ApiError> {
    match (query.last("state"), query.last("ended_as")) {
        (None, None) => Ok(WorkflowRunScope::EveryRun),
        (Some(state), None) => Ok(WorkflowRunScope::InState(
            parse_enum::<WorkflowRunStateCode>("state", state)?,
        )),
        (None, Some(end)) => Ok(WorkflowRunScope::EndedAs(parse_enum::<RunEndKind>(
            "ended_as", end,
        )?)),
        (Some(_), Some(_)) => Err(ApiError::invalid("state and ended_as exclude each other")),
    }
}

fn run_of(query: &QueryValues) -> Result<Uuid, ApiError> {
    match query.last("of") {
        None => Err(ApiError::invalid("this list needs the parameter of")),
        Some(text) => super::common::parse_run_id(text),
    }
}

fn rerun_source(query: &QueryValues) -> Result<RunSubject, ApiError> {
    let run = run_of(query)?;
    match query.last("of_kind") {
        Some("TASK_RUN") => Ok(RunSubject::TaskRun(run)),
        Some("WORKFLOW_RUN") => Ok(RunSubject::WorkflowRun(run)),
        Some(other) => Err(ApiError::invalid(format!(
            "of_kind {other:?} is not TASK_RUN or WORKFLOW_RUN"
        ))),
        None => Err(ApiError::invalid("RERUNS_OF needs the parameter of_kind")),
    }
}

/// The closed filter of the query of `GET /api/runs`.
///
/// Errors: 400 for a missing or unknown list, a parameter that the list does
/// not take, and a value outside its closed set.
pub(crate) fn run_filter(query: &QueryValues) -> Result<RunFilter, ApiError> {
    let list = ListName::parse(
        query
            .last("list")
            .ok_or_else(|| ApiError::invalid("the parameter list is needed"))?,
    )?;
    refuse_foreign(query, list)?;
    match list {
        ListName::TaskRuns => Ok(RunFilter::TaskRuns {
            target: task_target(query),
            scope: task_scope(query)?,
            before: before_of(query)?,
        }),
        ListName::WorkflowRuns => Ok(RunFilter::WorkflowRuns {
            target: workflow_target(query)?,
            scope: workflow_scope(query)?,
            before: before_of(query)?,
        }),
        ListName::Quarantined => Ok(RunFilter::Quarantined {
            target: workflow_target(query)?,
            reasons: query
                .last("reason")
                .map(|reason| parse_enum::<QuarantineReason>("reason", reason))
                .transpose()?
                .into_iter()
                .collect(),
            before: before_of(query)?,
        }),
        ListName::NotCompletedWorkflowRuns => Ok(RunFilter::NotCompletedWorkflowRuns {
            target: workflow_target(query)?,
            end: not_completed_end(query)?,
            before: before_of(query)?,
        }),
        ListName::LiveTaskRuns => Ok(RunFilter::LiveTaskRuns {
            target: task_target(query),
            before: before_of(query)?,
        }),
        ListName::ChildrenOf => Ok(RunFilter::ChildrenOf {
            parent: run_of(query)?,
        }),
        ListName::StepsOf => Ok(RunFilter::StepsOf {
            run: run_of(query)?,
        }),
        ListName::RerunsOf => Ok(RunFilter::RerunsOf {
            source: rerun_source(query)?,
        }),
    }
}

/// The key filter of the query: the key name and the parameter that the key
/// needs (`creating_run` for `CREATING_RUN`, `value_text` or `value_int` for
/// `INPUT_VALUE`). A parameter that the key does not use is refused.
fn limit_key_filter(query: &QueryValues) -> Result<LimitKeyFilter, ApiError> {
    let creating_run = query.last("creating_run");
    let value_text = query.last("value_text");
    let value_int = query.last("value_int");
    let key_name = query.last("key").unwrap_or("EVERY_KEY");
    let unused = |name: &str, used: bool, present: bool| match (used, present) {
        (false, true) => Err(ApiError::invalid(format!(
            "{name} does not go with key {key_name}"
        ))),
        (true, _) | (false, false) => Ok(()),
    };
    let uses_value = key_name == "INPUT_VALUE";
    unused(
        "creating_run",
        key_name == "CREATING_RUN",
        creating_run.is_some(),
    )?;
    unused("value_text", uses_value, value_text.is_some())?;
    unused("value_int", uses_value, value_int.is_some())?;
    match (key_name, creating_run, value_text, value_int) {
        ("EVERY_KEY", ..) => Ok(LimitKeyFilter::EveryKey),
        ("CREATED_BY_NO_RUN", ..) => Ok(LimitKeyFilter::CreatedByNoRun),
        ("CREATING_RUN", Some(run), ..) => Ok(LimitKeyFilter::CreatingRun(
            super::common::parse_run_id(run)?,
        )),
        ("CREATING_RUN", None, ..) => Err(ApiError::invalid("key CREATING_RUN needs creating_run")),
        ("INPUT_VALUE", _, Some(text), None) => Ok(LimitKeyFilter::InputValue(
            LimitKeyValue::Text(text.to_owned()),
        )),
        ("INPUT_VALUE", _, None, Some(number)) => {
            let number = number.parse::<i64>().map_err(|error| {
                ApiError::invalid(format!("value_int {number:?} is not an integer: {error}"))
            })?;
            Ok(LimitKeyFilter::InputValue(LimitKeyValue::Int(number)))
        }
        ("INPUT_VALUE", ..) => Err(ApiError::invalid(
            "key INPUT_VALUE needs exactly one of value_text and value_int",
        )),
        (other, ..) => Err(ApiError::invalid(format!(
            "key {other:?} is not EVERY_KEY, INPUT_VALUE, CREATED_BY_NO_RUN or CREATING_RUN"
        ))),
    }
}

/// The role and the key of the query of `GET /api/run-limits/{name}/runs`.
///
/// Errors: 400 for an unknown parameter or a value outside its closed set.
pub(crate) fn limit_runs_parameters(query: &QueryValues) -> Result<LimitRunsQuery, ApiError> {
    query.refuse_unknown(&[
        "size",
        "after",
        "role",
        "key",
        "creating_run",
        "value_text",
        "value_int",
    ])?;
    let role = match query.last("role") {
        None => None,
        Some("HOLDS_PLACE") => Some(LimitRole::HoldsPlace),
        Some("WAITS_FOR_PLACE") => Some(LimitRole::WaitsForPlace),
        Some(other) => {
            return Err(ApiError::invalid(format!(
                "role {other:?} is not HOLDS_PLACE or WAITS_FOR_PLACE"
            )))
        }
    };
    let key = limit_key_filter(query)?;
    Ok(LimitRunsQuery { role, key })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter_of(text: &str) -> Result<RunFilter, ApiError> {
        run_filter(&QueryValues::parse(Some(text)))
    }

    #[test]
    fn the_list_is_needed_and_closed() {
        assert!(filter_of("size=5").is_err());
        assert!(filter_of("list=EVERYTHING").is_err());
    }

    #[test]
    fn a_parameter_of_another_list_is_refused() {
        let refused = filter_of("list=LIVE_TASK_RUNS&workflow_name=a").expect_err("refused");
        assert!(refused.detail().contains("workflow_name"), "{refused:?}");
    }

    #[test]
    fn a_task_list_reads_its_scope_and_end() {
        let filter =
            filter_of("list=TASK_RUNS&scope=NOT_COMPLETED&end=FAILED&task_name=t").expect("filter");
        assert_eq!(
            filter,
            RunFilter::TaskRuns {
                target: TaskTarget::Task { name: "t".into() },
                scope: TaskRunScope::NotCompleted(Some(NotCompletedEnd::Failed)),
                before: RunsBefore::NoBound,
            }
        );
        assert!(filter_of("list=TASK_RUNS&end=FAILED").is_err());
    }

    #[test]
    fn a_workflow_list_needs_a_name_for_a_version() {
        assert!(filter_of("list=WORKFLOW_RUNS&version=2").is_err());
        let filter = filter_of("list=WORKFLOW_RUNS&workflow_name=w&version=2").expect("filter");
        assert_eq!(
            filter,
            RunFilter::WorkflowRuns {
                target: WorkflowTarget::OneVersion {
                    name: "w".into(),
                    version: 2
                },
                scope: WorkflowRunScope::EveryRun,
                before: RunsBefore::NoBound,
            }
        );
    }

    #[test]
    fn a_rerun_list_needs_the_run_and_its_kind() {
        let id = "0190a3c0-0000-7000-8000-000000000001";
        assert!(filter_of(&format!("list=RERUNS_OF&of={id}")).is_err());
        assert!(filter_of(&format!("list=RERUNS_OF&of={id}&of_kind=TASK_RUN")).is_ok());
        assert!(filter_of("list=STEPS_OF").is_err());
    }

    #[test]
    fn the_key_of_a_limit_list_is_closed() {
        let query = QueryValues::parse(Some("key=CREATING_RUN"));
        assert!(limit_runs_parameters(&query).is_err());
        let query = QueryValues::parse(Some("role=HOLDS_PLACE&key=EVERY_KEY"));
        let wanted = limit_runs_parameters(&query).expect("query");
        assert_eq!(wanted.key, LimitKeyFilter::EveryKey);
        let query = QueryValues::parse(Some("role=HOLDS_PLACE&key=WHOLE_LIMIT"));
        assert!(
            limit_runs_parameters(&query).is_err(),
            "WHOLE_LIMIT names no key: the unknown-key path refuses it"
        );
        let query = QueryValues::parse(Some("key=SOME_OTHER_KEY"));
        assert!(
            limit_runs_parameters(&query).is_err(),
            "a key name outside the closed set is refused"
        );
    }
}
