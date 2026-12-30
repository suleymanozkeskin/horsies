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

use perennial_core_model::catalog::{QuarantineReason, RunEndKind};
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    OpenTaskState, OpenWorkflowState, Wanted,
};
use perennial_core_store::broker::ops::limits::{LimitKeyFilter, LimitKeyValue, LimitRole};
use perennial_core_store::broker::ops::list_runs::{
    ChildRuns, RunFilter, RunSubject, RunsBefore, TaskTarget, WorkflowTarget,
};

use super::closed_values::{value_by_name, value_in};
use super::common::{parse_whole, ApiError, QueryValues};
use super::ops_routes::LimitRunsQuery;

/// The query parameters of `GET /api/runs`.
pub(crate) const RUN_LIST_PARAMETERS: &[&str] = &[
    "size",
    "after",
    "list",
    "task_name",
    "workflow_name",
    "version",
    "state",
    "end",
    "children",
    "reason",
    "before",
    "of",
    "of_kind",
];

/// The parameters that only some lists take.
const LIST_SPECIFIC: &[&str] = &[
    "task_name",
    "workflow_name",
    "version",
    "state",
    "end",
    "children",
    "reason",
    "before",
    "of",
    "of_kind",
];

/// The lists of `GET /api/runs`, by the text of `list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListName {
    OpenTaskRuns,
    EndedTaskRuns,
    OpenWorkflowRuns,
    EndedWorkflowRuns,
    QuarantinedWorkflowRuns,
    ChildrenOf,
    StepsOf,
    RerunsOf,
}

impl ListName {
    /// Each list with its name in the query.
    const NAMES: &'static [(&'static str, Self)] = &[
        ("OPEN_TASK_RUNS", Self::OpenTaskRuns),
        ("ENDED_TASK_RUNS", Self::EndedTaskRuns),
        ("OPEN_WORKFLOW_RUNS", Self::OpenWorkflowRuns),
        ("ENDED_WORKFLOW_RUNS", Self::EndedWorkflowRuns),
        ("QUARANTINED_WORKFLOW_RUNS", Self::QuarantinedWorkflowRuns),
        ("CHILDREN_OF", Self::ChildrenOf),
        ("STEPS_OF", Self::StepsOf),
        ("RERUNS_OF", Self::RerunsOf),
    ];

    /// The list-specific parameters that this list takes.
    const fn takes(self) -> &'static [&'static str] {
        match self {
            Self::OpenTaskRuns => &["task_name", "state", "before"],
            Self::EndedTaskRuns => &["task_name", "end", "before"],
            Self::OpenWorkflowRuns => &["workflow_name", "version", "state", "before"],
            Self::EndedWorkflowRuns => &["workflow_name", "version", "end", "children", "before"],
            Self::QuarantinedWorkflowRuns => &["workflow_name", "version", "reason", "before"],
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

/// The members that the parameter `name` lists, parted by commas; `every` when
/// the parameter is left out.
///
/// Errors: 400 for a text that `member` does not know, an empty one included. Of several such texts
/// the answer names the first one of the request.
fn wanted<T>(
    query: &QueryValues,
    name: &str,
    every: fn() -> Wanted<T>,
    member: impl Fn(&str) -> Result<T, ApiError>,
) -> Result<Wanted<T>, ApiError> {
    match query.last(name) {
        None => Ok(every()),
        Some(texts) => {
            let members: Vec<T> = texts.split(',').map(member).collect::<Result<_, _>>()?;
            Wanted::new(members).map_err(|error| ApiError::invalid(format!("{name}: {error}")))
        }
    }
}

/// Each open state of a task run with its name in the query.
const OPEN_TASK_STATES: &[(&str, OpenTaskState)] = &[
    ("WAITING", OpenTaskState::Waiting),
    ("WAITS_FOR_WORKFLOW_RUN", OpenTaskState::WaitsForWorkflowRun),
    ("CLAIMED", OpenTaskState::Claimed),
    ("RUNNING", OpenTaskState::Running),
    ("CANCELLING", OpenTaskState::Cancelling),
];

/// Each open state of a workflow run with its name in the query.
const OPEN_WORKFLOW_STATES: &[(&str, OpenWorkflowState)] = &[
    ("ACTIVE", OpenWorkflowState::Active),
    ("PAUSED", OpenWorkflowState::Paused),
    ("ENDING", OpenWorkflowState::Ending),
];

fn wanted_ends(query: &QueryValues) -> Result<Wanted<RunEndKind>, ApiError> {
    wanted(query, "end", Wanted::every_end, |text| {
        value_by_name::<RunEndKind>("end", text)
    })
}

/// Whether the list has the child runs, with its name in the query.
const CHILD_RUNS: &[(&str, ChildRuns)] = &[
    ("INCLUDED", ChildRuns::Included),
    ("LEFT_OUT", ChildRuns::LeftOut),
];

fn child_runs(query: &QueryValues) -> Result<ChildRuns, ApiError> {
    match query.last("children") {
        Some(text) => value_in("children", text, CHILD_RUNS),
        None => Err(ApiError::invalid(
            "ENDED_WORKFLOW_RUNS needs the parameter children",
        )),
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
    let sources = [
        ("TASK_RUN", RunSubject::TaskRun(run)),
        ("WORKFLOW_RUN", RunSubject::WorkflowRun(run)),
    ];
    match query.last("of_kind") {
        Some(text) => value_in("of_kind", text, &sources),
        None => Err(ApiError::invalid("RERUNS_OF needs the parameter of_kind")),
    }
}

/// The closed filter of the query of `GET /api/runs`.
///
/// Errors: 400 for a missing or unknown list, a parameter that the list does
/// not take, and a value outside its closed set.
pub(crate) fn run_filter(query: &QueryValues) -> Result<RunFilter, ApiError> {
    let name = query
        .last("list")
        .ok_or_else(|| ApiError::invalid("the parameter list is needed"))?;
    let list = value_in("list", name, ListName::NAMES)?;
    refuse_foreign(query, list)?;
    match list {
        ListName::OpenTaskRuns => Ok(RunFilter::OpenTaskRuns {
            target: task_target(query),
            states: wanted(query, "state", Wanted::every_open_task_state, |text| {
                value_in("state", text, OPEN_TASK_STATES)
            })?,
            before: before_of(query)?,
        }),
        ListName::EndedTaskRuns => Ok(RunFilter::EndedTaskRuns {
            target: task_target(query),
            ends: wanted_ends(query)?,
            before: before_of(query)?,
        }),
        ListName::OpenWorkflowRuns => Ok(RunFilter::OpenWorkflowRuns {
            target: workflow_target(query)?,
            states: wanted(query, "state", Wanted::every_open_workflow_state, |text| {
                value_in("state", text, OPEN_WORKFLOW_STATES)
            })?,
            before: before_of(query)?,
        }),
        ListName::EndedWorkflowRuns => Ok(RunFilter::EndedWorkflowRuns {
            target: workflow_target(query)?,
            ends: wanted_ends(query)?,
            children: child_runs(query)?,
            before: before_of(query)?,
        }),
        ListName::QuarantinedWorkflowRuns => Ok(RunFilter::QuarantinedWorkflowRuns {
            target: workflow_target(query)?,
            reasons: wanted(query, "reason", Wanted::every_reason, |text| {
                value_by_name::<QuarantineReason>("reason", text)
            })?,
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

/// The kinds of keys that the query can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyName {
    EveryKey,
    InputValue,
    CreatedByNoRun,
    CreatingRun,
}

impl KeyName {
    /// Each kind with its name in the query.
    const NAMES: &'static [(&'static str, Self)] = &[
        ("EVERY_KEY", Self::EveryKey),
        ("INPUT_VALUE", Self::InputValue),
        ("CREATED_BY_NO_RUN", Self::CreatedByNoRun),
        ("CREATING_RUN", Self::CreatingRun),
    ];

    /// The parameters that this kind takes.
    const fn takes(self) -> &'static [&'static str] {
        match self {
            Self::EveryKey | Self::CreatedByNoRun => &[],
            Self::InputValue => &["value_text", "value_int"],
            Self::CreatingRun => &["creating_run"],
        }
    }
}

/// The value of an `INPUT_VALUE` key: a text or a whole number.
fn input_value(query: &QueryValues) -> Result<LimitKeyValue, ApiError> {
    match (query.last("value_text"), query.last("value_int")) {
        (Some(text), None) => Ok(LimitKeyValue::Text(text.to_owned())),
        (None, Some(number)) => number.parse().map(LimitKeyValue::Int).map_err(|error| {
            ApiError::invalid(format!("value_int {number:?} is not an integer: {error}"))
        }),
        (Some(_), Some(_)) | (None, None) => Err(ApiError::invalid(
            "key INPUT_VALUE needs exactly one of value_text and value_int",
        )),
    }
}

/// The key filter of the query: the key name and the parameter that the key
/// needs (`creating_run` for `CREATING_RUN`, `value_text` or `value_int` for
/// `INPUT_VALUE`). A parameter that the key does not use is refused.
fn limit_key_filter(query: &QueryValues) -> Result<LimitKeyFilter, ApiError> {
    let key_name = query.last("key").unwrap_or("EVERY_KEY");
    let key = value_in("key", key_name, KeyName::NAMES)?;
    if let Some(unused) = ["creating_run", "value_text", "value_int"]
        .iter()
        .find(|name| query.last(name).is_some() && !key.takes().contains(name))
    {
        return Err(ApiError::invalid(format!(
            "{unused} does not go with key {key_name}"
        )));
    }
    match key {
        KeyName::EveryKey => Ok(LimitKeyFilter::EveryKey),
        KeyName::CreatedByNoRun => Ok(LimitKeyFilter::CreatedByNoRun),
        KeyName::InputValue => input_value(query).map(LimitKeyFilter::InputValue),
        KeyName::CreatingRun => {
            let run = query
                .last("creating_run")
                .ok_or_else(|| ApiError::invalid("key CREATING_RUN needs creating_run"))?;
            super::common::parse_run_id(run).map(LimitKeyFilter::CreatingRun)
        }
    }
}

/// What a run does with a place of the limit, with its name in the query.
const LIMIT_ROLES: &[(&str, LimitRole)] = &[
    ("HOLDS_PLACE", LimitRole::HoldsPlace),
    ("WAITS_FOR_PLACE", LimitRole::WaitsForPlace),
];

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
    let role = query
        .last("role")
        .map(|role| value_in("role", role, LIMIT_ROLES))
        .transpose()?;
    let key = limit_key_filter(query)?;
    Ok(LimitRunsQuery { role, key })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::web::closed_values::assert_names_fit;

    fn filter_of(text: &str) -> Result<RunFilter, ApiError> {
        run_filter(&QueryValues::parse(Some(text)))
    }

    #[test]
    fn each_name_of_the_query_stands_for_the_value_of_that_name() {
        assert_names_fit(ListName::NAMES);
        assert_names_fit(OPEN_TASK_STATES);
        assert_names_fit(OPEN_WORKFLOW_STATES);
        assert_names_fit(CHILD_RUNS);
        assert_names_fit(LIMIT_ROLES);
        assert_names_fit(KeyName::NAMES);
    }

    #[test]
    fn the_source_of_a_rerun_is_of_the_kind_that_the_query_names() {
        let run = Uuid::from_u128(7);
        for (kind, source) in [
            ("TASK_RUN", RunSubject::TaskRun(run)),
            ("WORKFLOW_RUN", RunSubject::WorkflowRun(run)),
        ] {
            let filter = filter_of(&format!("list=RERUNS_OF&of={run}&of_kind={kind}"));
            assert_eq!(filter.expect("filter"), RunFilter::RerunsOf { source });
        }
    }

    #[test]
    fn the_list_is_needed_and_closed() {
        assert!(filter_of("size=5").is_err());
        assert!(filter_of("list=EVERYTHING").is_err());
    }

    #[test]
    fn a_parameter_of_another_list_is_refused() {
        let refused = filter_of("list=OPEN_TASK_RUNS&workflow_name=a").expect_err("refused");
        assert!(refused.detail().contains("workflow_name"), "{refused:?}");
    }

    #[test]
    fn a_list_reads_a_set_of_members_parted_by_commas() {
        let filter = filter_of("list=ENDED_TASK_RUNS&end=FAILED,CANCELLED&task_name=t");
        assert_eq!(
            filter.expect("filter"),
            RunFilter::EndedTaskRuns {
                target: TaskTarget::Task { name: "t".into() },
                ends: Wanted::new(vec![RunEndKind::Failed, RunEndKind::Cancelled]).expect("ends"),
                before: RunsBefore::NoBound,
            }
        );
        let every = filter_of("list=OPEN_TASK_RUNS").expect("filter");
        assert_eq!(
            every,
            RunFilter::OpenTaskRuns {
                target: TaskTarget::EveryTask,
                states: Wanted::every_open_task_state(),
                before: RunsBefore::NoBound,
            }
        );
        for refused in [
            "list=ENDED_TASK_RUNS&end=",
            "list=OPEN_TASK_RUNS&state=ACTIVE",
            "list=OPEN_WORKFLOW_RUNS&state=QUARANTINED",
            "list=QUARANTINED_WORKFLOW_RUNS&reason=NO_SUCH_REASON",
        ] {
            assert!(filter_of(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_workflow_list_needs_a_name_for_a_version_and_the_choice_of_child_runs() {
        assert!(filter_of("list=OPEN_WORKFLOW_RUNS&version=2").is_err());
        assert!(filter_of("list=ENDED_WORKFLOW_RUNS&workflow_name=w").is_err());
        let text = "list=ENDED_WORKFLOW_RUNS&workflow_name=w&version=2&children=INCLUDED";
        assert_eq!(
            filter_of(text).expect("filter"),
            RunFilter::EndedWorkflowRuns {
                target: WorkflowTarget::OneVersion {
                    name: "w".into(),
                    version: 2
                },
                ends: Wanted::every_end(),
                children: ChildRuns::Included,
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
