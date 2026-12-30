//! How types of this layer stand on the wire.

use crate::broker::ops::list_runs::{
    ChildRuns, RunFilter, RunListCursor, RunsBefore, TaskTarget, WorkflowTarget,
};
use crate::broker::wire_forms::feed_ops_kit::{request_union, tagged_request, StoredVersion};
use crate::broker::wire_forms::shared::{run_of, subject_of};
use chrono::{DateTime, Utc};
use perennial_core_model::catalog::{QuarantineReason, RunEndKind};
use perennial_core_model::closed_choice;
use perennial_core_model::core::defaults::TEXT_FORM_MAX_PAGE_CURSOR;
use perennial_core_model::refusal::call_field::CallField;
use perennial_core_model::refusal::ids::{RunId, WorkflowRunId};
use perennial_core_model::refusal::subject::RegisteredName;
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    OpenTaskState, OpenWorkflowState, Wanted,
};
use perennial_core_model::wire::forms::feed_ops_kit::raise_unwritable;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::scalars::Text;
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use serde_json::Value;

closed_choice!(
    /// Whether a list of ended workflow runs holds the child runs too.
    ChildRunsWire(ChildRuns) {
        ChildRuns::Included => "INCLUDED",
        ChildRuns::LeftOut => "LEFT_OUT",
    }
);

/// The time bound of a list: `null` for no bound.
pub(crate) fn before_of(before: Option<DateTime<Utc>>) -> RunsBefore {
    match before {
        Some(time) => RunsBefore::Before(time),
        None => RunsBefore::NoBound,
    }
}

request_union!(TaskTarget, CallField::Filter, {
    "every_task" {} => TaskTarget::EveryTask,
    "task" { name: RegisteredName } => TaskTarget::Task { name: name.as_str().to_owned() },
});

request_union!(WorkflowTarget, CallField::Filter, {
    "every_workflow" {} => WorkflowTarget::EveryWorkflow,
    "all_versions" { name: RegisteredName } => WorkflowTarget::AllVersions {
        name: name.as_str().to_owned(),
    },
    "one_version" { name: RegisteredName, version: StoredVersion } => WorkflowTarget::OneVersion {
        name: name.as_str().to_owned(),
        version: version.0,
    },
});

request_union!(RunFilter, CallField::Filter, {
    "open_task_runs" {
        target: TaskTarget,
        states: Wanted<OpenTaskState>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::OpenTaskRuns {
        target,
        states,
        before: before_of(before),
    },
    "ended_task_runs" {
        target: TaskTarget,
        ends: Wanted<RunEndKind>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::EndedTaskRuns {
        target,
        ends,
        before: before_of(before),
    },
    "ended_workflow_runs" {
        target: WorkflowTarget,
        ends: Wanted<RunEndKind>,
        children: ChildRunsWire,
        before: Option<DateTime<Utc>>,
    } => RunFilter::EndedWorkflowRuns {
        target,
        ends,
        children: children.0,
        before: before_of(before),
    },
    "open_workflow_runs" {
        target: WorkflowTarget,
        states: Wanted<OpenWorkflowState>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::OpenWorkflowRuns {
        target,
        states,
        before: before_of(before),
    },
    "quarantined_workflow_runs" {
        target: WorkflowTarget,
        reasons: Wanted<QuarantineReason>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::QuarantinedWorkflowRuns {
        target,
        reasons,
        before: before_of(before),
    },
    "children_of" { parent: WorkflowRunId } => RunFilter::ChildrenOf { parent: parent.uuid() },
    "steps_of" { run: WorkflowRunId } => RunFilter::StepsOf { run: run.uuid() },
    "reruns_of" { source: RunId } => RunFilter::RerunsOf { source: subject_of(source) },
});

/// The members of a filter that name its time bound: absent for no bound.
pub(crate) fn with_before<'a>(
    mut members: Vec<(&'a str, Value)>,
    before: &RunsBefore,
    out: &mut WireOut,
) -> Vec<(&'a str, Value)> {
    if let RunsBefore::Before(time) = before {
        members.push(("before", time.write(out)));
    }
    members
}

impl WriteWire for TaskTarget {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            TaskTarget::EveryTask => tagged_request("every_task", Vec::new()),
            TaskTarget::Task { name } => {
                tagged_request("task", vec![("name", named_json(name, out))])
            }
        }
    }
}

/// The wire text of the registered name `name`. A name that is no registered
/// name raises the defect of an unwritable request.
pub(crate) fn named_json(name: &str, out: &mut WireOut) -> Value {
    match RegisteredName::new(name.to_owned()) {
        Ok(name) => name.write(out),
        Err(_) => raise_unwritable(),
    }
}

impl WriteWire for WorkflowTarget {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            WorkflowTarget::EveryWorkflow => tagged_request("every_workflow", Vec::new()),
            WorkflowTarget::AllVersions { name } => {
                tagged_request("all_versions", vec![("name", named_json(name, out))])
            }
            WorkflowTarget::OneVersion { name, version } => tagged_request(
                "one_version",
                vec![
                    ("name", named_json(name, out)),
                    ("version", StoredVersion(*version).write(out)),
                ],
            ),
        }
    }
}

impl WriteWire for RunFilter {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            RunFilter::OpenTaskRuns {
                target,
                states,
                before,
            } => {
                let members = vec![("target", target.write(out)), ("states", states.write(out))];
                tagged_request("open_task_runs", with_before(members, before, out))
            }
            RunFilter::EndedTaskRuns {
                target,
                ends,
                before,
            } => {
                let members = vec![("target", target.write(out)), ("ends", ends.write(out))];
                tagged_request("ended_task_runs", with_before(members, before, out))
            }
            RunFilter::EndedWorkflowRuns {
                target,
                ends,
                children,
                before,
            } => {
                let members = vec![
                    ("target", target.write(out)),
                    ("ends", ends.write(out)),
                    ("children", ChildRunsWire(*children).write(out)),
                ];
                tagged_request("ended_workflow_runs", with_before(members, before, out))
            }
            RunFilter::OpenWorkflowRuns {
                target,
                states,
                before,
            } => {
                let members = vec![("target", target.write(out)), ("states", states.write(out))];
                tagged_request("open_workflow_runs", with_before(members, before, out))
            }
            RunFilter::QuarantinedWorkflowRuns {
                target,
                reasons,
                before,
            } => {
                let members = vec![
                    ("target", target.write(out)),
                    ("reasons", reasons.write(out)),
                ];
                tagged_request(
                    "quarantined_workflow_runs",
                    with_before(members, before, out),
                )
            }
            RunFilter::ChildrenOf { parent } => tagged_request(
                "children_of",
                vec![("parent", WorkflowRunId::new(*parent).write(out))],
            ),
            RunFilter::StepsOf { run } => tagged_request(
                "steps_of",
                vec![("run", WorkflowRunId::new(*run).write(out))],
            ),
            RunFilter::RerunsOf { source } => {
                tagged_request("reruns_of", vec![("source", run_of(*source).write(out))])
            }
        }
    }
}

impl WireShape for RunListCursor {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_PAGE_CURSOR,
    };
}

impl ReadWire for RunListCursor {
    /// The text form of a page cursor. Errors: the code of the cursor
    /// refusal (`CURSOR_OF_ANOTHER_LIST`, a malformed text form).
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_PAGE_CURSOR>::read(from)?;
        RunListCursor::parse(&text.0)
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for RunListCursor {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.to_text() {
            Ok(text) => Value::String(text),
            Err(_) => raise_unwritable(),
        }
    }
}
