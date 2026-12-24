//! The run list on the wire (v9 `ops.list_runs`): the closed filter, the page
//! request and its cursor, and the page of run summaries.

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

use super::kit::{
    bounded_text, catalog_choice, closed_choice, cut_text, raise_unwritable, request_union,
    tagged_request, StoredVersion,
};
use crate::broker::ops::list_runs::{
    ChildRuns, NotCompletedEnd, OpenTaskState, OpenWorkflowState, RunFilter, RunListCursor,
    RunListRequest, RunPageScan, RunSubject, RunsBefore, TaskRunScope, TaskTarget, Wanted,
    WorkflowRunScope, WorkflowTarget,
};
use crate::catalog::{
    InvalidCallCode, QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunStateCode,
};
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, PAGE_MAXIMUM, QUARANTINE_DETAIL_MAXIMUM, TEXT_FORM_MAX_PAGE_CURSOR,
};
use crate::operations::commands::support::invalid_call;
use crate::operations::ops::public_runs::{PublicRunPage, PublicRunSummary};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Decimal, Int, Items, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::shared::{run_of, subject_of};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, RegisteredName, RunId,
    TaskRunId, WorkflowRunId,
};
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::render_quarantine_detail;
use crate::{wire_answer_rw, wire_request, wire_union};

/// The most bytes of the text of a quarantine detail on the wire
/// (`Quarantine.detail`, the first difference of a replay). The rendered
/// text of the largest stored detail fits it; a longer text is cut with the
/// truncation mark.
pub const QUARANTINE_TEXT_WIRE_MAXIMUM: usize = QUARANTINE_DETAIL_MAXIMUM;

/// The largest retention class id: the stored column is a signed 16-bit
/// number.
const RETENTION_CLASS_MAXIMUM: i64 = i16::MAX as i64;

/// The largest page of a run list on the wire.
const PAGE_SIZE_MAXIMUM: i64 = PAGE_MAXIMUM as i64;

catalog_choice!(
    /// A run end on the wire.
    EndWire(RunEndKind)
);
catalog_choice!(
    /// A task run state on the wire.
    TaskStateWire(TaskRunStateCode)
);
catalog_choice!(
    /// A workflow run state on the wire.
    WorkflowStateWire(WorkflowRunStateCode)
);
catalog_choice!(
    /// A quarantine reason on the wire.
    QuarantineReasonWire(QuarantineReason)
);

closed_choice!(
    /// An open state of a task run, as v9 `TaskRunStateCode` names it.
    OpenTaskStateWire(OpenTaskState) {
        OpenTaskState::Waiting => "WAITING",
        OpenTaskState::WaitsForWorkflowRun => "WAITS_FOR_WORKFLOW_RUN",
        OpenTaskState::Claimed => "CLAIMED",
        OpenTaskState::Running => "RUNNING",
        OpenTaskState::Cancelling => "CANCELLING",
    }
);

closed_choice!(
    /// An open state of a workflow run that is not quarantined, as v9
    /// `WorkflowRunStateCode` names it.
    OpenWorkflowStateWire(OpenWorkflowState) {
        OpenWorkflowState::Active => "ACTIVE",
        OpenWorkflowState::Paused => "PAUSED",
        OpenWorkflowState::Ending => "ENDING",
    }
);

/// The states or the ends that a list wants, on the wire: at least one, and not
/// more than there are. An empty list is refused with `COUNT_OUT_OF_RANGE`.
macro_rules! wanted_wire {
    ($state:ty, $wire:ident) => {
        impl WireShape for Wanted<$state> {
            const SHAPE: WireType = <Items<$wire, { <$state>::ALL.len() }> as WireShape>::SHAPE;
        }

        impl ReadWire for Wanted<$state> {
            fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
                let states = Items::<$wire, { <$state>::ALL.len() }>::read(from)?;
                Wanted::new(states.0.into_iter().map(|state| state.0).collect()).map_err(|error| {
                    from.refuse(InvalidCallCode::CountOutOfRange, error.to_string())
                })
            }
        }

        impl WriteWire for Wanted<$state> {
            fn write(&self, out: &mut WireOut) -> Value {
                Value::Array(
                    self.as_slice()
                        .iter()
                        .map(|state| $wire(*state).write(out))
                        .collect(),
                )
            }
        }
    };
}
wanted_wire!(OpenTaskState, OpenTaskStateWire);
wanted_wire!(OpenWorkflowState, OpenWorkflowStateWire);
wanted_wire!(RunEndKind, EndWire);

closed_choice!(
    /// Whether a list of ended workflow runs holds the child runs too.
    ChildRunsWire(ChildRuns) {
        ChildRuns::Included => "INCLUDED",
        ChildRuns::LeftOut => "LEFT_OUT",
    }
);

closed_choice!(
    /// An end that is not completed, as v9 `RunEndKind` names it.
    NotCompletedEndWire(NotCompletedEnd) {
        NotCompletedEnd::Failed => "FAILED",
        NotCompletedEnd::Cancelled => "CANCELLED",
        NotCompletedEnd::DeadlinePassed => "DEADLINE_PASSED",
    }
);

closed_choice!(
    /// Whether a page reached the bound of the live scan.
    PageScanWire(RunPageScan) {
        RunPageScan::Complete => "COMPLETE",
        RunPageScan::ScanLimitReached => "SCAN_LIMIT_REACHED",
    }
);

/// The time bound of a list: `null` for no bound.
fn before_of(before: Option<DateTime<Utc>>) -> RunsBefore {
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

request_union!(TaskRunScope, CallField::Filter, {
    "open_and_not_completed" {} => TaskRunScope::OpenAndNotCompleted,
    "open_in_state" { state: OpenTaskStateWire } => TaskRunScope::OpenInState(state.0),
    "not_completed" { end: Option<NotCompletedEndWire> } => {
        TaskRunScope::NotCompleted(end.map(|end| end.0))
    },
});

request_union!(WorkflowRunScope, CallField::Filter, {
    "every_run" {} => WorkflowRunScope::EveryRun,
    "in_state" { state: WorkflowStateWire } => WorkflowRunScope::InState(state.0),
    "ended_as" { end: EndWire } => WorkflowRunScope::EndedAs(end.0),
});

/// The most quarantine reasons that a filter names: each reason once.
const QUARANTINE_REASONS_MAXIMUM: usize = QuarantineReason::ALL.len();

request_union!(RunFilter, CallField::Filter, {
    "open_task_runs" {
        target: TaskTarget,
        states: Option<Wanted<OpenTaskState>>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::OpenTaskRuns {
        target,
        states: states.unwrap_or_else(Wanted::every_open_task_state),
        before: before_of(before),
    },
    "ended_task_runs" {
        target: TaskTarget,
        ends: Option<Wanted<RunEndKind>>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::EndedTaskRuns {
        target,
        ends: ends.unwrap_or_else(Wanted::every_end),
        before: before_of(before),
    },
    "ended_workflow_runs" {
        target: WorkflowTarget,
        ends: Option<Wanted<RunEndKind>>,
        children: ChildRunsWire,
        before: Option<DateTime<Utc>>,
    } => RunFilter::EndedWorkflowRuns {
        target,
        ends: ends.unwrap_or_else(Wanted::every_end),
        children: children.0,
        before: before_of(before),
    },
    "open_workflow_runs" {
        target: WorkflowTarget,
        states: Option<Wanted<OpenWorkflowState>>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::OpenWorkflowRuns {
        target,
        states: states.unwrap_or_else(Wanted::every_open_workflow_state),
        before: before_of(before),
    },
    "task_runs" {
        target: TaskTarget,
        scope: TaskRunScope,
        before: Option<DateTime<Utc>>,
    } => RunFilter::TaskRuns { target, scope, before: before_of(before) },
    "workflow_runs" {
        target: WorkflowTarget,
        scope: WorkflowRunScope,
        before: Option<DateTime<Utc>>,
    } => RunFilter::WorkflowRuns { target, scope, before: before_of(before) },
    "quarantined" {
        target: WorkflowTarget,
        reasons: Items<QuarantineReasonWire, QUARANTINE_REASONS_MAXIMUM>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::Quarantined {
        target,
        reasons: reasons.0.into_iter().map(|reason| reason.0).collect(),
        before: before_of(before),
    },
    "not_completed_workflow_runs" {
        target: WorkflowTarget,
        end: Option<NotCompletedEndWire>,
        before: Option<DateTime<Utc>>,
    } => RunFilter::NotCompletedWorkflowRuns {
        target,
        end: end.map(|end| end.0),
        before: before_of(before),
    },
    "live_task_runs" {
        target: TaskTarget,
        before: Option<DateTime<Utc>>,
    } => RunFilter::LiveTaskRuns { target, before: before_of(before) },
    "children_of" { parent: WorkflowRunId } => RunFilter::ChildrenOf { parent: parent.uuid() },
    "steps_of" { run: WorkflowRunId } => RunFilter::StepsOf { run: run.uuid() },
    "reruns_of" { source: RunId } => RunFilter::RerunsOf { source: subject_of(source) },
});

/// The members of a filter that name its time bound: absent for no bound.
fn with_before<'a>(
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
fn named_json(name: &str, out: &mut WireOut) -> Value {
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

impl WriteWire for TaskRunScope {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            TaskRunScope::OpenAndNotCompleted => {
                tagged_request("open_and_not_completed", Vec::new())
            }
            TaskRunScope::OpenInState(state) => tagged_request(
                "open_in_state",
                vec![("state", OpenTaskStateWire(*state).write(out))],
            ),
            TaskRunScope::NotCompleted(end) => tagged_request(
                "not_completed",
                end.map(|end| ("end", NotCompletedEndWire(end).write(out)))
                    .into_iter()
                    .collect(),
            ),
        }
    }
}

impl WriteWire for WorkflowRunScope {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            WorkflowRunScope::EveryRun => tagged_request("every_run", Vec::new()),
            WorkflowRunScope::InState(state) => tagged_request(
                "in_state",
                vec![("state", WorkflowStateWire(*state).write(out))],
            ),
            WorkflowRunScope::EndedAs(end) => {
                tagged_request("ended_as", vec![("end", EndWire(*end).write(out))])
            }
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
            RunFilter::TaskRuns {
                target,
                scope,
                before,
            } => {
                let members = vec![("target", target.write(out)), ("scope", scope.write(out))];
                tagged_request("task_runs", with_before(members, before, out))
            }
            RunFilter::WorkflowRuns {
                target,
                scope,
                before,
            } => {
                let members = vec![("target", target.write(out)), ("scope", scope.write(out))];
                tagged_request("workflow_runs", with_before(members, before, out))
            }
            RunFilter::Quarantined {
                target,
                reasons,
                before,
            } => {
                let reasons = Items::<QuarantineReasonWire, QUARANTINE_REASONS_MAXIMUM>(
                    reasons
                        .iter()
                        .map(|reason| QuarantineReasonWire(*reason))
                        .collect(),
                );
                let members = vec![
                    ("target", target.write(out)),
                    ("reasons", reasons.write(out)),
                ];
                tagged_request("quarantined", with_before(members, before, out))
            }
            RunFilter::NotCompletedWorkflowRuns {
                target,
                end,
                before,
            } => {
                let mut members = vec![("target", target.write(out))];
                if let Some(end) = end {
                    members.push(("end", NotCompletedEndWire(*end).write(out)));
                }
                tagged_request(
                    "not_completed_workflow_runs",
                    with_before(members, before, out),
                )
            }
            RunFilter::LiveTaskRuns { target, before } => {
                let members = vec![("target", target.write(out))];
                tagged_request("live_task_runs", with_before(members, before, out))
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

/// The members of a `list_runs` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListRunsRequest {
    pub filter: RunFilter,
    pub page_size: Int<1, PAGE_SIZE_MAXIMUM>,
    pub after: Option<RunListCursor>,
}

wire_request!(ListRunsRequest {
    filter: RunFilter => CallField::Filter,
    page_size: Int<1, PAGE_SIZE_MAXIMUM> => CallField::PageSize,
    after: Option<RunListCursor> => CallField::After,
});

impl ListRunsRequest {
    /// The page request of the call.
    ///
    /// Errors: the `InvalidCall` refusal of a page size below zero. The read
    /// of the request checks the page size, the names, the version and the
    /// cursor as the request of the list does, so a refusal of the list
    /// request is the defect `TypedValueRefusedByBroker`.
    pub fn page_request(self) -> Result<RunListRequest, Failure> {
        let size = usize::try_from(self.page_size.0).map_err(|_| {
            invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::PageSize,
                "the page size is below zero",
            )
        })?;
        RunListRequest::new(self.filter, size, self.after).map_err(|_| {
            defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::TypedValueRefusedByBroker,
                },
                CoreComponent::Conversion,
            )
        })
    }
}

wire_answer_rw!(PublicRunPage {
    items: Items<PublicRunSummary, PAGE_MAXIMUM> = |page| Items(page.items.clone()),
    next_page: Option<RunListCursor> = |page| page.next_after,
    position: crate::broker::repeat::FeedPositionText = |page| page.position,
    scan: PageScanWire = |page| PageScanWire(page.scan),
} reads PublicRunPage {
    items: items.0,
    next_after: next_page,
    position,
    scan: scan.0,
});
