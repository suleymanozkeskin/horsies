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
    StoredVersion,
};
use crate::broker::ops::list_runs::{
    NotCompletedEnd, OpenTaskState, RunFilter, RunListCursor, RunListRequest, RunPage, RunPageScan,
    RunState, RunSubject, RunSummary, RunsBefore, TaskRunScope, TaskTarget, WorkflowRunScope,
    WorkflowTarget,
};
use crate::catalog::{
    InvalidCallCode, QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunStateCode,
};
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, PAGE_MAXIMUM, QUARANTINE_DETAIL_MAXIMUM, TEXT_FORM_MAX_PAGE_CURSOR,
};
use crate::operations::commands::support::invalid_call;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Decimal, Int, Items, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, RegisteredName, RunId,
    TaskRunId, WorkflowRunId,
};
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::render_quarantine_detail;
use crate::{wire_answer, wire_request, wire_union};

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

/// The subject of a run id. Pure.
fn subject_of(run: RunId) -> RunSubject {
    match run {
        RunId::Task(id) => RunSubject::TaskRun(id.uuid()),
        RunId::Workflow(id) => RunSubject::WorkflowRun(id.uuid()),
    }
}

/// The run id of a subject. Pure.
fn run_of(subject: RunSubject) -> RunId {
    match subject {
        RunSubject::TaskRun(id) => RunId::Task(TaskRunId::new(id)),
        RunSubject::WorkflowRun(id) => RunId::Workflow(WorkflowRunId::new(id)),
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

wire_union!(RunState, "kind", {
    RunState::Task(code) => "task" { code: TaskStateWire = TaskStateWire(*code) },
    RunState::Workflow(code) => "workflow" { code: WorkflowStateWire = WorkflowStateWire(*code) },
});

wire_answer!(ListedQuarantine {
    id: Decimal<0, { i64::MAX }> = |quarantine| Decimal(quarantine.id.event_seq()),
    reason: QuarantineReasonWire = |quarantine| QuarantineReasonWire(quarantine.detail.reason()),
    detail: Text<QUARANTINE_TEXT_WIRE_MAXIMUM> = |quarantine| {
        cut_text(&render_quarantine_detail(&quarantine.detail))
    },
    since: DateTime<Utc> = |quarantine| quarantine.since,
});

wire_answer!(RunSummary {
    run: RunId = |summary| run_of(summary.subject),
    retention_class_id: Int<1, RETENTION_CLASS_MAXIMUM> = |summary| {
        Int(i64::from(summary.retention_class_id))
    },
    name: Text<DEFINITION_NAME_MAX_BYTES> = |summary| bounded_text(&summary.name),
    workflow_version: Option<StoredVersion> = |summary| summary.workflow_version.map(StoredVersion),
    state: RunState = |summary| summary.state,
    sent_at: DateTime<Utc> = |summary| summary.sent_at,
    end: Option<EndWire> = |summary| summary.end.map(EndWire),
    quarantine: Option<ListedQuarantine> = |summary| summary.quarantine.clone(),
});

wire_answer!(RunPage {
    items: Items<RunSummary, PAGE_MAXIMUM> = |page| Items(page.items.clone()),
    next_page: Option<RunListCursor> = |page| page.next_after,
    position: crate::broker::repeat::FeedPositionText = |page| page.position,
    scan: PageScanWire = |page| PageScanWire(page.scan),
});
