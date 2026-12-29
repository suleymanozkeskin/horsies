//! The fire history of a schedule on the wire: v9 `schedules.fires`. A page
//! holds the runs that fire times made and the fire times that made none,
//! newest first, and the text of the cursor of the next page.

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
use uuid::Uuid;

use super::values::refused_as;
use crate::broker::schedules::{
    FireIssuer, FiredRunState, ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFiresCursor,
    ScheduleFiresPage, ScheduleFiresPageRequest, ScheduleRefusalCause,
};
use crate::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
use crate::core::defaults::{DEFINITION_NAME_MAX_BYTES, PAGE_MAXIMUM, TEXT_FORM_MAX_PAGE_CURSOR};
use crate::operations::commands::ListScheduleFires;
use crate::operations::wire::families::reads::PageSize;
use crate::operations::wire::families::sends::answers::{int2_of, int4_of};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Int, Items, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::shared::{cursor_text, INT2_MAXIMUM, INT4_MAXIMUM};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    CallField, NameKind, RegisteredName, SubjectTarget, TaskRunId, WorkflowRunId,
};
use crate::{wire_answer_rw, wire_choice, wire_request, wire_union_rw};

/// The cursor of the next page of a fire list: its text form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FiresAfter(pub ScheduleFiresCursor);

impl WireShape for FiresAfter {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_PAGE_CURSOR,
    };
}

impl WriteWire for FiresAfter {
    fn write(&self, out: &mut WireOut) -> Value {
        cursor_text(self.0.to_text()).write(out)
    }
}

impl ReadWire for FiresAfter {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_PAGE_CURSOR>::read(from)?.0;
        ScheduleFiresCursor::parse(&text)
            .map(Self)
            .map_err(|refused| {
                refused_as(
                    from,
                    (refused.invalid_call_code(), CallField::After),
                    refused,
                )
            })
    }
}

/// The arguments of `fires`.
pub struct FiresArgs {
    pub name: RegisteredName,
    pub page_size: PageSize,
    pub after: Option<FiresAfter>,
    pub from_at: Option<DateTime<Utc>>,
    pub to_at: Option<DateTime<Utc>>,
}

wire_request!(FiresArgs {
    name: RegisteredName => CallField::Name,
    page_size: PageSize => CallField::PageSize,
    after: Option<FiresAfter> => CallField::After,
    from_at: Option<DateTime<Utc>> => CallField::FromAt,
    to_at: Option<DateTime<Utc>> => CallField::ToAt,
});

impl WireOperation for ListScheduleFires {
    const NAME: &'static str = "list_schedule_fires";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = FiresArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: FiresArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ListScheduleFires {
            request: ScheduleFiresPageRequest {
                schedule_name: request.name.as_str().to_owned(),
                size: request.page_size.0,
                from: request.from_at,
                to: request.to_at,
                after: request.after.map(|after| after.0),
            },
        })
    }
}

wire_choice!(ScheduleRefusalCause {
    ScheduleRefusalCause::IdRangeClosed => "ID_RANGE_CLOSED",
    ScheduleRefusalCause::RunLimitFull => "RUN_LIMIT_FULL",
    ScheduleRefusalCause::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
    ScheduleRefusalCause::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
    ScheduleRefusalCause::FireTimeTakenByAnotherRun => "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
    ScheduleRefusalCause::LimitKeyInvalid => "LIMIT_KEY_INVALID",
    ScheduleRefusalCause::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
    ScheduleRefusalCause::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
});

wire_union_rw!(FireIssuer, "kind", {
    FireIssuer::Scheduler => "scheduler" {} => FireIssuer::Scheduler,
    FireIssuer::Command { command_id } => "command" { command_id: Uuid = *command_id } => FireIssuer::Command { command_id },
});

wire_union_rw!(FiredRunState<TaskRunStateCode>, "kind", {
    FiredRunState::Open { state_code } => "open" { state_code: TaskRunStateCode = *state_code } => FiredRunState::Open { state_code },
    FiredRunState::Ended { end_kind, ended_at } => "ended" {
        end_kind: RunEndKind = *end_kind,
        ended_at: DateTime<Utc> = *ended_at,
    } => FiredRunState::Ended { end_kind, ended_at },
});

wire_union_rw!(FiredRunState<WorkflowRunStateCode>, "kind", {
    FiredRunState::Open { state_code } => "open" { state_code: WorkflowRunStateCode = *state_code } => FiredRunState::Open { state_code },
    FiredRunState::Ended { end_kind, ended_at } => "ended" {
        end_kind: RunEndKind = *end_kind,
        ended_at: DateTime<Utc> = *ended_at,
    } => FiredRunState::Ended { end_kind, ended_at },
});

wire_union_rw!(ScheduleFireEntryKind, "kind", {
    ScheduleFireEntryKind::FiredTaskRun {
        task_run_id, retention_class_id, task_name_id, task_name, fired_by, skipped_before,
        sent_at, state,
    } => "fired_task_run" {
        task_run_id: TaskRunId = TaskRunId::new(*task_run_id),
        retention_class_id: Int<1, INT2_MAXIMUM> = Int(i64::from(*retention_class_id)),
        task_name_id: Int<1, INT4_MAXIMUM> = Int(i64::from(*task_name_id)),
        task_name: Text<DEFINITION_NAME_MAX_BYTES> = Text(task_name.clone()),
        fired_by: FireIssuer = *fired_by,
        skipped_before: Int<0, INT4_MAXIMUM> = Int(i64::from(*skipped_before)),
        sent_at: DateTime<Utc> = *sent_at,
        state: FiredRunState<TaskRunStateCode> = *state,
    } => ScheduleFireEntryKind::FiredTaskRun { task_run_id: task_run_id.uuid(), retention_class_id: int2_of(retention_class_id), task_name_id: int4_of(task_name_id), task_name: task_name.0, fired_by, skipped_before: int4_of(skipped_before), sent_at, state },
    ScheduleFireEntryKind::FiredWorkflowRun {
        workflow_run_id, retention_class_id, workflow_version_id, workflow_name, version,
        fired_by, skipped_before, started_at, state,
    } => "fired_workflow_run" {
        workflow_run_id: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        retention_class_id: Int<1, INT2_MAXIMUM> = Int(i64::from(*retention_class_id)),
        workflow_version_id: Int<1, INT4_MAXIMUM> = Int(i64::from(*workflow_version_id)),
        workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = Text(workflow_name.clone()),
        version: Int<1, INT2_MAXIMUM> = Int(i64::from(*version)),
        fired_by: FireIssuer = *fired_by,
        skipped_before: Int<0, INT4_MAXIMUM> = Int(i64::from(*skipped_before)),
        started_at: DateTime<Utc> = *started_at,
        state: FiredRunState<WorkflowRunStateCode> = *state,
    } => ScheduleFireEntryKind::FiredWorkflowRun { workflow_run_id: workflow_run_id.uuid(), retention_class_id: int2_of(retention_class_id), workflow_version_id: int4_of(workflow_version_id), workflow_name: workflow_name.0, version: int2_of(version), fired_by, skipped_before: int4_of(skipped_before), started_at, state },
    ScheduleFireEntryKind::Refused { cause, refused_at, skipped_before } => "refused" {
        cause: ScheduleRefusalCause = *cause,
        refused_at: DateTime<Utc> = *refused_at,
        skipped_before: Int<0, INT4_MAXIMUM> = Int(i64::from(*skipped_before)),
    } => ScheduleFireEntryKind::Refused { cause, refused_at, skipped_before: int4_of(skipped_before) },
});

wire_answer_rw!(ScheduleFireEntry {
    fire_time: DateTime<Utc> = |entry| entry.fire_time,
    kind: ScheduleFireEntryKind = |entry| entry.kind.clone(),
} reads ScheduleFireEntry { fire_time, kind });

wire_answer_rw!(ScheduleFiresPage {
    schedule_name_id: Int<1, INT4_MAXIMUM> = |page| Int(i64::from(page.schedule_name_id)),
    entries: Items<ScheduleFireEntry, PAGE_MAXIMUM> = |page| Items(page.entries.clone()),
    next_cursor: Option<FiresAfter> = |page| page.next_cursor.map(FiresAfter),
    has_more: bool = |page| page.has_more,
} reads ScheduleFiresPage { schedule_name_id: int4_of(schedule_name_id), entries: entries.0, next_cursor: next_cursor.map(|cursor| cursor.0), has_more });
