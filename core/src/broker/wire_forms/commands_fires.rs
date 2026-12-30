//! How types of this layer stand on the wire.

use crate::broker::schedules::{
    FireIssuer, FiredRunState, ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFiresCursor,
    ScheduleFiresPage,
};
use crate::broker::wire_forms::commands_values::refused_as;
use crate::broker::wire_forms::sends_answers::int2_of;
use crate::broker::wire_forms::shared::{cursor_text, INT2_MAXIMUM, INT4_MAXIMUM};
use chrono::{DateTime, Utc};
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
use perennial_core_model::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, PAGE_MAXIMUM, TEXT_FORM_MAX_PAGE_CURSOR,
};
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_model::refusal::call_field::CallField;
use perennial_core_model::refusal::ids::{TaskRunId, WorkflowRunId};
use perennial_core_model::wire::forms::sends_answers::int4_of;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::scalars::{Int, Items, Text};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_model::{wire_answer_rw, wire_union_rw};
use serde_json::Value;
use uuid::Uuid;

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
