//! The answers of the reads and the waits on the wire.
//!
//! An answer that is one of several cases is a tagged union (`kind`). A value
//! that a wait saw (`Seen`) writes its value, its token and the versions that
//! it skipped as the members of its case.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::output_chunks::OutputChunkRow;
use crate::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
use crate::core::defaults::{HOOKS_PER_SUBJECT_MAXIMUM, OUTPUT_READ_CHUNKS_MAXIMUM, PAGE_MAXIMUM};
use crate::operations::reads::answers::HistoryEventRead;
use crate::operations::reads::public_state::{
    PublicTaskRunEnd, PublicWorkflowRunState, PublicWorkflowStep,
};
use crate::operations::reads::{
    EndHooksAnswer, OutputWaitAnswer, Page, PlainValue, PublishedFact, PublishedRead, ReplyAnswer,
    Seen, StateChangeAnswer, TaskPublishedWaitAnswer, TaskWaitAnswer, WorkflowPublishedWaitAnswer,
    WorkflowWaitAnswer,
};
use crate::operations::wire::families::feed_ops::feed::NoticeDocument;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Int, Items};
use crate::operations::wire::shape::{ValueSlot, WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{RunId, TaskRunId, WorkflowRunId};
use crate::workflow_engine::hooks::model::HookRun;
use crate::workflow_engine::signals::ReplyNotComingCause;
use crate::{wire_answer_rw, wire_union_rw};

use super::arguments::{ChangeTokenWire, PageCursorWire};
use super::codes::{
    attempt_of, attempt_wire, count_of, int_of, integer, unsigned, AttemptNumberWire, Code,
    StoredInteger, UnsignedCount,
};
use crate::operations::wire::families::sends::answers::int4_of;

impl WireShape for PlainValue {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: crate::values::STORED_VALUE_MAXIMUM,
    };
}

impl WriteWire for PlainValue {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        out.slot(self.as_bytes())
    }
}

impl ReadWire for PlainValue {
    /// The bytes of the slot, at most the stored value maximum.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.slot(crate::values::STORED_VALUE_MAXIMUM)
            .map(|bytes| PlainValue::new(bytes.to_vec()))
    }
}

/// The publishes of one published value name: 1 at the first publish, at most
/// the largest stored `integer`.
type PublishCount = Int<1, { i32::MAX as i64 }>;

wire_union_rw!(PublishedRead, "kind", {
    PublishedRead::Published(fact) => "published" {
        value: PlainValue = PlainValue::clone(&fact.value),
        publish_count: PublishCount = Int(i64::from(fact.publish_count)),
    } => PublishedRead::Published(PublishedFact {
        value,
        publish_count: int4_of(publish_count),
    }),
    PublishedRead::NotPublishedYet => "not_published_yet" {} => PublishedRead::NotPublishedYet,
});

wire_union_rw!(TaskWaitAnswer, "kind", {
    TaskWaitAnswer::Ended(end) => "ended" {
        end: PublicTaskRunEnd = PublicTaskRunEnd::clone(end),
    } => TaskWaitAnswer::Ended(Box::new(end)),
    TaskWaitAnswer::TimedOut { last_state } => "timed_out" {
        last_state: Code<TaskRunStateCode> = Code(*last_state),
    } => TaskWaitAnswer::TimedOut { last_state: last_state.0 },
});

wire_union_rw!(WorkflowWaitAnswer, "kind", {
    WorkflowWaitAnswer::Ended(detail) => "ended" {
        detail: PublicWorkflowRunState = PublicWorkflowRunState::clone(detail),
    } => WorkflowWaitAnswer::Ended(Box::new(detail)),
    WorkflowWaitAnswer::TimedOut { state } => "timed_out" {
        state: Code<WorkflowRunStateCode> = Code(*state),
    } => WorkflowWaitAnswer::TimedOut { state: state.0 },
});

wire_union_rw!(StateChangeAnswer, "kind", {
    StateChangeAnswer::Changed(seen) => "changed" {
        value: PublicWorkflowRunState = PublicWorkflowRunState::clone(&seen.value),
        token: ChangeTokenWire = ChangeTokenWire(seen.token),
        skipped: UnsignedCount = unsigned(seen.skipped),
    } => StateChangeAnswer::Changed(Seen {
        value: Box::new(value),
        token: token.0,
        skipped: count_of(skipped),
    }),
    StateChangeAnswer::TimedOut { state } => "timed_out" {
        state: Code<WorkflowRunStateCode> = Code(*state),
    } => StateChangeAnswer::TimedOut { state: state.0 },
});

wire_union_rw!(TaskPublishedWaitAnswer, "kind", {
    TaskPublishedWaitAnswer::Published(seen) => "published" {
        value: PlainValue = PlainValue::clone(&seen.value),
        token: ChangeTokenWire = ChangeTokenWire(seen.token),
        skipped: UnsignedCount = unsigned(seen.skipped),
    } => TaskPublishedWaitAnswer::Published(Seen { value, token: token.0, skipped: count_of(skipped) }),
    TaskPublishedWaitAnswer::NoMoreValues { end } => "no_more_values" {
        end: Code<RunEndKind> = Code(*end),
    } => TaskPublishedWaitAnswer::NoMoreValues { end: end.0 },
    TaskPublishedWaitAnswer::TimedOut { last_state } => "timed_out" {
        last_state: Code<TaskRunStateCode> = Code(*last_state),
    } => TaskPublishedWaitAnswer::TimedOut { last_state: last_state.0 },
});

wire_union_rw!(WorkflowPublishedWaitAnswer, "kind", {
    WorkflowPublishedWaitAnswer::Published(seen) => "published" {
        value: PlainValue = PlainValue::clone(&seen.value),
        token: ChangeTokenWire = ChangeTokenWire(seen.token),
        skipped: UnsignedCount = unsigned(seen.skipped),
    } => WorkflowPublishedWaitAnswer::Published(Seen { value, token: token.0, skipped: count_of(skipped) }),
    WorkflowPublishedWaitAnswer::NoMoreValues { end } => "no_more_values" {
        end: Code<RunEndKind> = Code(*end),
    } => WorkflowPublishedWaitAnswer::NoMoreValues { end: end.0 },
    WorkflowPublishedWaitAnswer::TimedOut { state } => "timed_out" {
        state: Code<WorkflowRunStateCode> = Code(*state),
    } => WorkflowPublishedWaitAnswer::TimedOut { state: state.0 },
});

wire_union_rw!(ReplyAnswer, "kind", {
    ReplyAnswer::Replied(value) => "replied" {
        value: PlainValue = PlainValue::clone(value),
    } => ReplyAnswer::Replied(value),
    ReplyAnswer::NotComing { cause, receiver_end } => "not_coming" {
        cause: Code<ReplyNotComingCause> = Code(*cause),
        receiver_end: Code<RunEndKind> = Code(*receiver_end),
    } => ReplyAnswer::NotComing { cause: cause.0, receiver_end: receiver_end.0 },
    ReplyAnswer::TimedOut { receiver_state } => "timed_out" {
        receiver_state: Code<WorkflowRunStateCode> = Code(*receiver_state),
    } => ReplyAnswer::TimedOut { receiver_state: receiver_state.0 },
});

wire_union_rw!(OutputWaitAnswer, "kind", {
    OutputWaitAnswer::Chunks { attempt, chunks, has_more, attempt_ended } => "chunks" {
        attempt: AttemptNumberWire = attempt_wire(*attempt),
        chunks: Items<OutputChunkRow, OUTPUT_READ_CHUNKS_MAXIMUM> = Items(chunks.clone()),
        has_more: bool = *has_more,
        attempt_ended: bool = *attempt_ended,
    } => OutputWaitAnswer::Chunks {
        attempt: attempt_of(attempt),
        chunks: chunks.0,
        has_more,
        attempt_ended,
    },
    OutputWaitAnswer::Cut { attempt, seq } => "cut" {
        attempt: AttemptNumberWire = attempt_wire(*attempt),
        seq: StoredInteger = integer(*seq),
    } => OutputWaitAnswer::Cut { attempt: attempt_of(attempt), seq: int_of(seq) },
    OutputWaitAnswer::Done(end) => "done" {
        end: PublicTaskRunEnd = PublicTaskRunEnd::clone(end),
    } => OutputWaitAnswer::Done(Box::new(end)),
    OutputWaitAnswer::TimedOut { last_state } => "timed_out" {
        last_state: Code<TaskRunStateCode> = Code(*last_state),
    } => OutputWaitAnswer::TimedOut { last_state: last_state.0 },
});

/// The run that one end hook started, as a run id of its kind.
fn hook_run_id(run: &HookRun) -> RunId {
    match run {
        HookRun::Task(id) => RunId::Task(TaskRunId::new(*id)),
        HookRun::Workflow(id) => RunId::Workflow(WorkflowRunId::new(*id)),
    }
}

/// The run of an end hook that a run id names.
fn hook_run_of(run: RunId) -> HookRun {
    match run {
        RunId::Task(id) => HookRun::Task(id.uuid()),
        RunId::Workflow(id) => HookRun::Workflow(id.uuid()),
    }
}

wire_union_rw!(EndHooksAnswer, "kind", {
    EndHooksAnswer::Started(runs) => "started" {
        runs: Items<RunId, HOOKS_PER_SUBJECT_MAXIMUM> = Items(runs.iter().map(hook_run_id).collect()),
    } => EndHooksAnswer::Started(runs.0.into_iter().map(hook_run_of).collect()),
    EndHooksAnswer::SubjectNotEnded => "subject_not_ended" {} => EndHooksAnswer::SubjectNotEnded,
});

wire_answer_rw!(Page<PublicWorkflowStep> {
    items: Items<PublicWorkflowStep, PAGE_MAXIMUM> = |page| Items(page.items.clone()),
    next: Option<PageCursorWire> = |page| page.next.clone().map(PageCursorWire),
} reads Page { items: items.0, next: next.map(|cursor| cursor.0) });

wire_answer_rw!(HistoryEventRead {
    at: DateTime<Utc> = |event| event.at,
    notice: NoticeDocument = |event| NoticeDocument(event.notice.clone()),
} reads HistoryEventRead { at, notice: notice.0 });

wire_answer_rw!(Page<HistoryEventRead> {
    items: Items<HistoryEventRead, PAGE_MAXIMUM> = |page| Items(page.items.clone()),
    next: Option<PageCursorWire> = |page| page.next.clone().map(PageCursorWire),
} reads Page { items: items.0, next: next.map(|cursor| cursor.0) });
