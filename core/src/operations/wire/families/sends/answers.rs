//! The answers of the sends, the starts, the reruns and the signals on the
//! wire. Each record mirrors the answer of the core one member for one field;
//! an enum is a tagged union whose member `kind` names the variant.
//!
//! v9 reads them as `Sent` and `Started` (`run`, `replayed`), `BatchSent`,
//! `Repaired` (the `copy` of a repeat), `SignalSent` and `SignaledOrStarted`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::enqueue_task::{
    ReplayedRunEnd, SendItemOutcome, SendLimitDisposition, SendTaskAnswer, SendTaskBatchAnswer,
};
use crate::broker::registries::WorkflowForm;
use crate::catalog::RunEndKind;
use crate::core::defaults::BATCH_ITEM_MAXIMUM;
use crate::core::history::rerun::{TaskRerunAnswer, WorkflowRerunAnswer};
use crate::operations::sends::workflow_start::{Answered, CopyOutcome};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Decimal, Int, Items};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, TaskRunId,
    WorkflowRunId,
};
use crate::workflow_engine::signals::{
    SentSignalRef, SignalDelivery, SignalOrStartAnswer, SignalSendAnswer,
};
use crate::workflow_engine::start_statement::{
    StartLimitDisposition, StartWorkflowAnswer, StartWorkflowBatchAnswer, StartWorkflowItemOutcome,
};
use crate::{wire_answer, wire_answer_rw, wire_union, wire_union_rw};

/// The lowest `integer` (`int4`) of PostgreSQL, a JSON integer.
pub(crate) const INT4_LOWEST: i64 = i32::MIN as i64;
/// The highest `integer` (`int4`) of PostgreSQL.
pub(crate) const INT4_HIGHEST: i64 = i32::MAX as i64;
/// The highest `smallint` (`int2`) of PostgreSQL.
pub(crate) const INT2_HIGHEST: i64 = i16::MAX as i64;
/// The highest count that a `u32` holds.
pub(crate) const U32_HIGHEST: i64 = u32::MAX as i64;

/// An `integer` id of a registry row or a route.
pub(crate) type Int4 = Int<INT4_LOWEST, INT4_HIGHEST>;
/// A `bigint` (a sequence number, a transaction id): decimal text.
pub(crate) type Int8 = Decimal<{ i64::MIN }, { i64::MAX }>;
/// A retention class id (`smallint`, from 1).
pub(crate) type ClassId = Int<1, INT2_HIGHEST>;
/// A count of a batch.
pub(crate) type BatchCount = Int<0, { BATCH_ITEM_MAXIMUM as i64 }>;

/// A closed enum whose variants carry no data: a tagged union whose variants
/// have no members. States the shape and the writer once.
macro_rules! unit_union {
    ($ty:ty, { $( $variant:path => $tag:literal ),+ $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Tagged {
                    tag: "kind",
                    variants: &[
                        $( $crate::operations::wire::shape::WireVariant {
                            tag: $tag,
                            fields: &[],
                        } ),+
                    ],
                };
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let tag = match self {
                    $( $variant => $tag ),+
                };
                serde_json::json!({ "kind": tag })
            }
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                from.only_members(&["kind"])?;
                let kind = from.member("kind")?;
                match kind.text()? {
                    $( $tag => Ok($variant), )+
                    _ => Err(kind.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }
    };
}

pub(crate) use unit_union;

/// Raises the defect of an answer that holds a value that its type cannot
/// write: a refusal inside an answer, which `apply` turns into an error.
pub(crate) fn raise_unwritable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

/// The end of a replayed run, as the wire member `end`: absent while the run
/// has not ended.
pub(crate) fn wire_end_of(end: ReplayedRunEnd) -> Option<RunEndKind> {
    match end {
        ReplayedRunEnd::NotEnded => None,
        ReplayedRunEnd::Ended(kind) => Some(kind),
    }
}

/// The `integer` (`int4`) that a bounded wire integer holds. The reader of
/// the wire type checked the bound, so a value outside `i32` is a defect.
pub(crate) fn int4_of<const MIN: i64, const MAX: i64>(value: Int<MIN, MAX>) -> i32 {
    match i32::try_from(value.0) {
        Ok(narrow) => narrow,
        Err(_) => raise_unreadable(),
    }
}

/// The `smallint` (`int2`) that a bounded wire integer holds.
pub(crate) fn int2_of<const MIN: i64, const MAX: i64>(value: Int<MIN, MAX>) -> i16 {
    match i16::try_from(value.0) {
        Ok(narrow) => narrow,
        Err(_) => raise_unreadable(),
    }
}

/// The `u32` count that a bounded wire integer holds.
pub(crate) fn u32_of<const MIN: i64, const MAX: i64>(value: Int<MIN, MAX>) -> u32 {
    match u32::try_from(value.0) {
        Ok(narrow) => narrow,
        Err(_) => raise_unreadable(),
    }
}

/// Raises the defect of a bounded wire integer that does not fit its column.
pub(crate) fn raise_unreadable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::RelayedReplyUnreadable,
        },
    }
    .raise()
}

/// The replayed end that a wire member `end` reads back as.
pub(crate) fn replayed_end_of(end: Option<RunEndKind>) -> ReplayedRunEnd {
    match end {
        None => ReplayedRunEnd::NotEnded,
        Some(kind) => ReplayedRunEnd::Ended(kind),
    }
}

wire_union_rw!(SendLimitDisposition, "kind", {
    SendLimitDisposition::Unlimited => "unlimited" {} => SendLimitDisposition::Unlimited,
    SendLimitDisposition::HoldsPlace { run_limit_id, may_run_from } => "holds_place" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        may_run_from: DateTime<Utc> = *may_run_from,
    } => SendLimitDisposition::HoldsPlace { run_limit_id: int4_of(run_limit_id), may_run_from },
    SendLimitDisposition::WaitingForPlace { run_limit_id, wait_seq } => "waiting_for_place" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        wait_seq: Int8 = Decimal(*wait_seq),
    } => SendLimitDisposition::WaitingForPlace {
        run_limit_id: int4_of(run_limit_id),
        wait_seq: wait_seq.0,
    },
    SendLimitDisposition::ArrivesWhenDue { run_limit_id, arrives_at } => "arrives_when_due" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        arrives_at: DateTime<Utc> = *arrives_at,
    } => SendLimitDisposition::ArrivesWhenDue { run_limit_id: int4_of(run_limit_id), arrives_at },
});

wire_union_rw!(StartLimitDisposition, "kind", {
    StartLimitDisposition::Unlimited => "unlimited" {} => StartLimitDisposition::Unlimited,
    StartLimitDisposition::HoldsPlace { run_limit_id, may_run_from } => "holds_place" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        may_run_from: DateTime<Utc> = *may_run_from,
    } => StartLimitDisposition::HoldsPlace { run_limit_id: int4_of(run_limit_id), may_run_from },
    StartLimitDisposition::WaitingForPlace { run_limit_id, wait_seq } => "waiting_for_place" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        wait_seq: Int8 = Decimal(*wait_seq),
    } => StartLimitDisposition::WaitingForPlace {
        run_limit_id: int4_of(run_limit_id),
        wait_seq: wait_seq.0,
    },
    StartLimitDisposition::ArrivesWhenDue { run_limit_id, arrives_at } => "arrives_when_due" {
        run_limit_id: Int4 = Int(i64::from(*run_limit_id)),
        arrives_at: DateTime<Utc> = *arrives_at,
    } => StartLimitDisposition::ArrivesWhenDue { run_limit_id: int4_of(run_limit_id), arrives_at },
});

wire_union_rw!(SendItemOutcome, "kind", {
    SendItemOutcome::Sent { task_run_id, due_at, deadline, route_id, limit } => "sent" {
        run: TaskRunId = TaskRunId::new(*task_run_id),
        due_at: DateTime<Utc> = *due_at,
        deadline: Option<DateTime<Utc>> = *deadline,
        route_id: Int4 = Int(i64::from(*route_id)),
        limit: SendLimitDisposition = *limit,
    } => SendItemOutcome::Sent {
        task_run_id: run.uuid(),
        due_at,
        deadline,
        route_id: int4_of(route_id),
        limit,
    },
    SendItemOutcome::Replayed { task_run_id, end_kind, kept_until } => "replayed" {
        run: TaskRunId = TaskRunId::new(*task_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => SendItemOutcome::Replayed {
        task_run_id: run.uuid(),
        end_kind: replayed_end_of(end),
        kept_until,
    },
});

wire_answer_rw!(SendTaskAnswer {
    item: SendItemOutcome = |answer| answer.item.clone(),
} reads SendTaskAnswer { item });

wire_answer_rw!(SendTaskBatchAnswer {
    items: Items<SendItemOutcome, BATCH_ITEM_MAXIMUM> = |answer| Items(answer.items.clone()),
} reads SendTaskBatchAnswer { items: items.into_items() });

unit_union!(WorkflowForm, {
    WorkflowForm::Graph => "graph",
    WorkflowForm::DurableFunction => "durable_function",
});

wire_union_rw!(StartWorkflowItemOutcome, "kind", {
    StartWorkflowItemOutcome::Started {
        workflow_run_id, workflow_version_id, version, form, due_at, deadline, route_id, limit,
    } => "started" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        workflow_version_id: Int4 = Int(i64::from(*workflow_version_id)),
        version: Int<1, INT2_HIGHEST> = Int(i64::from(*version)),
        form: WorkflowForm = *form,
        due_at: DateTime<Utc> = *due_at,
        deadline: Option<DateTime<Utc>> = *deadline,
        route_id: Int4 = Int(i64::from(*route_id)),
        limit: StartLimitDisposition = *limit,
    } => StartWorkflowItemOutcome::Started {
        workflow_run_id: run.uuid(),
        workflow_version_id: int4_of(workflow_version_id),
        version: int2_of(version),
        form,
        due_at,
        deadline,
        route_id: int4_of(route_id),
        limit,
    },
    StartWorkflowItemOutcome::Replayed { workflow_run_id, end_kind, kept_until } => "replayed" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => StartWorkflowItemOutcome::Replayed {
        workflow_run_id: run.uuid(),
        end_kind: replayed_end_of(end),
        kept_until,
    },
});

wire_answer_rw!(StartWorkflowAnswer {
    item: StartWorkflowItemOutcome = |answer| answer.item.clone(),
} reads StartWorkflowAnswer { item });

wire_answer_rw!(StartWorkflowBatchAnswer {
    items: Items<StartWorkflowItemOutcome, BATCH_ITEM_MAXIMUM> =
        |answer| Items(answer.items.clone()),
} reads StartWorkflowBatchAnswer { items: items.into_items() });

unit_union!(CopyOutcome, {
    CopyOutcome::FirstCopy => "first_copy",
    CopyOutcome::FirstCallHadCommitted => "first_call_had_committed",
    CopyOutcome::RepeatCommittedIt => "repeat_committed_it",
});

wire_answer_rw!(Answered<StartWorkflowAnswer> {
    answer: StartWorkflowAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });

wire_answer_rw!(Answered<StartWorkflowBatchAnswer> {
    answer: StartWorkflowBatchAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });

wire_answer_rw!(Answered<WorkflowRerunAnswer> {
    answer: WorkflowRerunAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });

/// A task rerun that ran: the answer of `RerunTaskRun` and of its repeat.
/// `apply` turns a refused rerun into a refusal of the call, so an answer
/// never holds `TaskRerunAnswer::Refused`.
#[derive(Debug, Clone, Copy)]
enum TaskRerunRan {
    Enqueued {
        command_id: uuid::Uuid,
        new_task_run_id: uuid::Uuid,
        source_task_run_id: uuid::Uuid,
        rerun_root_task_run_id: uuid::Uuid,
        due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
        route_id: i32,
        limit: SendLimitDisposition,
    },
    KeyReplayed {
        command_id: uuid::Uuid,
        existing_task_run_id: uuid::Uuid,
        source_task_run_id: uuid::Uuid,
        rerun_root_task_run_id: uuid::Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    AlreadyApplied {
        command_id: uuid::Uuid,
        new_task_run_id: uuid::Uuid,
        source_task_run_id: uuid::Uuid,
        rerun_root_task_run_id: uuid::Uuid,
        replayed: bool,
    },
}

/// The rerun of `answer` that ran. A refused answer raises the defect
/// `WireAnswerNotWritable`.
fn ran(answer: &TaskRerunAnswer) -> TaskRerunRan {
    match *answer {
        TaskRerunAnswer::Enqueued {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        } => TaskRerunRan::Enqueued {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        },
        TaskRerunAnswer::KeyReplayed {
            command_id,
            existing_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            end_kind,
            kept_until,
        } => TaskRerunRan::KeyReplayed {
            command_id,
            existing_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            end_kind,
            kept_until,
        },
        TaskRerunAnswer::AlreadyApplied {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            replayed,
        } => TaskRerunRan::AlreadyApplied {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            replayed,
        },
        TaskRerunAnswer::Refused(_) => raise_unwritable(),
    }
}

wire_union_rw!(TaskRerunRan, "kind", {
    TaskRerunRan::Enqueued {
        command_id, new_task_run_id, source_task_run_id, rerun_root_task_run_id, due_at, deadline,
        route_id, limit,
    } => "enqueued" {
        command_id: uuid::Uuid = *command_id,
        run: TaskRunId = TaskRunId::new(*new_task_run_id),
        source: TaskRunId = TaskRunId::new(*source_task_run_id),
        rerun_root: TaskRunId = TaskRunId::new(*rerun_root_task_run_id),
        due_at: DateTime<Utc> = *due_at,
        deadline: Option<DateTime<Utc>> = *deadline,
        route_id: Int4 = Int(i64::from(*route_id)),
        limit: SendLimitDisposition = *limit,
    } => TaskRerunRan::Enqueued {
        command_id,
        new_task_run_id: run.uuid(),
        source_task_run_id: source.uuid(),
        rerun_root_task_run_id: rerun_root.uuid(),
        due_at,
        deadline,
        route_id: int4_of(route_id),
        limit,
    },
    TaskRerunRan::KeyReplayed {
        command_id, existing_task_run_id, source_task_run_id, rerun_root_task_run_id, end_kind,
        kept_until,
    } => "key_replayed" {
        command_id: uuid::Uuid = *command_id,
        run: TaskRunId = TaskRunId::new(*existing_task_run_id),
        source: TaskRunId = TaskRunId::new(*source_task_run_id),
        rerun_root: TaskRunId = TaskRunId::new(*rerun_root_task_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => TaskRerunRan::KeyReplayed {
        command_id,
        existing_task_run_id: run.uuid(),
        source_task_run_id: source.uuid(),
        rerun_root_task_run_id: rerun_root.uuid(),
        end_kind: replayed_end_of(end),
        kept_until,
    },
    TaskRerunRan::AlreadyApplied {
        command_id, new_task_run_id, source_task_run_id, rerun_root_task_run_id, replayed,
    } => "already_applied" {
        command_id: uuid::Uuid = *command_id,
        run: TaskRunId = TaskRunId::new(*new_task_run_id),
        source: TaskRunId = TaskRunId::new(*source_task_run_id),
        rerun_root: TaskRunId = TaskRunId::new(*rerun_root_task_run_id),
        replayed: bool = *replayed,
    } => TaskRerunRan::AlreadyApplied {
        command_id,
        new_task_run_id: run.uuid(),
        source_task_run_id: source.uuid(),
        rerun_root_task_run_id: rerun_root.uuid(),
        replayed,
    },
});

/// The answer that a task rerun that ran gives. A rerun that was refused is
/// no answer: `apply` turns it into a refusal of the call.
fn answer_of_ran(ran: TaskRerunRan) -> TaskRerunAnswer {
    match ran {
        TaskRerunRan::Enqueued {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        } => TaskRerunAnswer::Enqueued {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        },
        TaskRerunRan::KeyReplayed {
            command_id,
            existing_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            end_kind,
            kept_until,
        } => TaskRerunAnswer::KeyReplayed {
            command_id,
            existing_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            end_kind,
            kept_until,
        },
        TaskRerunRan::AlreadyApplied {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            replayed,
        } => TaskRerunAnswer::AlreadyApplied {
            command_id,
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            replayed,
        },
    }
}

impl ReadWire for TaskRerunAnswer {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        TaskRerunRan::read(from).map(answer_of_ran)
    }
}

impl WireShape for TaskRerunAnswer {
    const SHAPE: WireType = TaskRerunRan::SHAPE;
}

impl WriteWire for TaskRerunAnswer {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        ran(self).write(out)
    }
}

wire_union_rw!(WorkflowRerunAnswer, "kind", {
    WorkflowRerunAnswer::Started { workflow_run_id, rerun_root_workflow_run_id, due_at, limit } =>
        "started" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        rerun_root: WorkflowRunId = WorkflowRunId::new(*rerun_root_workflow_run_id),
        due_at: DateTime<Utc> = *due_at,
        limit: StartLimitDisposition = *limit,
    } => WorkflowRerunAnswer::Started {
        workflow_run_id: run.uuid(),
        rerun_root_workflow_run_id: rerun_root.uuid(),
        due_at,
        limit,
    },
    WorkflowRerunAnswer::KeyReplayed { workflow_run_id, end_kind, kept_until } => "key_replayed" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        end: Option<RunEndKind> = wire_end_of(*end_kind),
        kept_until: Option<DateTime<Utc>> = *kept_until,
    } => WorkflowRerunAnswer::KeyReplayed {
        workflow_run_id: run.uuid(),
        end_kind: replayed_end_of(end),
        kept_until,
    },
    WorkflowRerunAnswer::AlreadyApplied { workflow_run_id, replayed } => "already_applied" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        replayed: bool = *replayed,
    } => WorkflowRerunAnswer::AlreadyApplied { workflow_run_id: run.uuid(), replayed },
});

unit_union!(SignalDelivery, {
    SignalDelivery::Delivered => "delivered",
    SignalDelivery::Buffered => "buffered",
});

/// The receiving run of a signal that a reply wait names, with the member
/// names that the wait reads (`wait_reply.sent.receiver`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SentReceiver(pub(crate) crate::broker::workflow_reads::WorkflowRunLocation);

wire_answer_rw!(SentReceiver {
    workflow_run_id: uuid::Uuid = |receiver| receiver.0.workflow_run_id,
    retention_class_id: ClassId = |receiver| Int(i64::from(receiver.0.retention_class_id)),
} reads SentReceiver(crate::broker::workflow_reads::WorkflowRunLocation {
    workflow_run_id,
    retention_class_id: int2_of(retention_class_id),
}));

// A signal as a reply wait names it (`wait_reply.sent`): the receiving run and
// the dedup digest of the signal in it.
wire_answer_rw!(SentSignalRef {
    receiver: SentReceiver = |sent| SentReceiver(sent.receiver),
    dedup_digest: uuid::Uuid = |sent| sent.dedup_digest,
} reads SentSignalRef {
    receiver: receiver.0,
    dedup_digest,
});

wire_union_rw!(SignalSendAnswer, "kind", {
    SignalSendAnswer::Accepted { signal_seq, delivery, buffered, sent } => "accepted" {
        signal_seq: Int8 = Decimal(*signal_seq),
        delivery: SignalDelivery = *delivery,
        buffered: Int<0, U32_HIGHEST> = Int(i64::from(*buffered)),
        sent: SentSignalRef = *sent,
    } => SignalSendAnswer::Accepted {
        signal_seq: signal_seq.0,
        delivery,
        buffered: u32_of(buffered),
        sent,
    },
    SignalSendAnswer::AlreadyApplied { signal_seq, delivery, buffered, sent } => "already_applied" {
        signal_seq: Int8 = Decimal(*signal_seq),
        delivery: SignalDelivery = *delivery,
        buffered: Option<Int<0, U32_HIGHEST>> = buffered.map(|count| Int(i64::from(count))),
        sent: SentSignalRef = *sent,
    } => SignalSendAnswer::AlreadyApplied {
        signal_seq: signal_seq.0,
        delivery,
        buffered: buffered.map(u32_of),
        sent,
    },
    SignalSendAnswer::Duplicate { signal_seq, sent } => "duplicate" {
        signal_seq: Int8 = Decimal(*signal_seq),
        sent: SentSignalRef = *sent,
    } => SignalSendAnswer::Duplicate {
        signal_seq: signal_seq.0,
        sent,
    },
});

wire_union_rw!(SignalOrStartAnswer, "kind", {
    SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id, signal_seq, delivery, buffered, limit, sent,
    } => "started_with_signal" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        signal_seq: Int8 = Decimal(*signal_seq),
        delivery: SignalDelivery = *delivery,
        buffered: Int<0, U32_HIGHEST> = Int(i64::from(*buffered)),
        limit: StartLimitDisposition = *limit,
        sent: SentSignalRef = *sent,
    } => SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id: run.uuid(),
        signal_seq: signal_seq.0,
        delivery,
        buffered: u32_of(buffered),
        limit,
        sent,
    },
    SignalOrStartAnswer::StartedByEarlierCopy {
        workflow_run_id, signal_seq, delivery, buffered, sent,
    } => "started_by_earlier_copy" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        signal_seq: Int8 = Decimal(*signal_seq),
        delivery: SignalDelivery = *delivery,
        buffered: Option<Int<0, U32_HIGHEST>> = buffered.map(|count| Int(i64::from(count))),
        sent: SentSignalRef = *sent,
    } => SignalOrStartAnswer::StartedByEarlierCopy {
        workflow_run_id: run.uuid(),
        signal_seq: signal_seq.0,
        delivery,
        buffered: buffered.map(u32_of),
        sent,
    },
    SignalOrStartAnswer::SignaledOpenRun { workflow_run_id, retention_class_id, signal } =>
        "signaled_open_run" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        retention_class_id: ClassId = Int(i64::from(*retention_class_id)),
        signal: SignalSendAnswer = *signal,
    } => SignalOrStartAnswer::SignaledOpenRun {
        workflow_run_id: run.uuid(),
        retention_class_id: int2_of(retention_class_id),
        signal,
    },
});
