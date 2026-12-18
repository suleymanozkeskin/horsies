//! The answers of the context calls on the wire, part one: statements, recorded
//! values, publishes, sends, starts, signals and replies. Each mirrors its core
//! answer type field for field; an enum is a tagged union with the tag `kind`.
//!
//! A plain value is a `UserJson` slot; a value in its stored form is a raw
//! slot next to its codec root.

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

use crate::core::defaults::ERROR_MESSAGE_MAXIMUM;
use crate::host::step_statements::{
    StepRow, StepStatementFailure, StepStatementOutcome, StepStatementRefusal,
    STEP_STATEMENT_ROWS_MAXIMUM,
};
use crate::operations::wire::context::members::{
    name_text_of, AbsenceWire, LongText, MessageText, NameText, RunEndKindWire, RunLocationWire,
    SentSignalWire, SignalDeliveryWire, StepOutcomeWire,
};
use crate::operations::wire::context::request_members::StepDatumWire;
use crate::operations::wire::context::scalars::{
    Count, EpochMicros, Int32, SlotNumber, Unsigned32,
};
use crate::operations::wire::context::{
    POSTGRES_NAME_BYTES_MAXIMUM, SQLSTATE_TEXT_BYTES, STEP_ROW_COLUMNS_MAXIMUM,
};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::scalars::{Decimal, Items, Text};
use crate::workflow_engine::durable::recorded_calls::{
    KeptUntil, RecordedLimit, RecordedReply, RecordedRunRefusal, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedSignalRefusal, RecordedStart,
    ReplayedRunState,
};
use crate::workflow_engine::signals::{SignalRefusal, SignalSendAnswer};

/// A name of PostgreSQL (a type name, a transaction control word).
pub type PostgresNameText = Text<POSTGRES_NAME_BYTES_MAXIMUM>;

context_record! {
    /// One row that a statement answered: its values in column order.
    pub struct RowWire {
        values: Items<StepDatumWire, STEP_ROW_COLUMNS_MAXIMUM>,
    }
}

impl From<StepRow> for RowWire {
    fn from(row: StepRow) -> Self {
        Self {
            values: Items(row.values.into_iter().map(Into::into).collect()),
        }
    }
}

context_union! {
    /// Why a statement failed on the database.
    pub enum StatementFailureWire, tag "kind" {
        ServerRefused = "server_refused" {
            sqlstate: Text<SQLSTATE_TEXT_BYTES>,
            message: MessageText,
        },
        NotSent = "not_sent" { message: MessageText },
        OutcomeUnknown = "outcome_unknown" { message: MessageText },
    }
}

impl From<StepStatementFailure> for StatementFailureWire {
    fn from(failure: StepStatementFailure) -> Self {
        match failure {
            StepStatementFailure::ServerRefused { sqlstate, message } => Self::ServerRefused {
                sqlstate: Text(sqlstate),
                message: Text(message),
            },
            StepStatementFailure::NotSent { message } => Self::NotSent {
                message: Text(message),
            },
            StepStatementFailure::OutcomeUnknown { message } => Self::OutcomeUnknown {
                message: Text(message),
            },
        }
    }
}

context_union! {
    /// Why the core did not run a statement or answer its rows.
    pub enum StatementRefusalWire, tag "kind" {
        NoOpenStep = "no_open_step" {},
        TransactionControl = "transaction_control" { word: PostgresNameText },
        AnswerTooLarge = "answer_too_large" { rows: Count },
        ColumnTypeNotSupported = "column_type_not_supported" {
            column: Count,
            type_name: PostgresNameText,
        },
    }
}

impl From<StepStatementRefusal> for StatementRefusalWire {
    fn from(refusal: StepStatementRefusal) -> Self {
        match refusal {
            StepStatementRefusal::NoOpenStep => Self::NoOpenStep {},
            StepStatementRefusal::TransactionControl { word } => Self::TransactionControl {
                word: Text(word.to_owned()),
            },
            StepStatementRefusal::AnswerTooLarge { rows } => {
                Self::AnswerTooLarge { rows: Count(rows) }
            }
            StepStatementRefusal::ColumnTypeNotSupported { column, type_name } => {
                Self::ColumnTypeNotSupported {
                    column: Count(column),
                    type_name: Text(type_name),
                }
            }
        }
    }
}

context_union! {
    /// What a statement of a database step answered.
    pub enum StatementOutcomeWire, tag "kind" {
        Rows = "rows" { rows: Items<RowWire, STEP_STATEMENT_ROWS_MAXIMUM> },
        Failed = "failed" { failure: StatementFailureWire },
        Refused = "refused" { refusal: StatementRefusalWire },
    }
}

impl From<StepStatementOutcome> for StatementOutcomeWire {
    fn from(outcome: StepStatementOutcome) -> Self {
        match outcome {
            StepStatementOutcome::Rows(rows) => Self::Rows {
                rows: Items(rows.into_iter().map(Into::into).collect()),
            },
            StepStatementOutcome::Failed(failure) => Self::Failed {
                failure: failure.into(),
            },
            StepStatementOutcome::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
        }
    }
}

context_union! {
    /// What `record_begin` answered: the value recorded in an earlier wake-up,
    /// or the number of the slot that the host ends with `record_finish`.
    pub enum RecordBegunWire, tag "kind" {
        Recorded = "recorded" { outcome: StepOutcomeWire },
        ComputeNow = "compute_now" { slot: SlotNumber },
    }
}

context_union! {
    /// Where a sent or started run stands with its run limit.
    pub enum RecordedLimitWire, tag "kind" {
        Unlimited = "unlimited" {},
        HoldsPlace = "holds_place" { run_limit_id: Int32 },
        WaitingForPlace = "waiting_for_place" { run_limit_id: Int32, wait_seq: LongText },
        ArrivesWhenDue = "arrives_when_due" {
            run_limit_id: Int32,
            arrives_at_micros: EpochMicros,
        },
    }
}

impl From<RecordedLimit> for RecordedLimitWire {
    fn from(limit: RecordedLimit) -> Self {
        match limit {
            RecordedLimit::Unlimited => Self::Unlimited {},
            RecordedLimit::HoldsPlace { run_limit_id } => Self::HoldsPlace {
                run_limit_id: Int32(run_limit_id),
            },
            RecordedLimit::WaitingForPlace {
                run_limit_id,
                wait_seq,
            } => Self::WaitingForPlace {
                run_limit_id: Int32(run_limit_id),
                wait_seq: Decimal(wait_seq),
            },
            RecordedLimit::ArrivesWhenDue {
                run_limit_id,
                arrives_at_micros,
            } => Self::ArrivesWhenDue {
                run_limit_id: Int32(run_limit_id),
                arrives_at_micros: EpochMicros(arrives_at_micros),
            },
        }
    }
}

context_union! {
    /// How long the key of an ended run stays.
    pub enum KeptUntilWire, tag "kind" {
        Forever = "forever" {},
        Until = "until" { at_micros: EpochMicros },
    }
}

context_union! {
    /// The run that a key replayed: open, or ended with how long its key stays.
    pub enum ReplayedRunWire, tag "kind" {
        Open = "open" {},
        Ended = "ended" { end_kind: RunEndKindWire, kept: KeptUntilWire },
    }
}

impl From<ReplayedRunState> for ReplayedRunWire {
    fn from(state: ReplayedRunState) -> Self {
        match state {
            ReplayedRunState::Open => Self::Open {},
            ReplayedRunState::Ended { end_kind, kept } => Self::Ended {
                end_kind: end_kind.into(),
                kept: match kept {
                    KeptUntil::Forever => KeptUntilWire::Forever {},
                    KeptUntil::Until { at_micros } => KeptUntilWire::Until {
                        at_micros: EpochMicros(at_micros),
                    },
                },
            },
        }
    }
}

context_union! {
    /// A recorded refusal of a send or a start.
    pub enum RunRefusalWire, tag "kind" {
        KeyConflict = "key_conflict" {
            key_digest: Uuid,
            existing_run_id: Uuid,
            existing: ReplayedRunWire,
        },
        RunLimitFull = "run_limit_full" {
            run_limit_id: Int32,
            limit_name: NameText,
            max_open: Int32,
            limit_key_digest: Uuid,
        },
        InputRefused = "input_refused" { cause: Text<ERROR_MESSAGE_MAXIMUM> },
    }
}

/// What the encoding of a recorded run refusal knows of its run limit: the
/// capacity that the call read when the answer is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunLimitCapacity {
    /// The refusal names no run limit: the answer has no capacity to read.
    NoLimitNamed,
    /// The current `max_open` of the limit that the refusal names.
    MaxOpen(i32),
}

impl RunLimitCapacity {
    /// The capacity to read for `refusal`: the id of its run limit, when it
    /// names one. Pure.
    pub(crate) const fn limit_to_read(refusal: &RecordedRunRefusal) -> Option<i32> {
        match refusal {
            RecordedRunRefusal::RunLimitFull { run_limit_id, .. } => Some(*run_limit_id),
            RecordedRunRefusal::KeyConflict { .. } | RecordedRunRefusal::InputRefused { .. } => {
                None
            }
        }
    }
}

impl RunRefusalWire {
    /// Encodes a recorded refusal. A `RunLimitFull` with no capacity read
    /// raises the defect `RefusalFactsNotRead`.
    pub(crate) fn of(refusal: RecordedRunRefusal, capacity: RunLimitCapacity) -> Self {
        match (refusal, capacity) {
            (
                RecordedRunRefusal::RunLimitFull {
                    run_limit_id,
                    limit_name,
                    limit_key_digest,
                },
                RunLimitCapacity::MaxOpen(max_open),
            ) => Self::RunLimitFull {
                run_limit_id: Int32(run_limit_id),
                limit_name: Text(limit_name),
                max_open: Int32(max_open),
                limit_key_digest,
            },
            (RecordedRunRefusal::RunLimitFull { .. }, RunLimitCapacity::NoLimitNamed) => {
                crate::refusal::HorsiesDefect {
                    subject: crate::refusal::DefectSubject::Component(
                        crate::refusal::CoreComponent::Conversion,
                    ),
                    cause: crate::refusal::DefectCause::ContractBroken {
                        what: crate::refusal::ContractDefect::RefusalFactsNotRead,
                    },
                }
                .raise()
            }
            (
                RecordedRunRefusal::KeyConflict {
                    key_digest,
                    existing_run_id,
                    existing,
                },
                RunLimitCapacity::NoLimitNamed | RunLimitCapacity::MaxOpen(_),
            ) => Self::KeyConflict {
                key_digest,
                existing_run_id,
                existing: existing.into(),
            },
            (
                RecordedRunRefusal::InputRefused { cause },
                RunLimitCapacity::NoLimitNamed | RunLimitCapacity::MaxOpen(_),
            ) => Self::InputRefused { cause: Text(cause) },
        }
    }
}

context_union! {
    /// The recorded answer of a send.
    pub enum RecordedSendWire, tag "kind" {
        Sent = "sent" { task_run_id: Uuid, limit: RecordedLimitWire },
        KeyReplayed = "key_replayed" { task_run_id: Uuid, run: ReplayedRunWire },
        Refused = "refused" { refusal: RunRefusalWire },
    }
}

impl RecordedSendWire {
    pub(crate) fn of(send: RecordedSend, capacity: RunLimitCapacity) -> Self {
        match send {
            RecordedSend::Sent { task_run_id, limit } => Self::Sent {
                task_run_id,
                limit: limit.into(),
            },
            RecordedSend::KeyReplayed { task_run_id, run } => Self::KeyReplayed {
                task_run_id,
                run: run.into(),
            },
            RecordedSend::Refused(refusal) => Self::Refused {
                refusal: RunRefusalWire::of(refusal, capacity),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a start.
    pub enum RecordedStartWire, tag "kind" {
        Started = "started" { workflow_run_id: Uuid, limit: RecordedLimitWire },
        KeyReplayed = "key_replayed" { workflow_run_id: Uuid, run: ReplayedRunWire },
        Refused = "refused" { refusal: RunRefusalWire },
    }
}

impl RecordedStartWire {
    pub(crate) fn of(start: RecordedStart, capacity: RunLimitCapacity) -> Self {
        match start {
            RecordedStart::Started {
                workflow_run_id,
                limit,
            } => Self::Started {
                workflow_run_id,
                limit: limit.into(),
            },
            RecordedStart::KeyReplayed {
                workflow_run_id,
                run,
            } => Self::KeyReplayed {
                workflow_run_id,
                run: run.into(),
            },
            RecordedStart::Refused(refusal) => Self::Refused {
                refusal: RunRefusalWire::of(refusal, capacity),
            },
        }
    }
}

context_union! {
    /// The answer of a signal that the target took.
    pub enum SignalAnswerWire, tag "kind" {
        Accepted = "accepted" {
            signal_seq: LongText,
            delivery: SignalDeliveryWire,
            buffered: Unsigned32,
        },
        AlreadyApplied = "already_applied" {
            signal_seq: LongText,
            delivery: SignalDeliveryWire,
            buffered: Option<Unsigned32>,
        },
        Duplicate = "duplicate" { signal_seq: LongText },
    }
}

impl From<SignalSendAnswer> for SignalAnswerWire {
    fn from(answer: SignalSendAnswer) -> Self {
        match answer {
            SignalSendAnswer::Accepted {
                signal_seq,
                delivery,
                buffered,
                ..
            } => Self::Accepted {
                signal_seq: Decimal(signal_seq),
                delivery: delivery.into(),
                buffered: Unsigned32(buffered),
            },
            SignalSendAnswer::AlreadyApplied {
                signal_seq,
                delivery,
                buffered,
                ..
            } => Self::AlreadyApplied {
                signal_seq: Decimal(signal_seq),
                delivery: delivery.into(),
                buffered: buffered.map(Unsigned32),
            },
            SignalSendAnswer::Duplicate { signal_seq, .. } => Self::Duplicate {
                signal_seq: Decimal(signal_seq),
            },
        }
    }
}

context_union! {
    /// Why the target refused a signal.
    pub enum SignalRefusalWire, tag "kind" {
        RunEnding = "run_ending" {},
        RunEnded = "run_ended" { end: RunEndKindWire, ended_at: DateTime<Utc> },
        RunOfAnotherDefinition = "run_of_another_definition" { found: NameText },
        NotDeclared = "not_declared" {},
        BufferFull = "buffer_full" { buffer_limit: Unsigned32 },
        DedupKeyConflict = "dedup_key_conflict" { first_sent_at: DateTime<Utc> },
        PayloadOverLimit = "payload_over_limit" { stored_bytes: Count, limit_bytes: Count },
    }
}

impl From<SignalRefusal> for SignalRefusalWire {
    fn from(refusal: SignalRefusal) -> Self {
        match refusal {
            SignalRefusal::RunEnding => Self::RunEnding {},
            SignalRefusal::RunEnded { end, ended_at } => Self::RunEnded {
                end: end.into(),
                ended_at,
            },
            SignalRefusal::RunOfAnotherDefinition { found } => Self::RunOfAnotherDefinition {
                found: name_text_of(&found),
            },
            SignalRefusal::NotDeclared => Self::NotDeclared {},
            SignalRefusal::BufferFull { buffer_limit } => Self::BufferFull {
                buffer_limit: Unsigned32(buffer_limit),
            },
            SignalRefusal::DedupKeyConflict { first_sent_at } => {
                Self::DedupKeyConflict { first_sent_at }
            }
            SignalRefusal::PayloadOverLimit {
                stored_bytes,
                limit_bytes,
            } => Self::PayloadOverLimit {
                stored_bytes: Count(stored_bytes),
                limit_bytes: Count(limit_bytes),
            },
        }
    }
}

context_union! {
    /// A recorded refusal of a signal: the target refused it, or is absent.
    pub enum RecordedSignalRefusalWire, tag "kind" {
        Signal = "signal" { refusal: SignalRefusalWire },
        Absent = "absent" { reason: AbsenceWire },
    }
}

impl From<RecordedSignalRefusal> for RecordedSignalRefusalWire {
    fn from(refusal: RecordedSignalRefusal) -> Self {
        match refusal {
            RecordedSignalRefusal::Signal(refusal) => Self::Signal {
                refusal: refusal.into(),
            },
            RecordedSignalRefusal::Absent(reason) => Self::Absent {
                reason: reason.into(),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a signal.
    pub enum RecordedSignalWire, tag "kind" {
        Accepted = "accepted" { answer: SignalAnswerWire, sent: SentSignalWire },
        Refused = "refused" { refusal: RecordedSignalRefusalWire },
    }
}

impl RecordedSignalWire {
    /// Encodes a recorded signal answer, replacing the receiver's internal
    /// retention class id with its resolved [`RetentionWire`].
    pub fn from_with_retention(signal: RecordedSignal, retention: RetentionWire) -> Self {
        match signal {
            RecordedSignal::Accepted { answer, sent } => Self::Accepted {
                answer: answer.into(),
                sent: SentSignalWire {
                    receiver: RunLocationWire {
                        workflow_run_id: sent.receiver.workflow_run_id,
                        retention,
                    },
                    dedup_digest: sent.dedup_digest,
                },
            },
            RecordedSignal::Refused(refusal) => Self::Refused {
                refusal: refusal.into(),
            },
        }
    }
}

context_union! {
    /// A recorded refusal of a signal-or-start.
    pub enum SignalOrStartRefusalWire, tag "kind" {
        KeyRunEnding = "key_run_ending" { workflow_run_id: Uuid },
        KeyRunEndedInsideWindow = "key_run_ended_inside_window" {
            workflow_run_id: Uuid,
            window_ends_at: Option<DateTime<Utc>>,
        },
        Signal = "signal" { refusal: SignalRefusalWire },
        Start = "start" { refusal: RunRefusalWire },
    }
}

impl SignalOrStartRefusalWire {
    pub(crate) fn of(refusal: RecordedSignalOrStartRefusal, capacity: RunLimitCapacity) -> Self {
        match refusal {
            RecordedSignalOrStartRefusal::KeyRunEnding { workflow_run_id } => {
                Self::KeyRunEnding { workflow_run_id }
            }
            RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id,
                window_ends_at,
            } => Self::KeyRunEndedInsideWindow {
                workflow_run_id,
                window_ends_at,
            },
            RecordedSignalOrStartRefusal::Signal(refusal) => Self::Signal {
                refusal: refusal.into(),
            },
            RecordedSignalOrStartRefusal::Start(refusal) => Self::Start {
                refusal: RunRefusalWire::of(refusal, capacity),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a signal-or-start.
    pub enum RecordedSignalOrStartWire, tag "kind" {
        StartedWithSignal = "started_with_signal" {
            workflow_run_id: Uuid,
            signal_seq: LongText,
            delivery: SignalDeliveryWire,
            buffered: Unsigned32,
            limit: RecordedLimitWire,
            sent: SentSignalWire,
        },
        SignaledOpenRun = "signaled_open_run" {
            workflow_run_id: Uuid,
            answer: SignalAnswerWire,
            sent: SentSignalWire,
        },
        Refused = "refused" { refusal: SignalOrStartRefusalWire },
    }
}

impl RecordedSignalOrStartWire {
    /// Encodes a recorded signal-or-start answer, replacing the receiver's
    /// internal retention class id with its resolved [`RetentionWire`].
    pub(crate) fn from_with_retention(
        answer: RecordedSignalOrStart,
        retention: RetentionWire,
        capacity: RunLimitCapacity,
    ) -> Self {
        match answer {
            RecordedSignalOrStart::StartedWithSignal {
                workflow_run_id,
                signal_seq,
                delivery,
                buffered,
                limit,
                sent,
            } => Self::StartedWithSignal {
                workflow_run_id,
                signal_seq: Decimal(signal_seq),
                delivery: delivery.into(),
                buffered: Unsigned32(buffered),
                limit: limit.into(),
                sent: SentSignalWire {
                    receiver: RunLocationWire {
                        workflow_run_id: sent.receiver.workflow_run_id,
                        retention,
                    },
                    dedup_digest: sent.dedup_digest,
                },
            },
            RecordedSignalOrStart::SignaledOpenRun {
                workflow_run_id,
                answer,
                sent,
            } => Self::SignaledOpenRun {
                workflow_run_id,
                answer: answer.into(),
                sent: SentSignalWire {
                    receiver: RunLocationWire {
                        workflow_run_id: sent.receiver.workflow_run_id,
                        retention,
                    },
                    dedup_digest: sent.dedup_digest,
                },
            },
            RecordedSignalOrStart::Refused(refusal) => Self::Refused {
                refusal: SignalOrStartRefusalWire::of(refusal, capacity),
            },
        }
    }
}

context_union! {
    /// The recorded answer of a reply.
    pub enum RecordedReplyWire, tag "kind" {
        Replied = "replied" {},
        AlreadyReplied = "already_replied" { replied_at_micros: EpochMicros },
    }
}

impl From<RecordedReply> for RecordedReplyWire {
    fn from(reply: RecordedReply) -> Self {
        match reply {
            RecordedReply::Replied => Self::Replied {},
            RecordedReply::AlreadyReplied { replied_at_micros } => Self::AlreadyReplied {
                replied_at_micros: EpochMicros(replied_at_micros),
            },
        }
    }
}
