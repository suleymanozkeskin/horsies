//! Held workflow starts of a caller's transaction on the horsies database: a
//! start (caller command kind 1) and a start batch (kind 6).
//!
//! A start takes the root start id lock and a key row that other writers can
//! name, so it never runs in the caller's transaction: the call inserts one
//! held `horsies_caller_commands` row (state 1, the typed payload) and a
//! doorbell notice for the relay, after it admits the id ranges of its new run
//! ids (the shared range lock that a close tries and never waits for). The
//! relay applies the row after the caller's commit, in one engine transaction
//! (a batch all or none), and stores the answer that `call_answer` reads.
//!
//! This module holds the payload and answer forms of kinds 1 and 6 and the
//! held write. It does not commit: the caller owns the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::{
    format_range_ids_csv, read_opt_i16_detail, read_opt_timestamp_detail, read_u32_detail,
    read_u8_detail, read_uuid_detail, write_opt_i16, write_opt_timestamp, AppliedCommandOutcome,
    CallAnswerOutcome, CallerCommandAnswerCode, CallerCommandKind, DeferredCallRecord,
    DeferredCallStorage, OutboxError, WorkflowBatchAppliedItem, ANSWER_DETAIL_VERSION,
    CALLER_COMMAND_PAYLOAD_MAXIMUM, COMMAND_PAYLOAD_VERSION, HELD_CALLER_COMMAND_INSERT,
    MAX_INLINE_BATCH_ANSWER_ITEMS,
};
use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::RetentionFamily;
use crate::broker::repeat::{
    read_prepared_workflow_start, write_prepared_workflow_start, BinaryReader, TextFormKind,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, COMMAND_ANSWER_DETAIL_MAXIMUM, MAX_CLIENT_CLOCK_SKEW_SECS,
    RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD, STORED_VALUE_MAXIMUM,
};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use crate::workflow_engine::start_statement::{
    StartWorkflowBatchAnswer, StartWorkflowError, StartWorkflowItemOutcome,
};

pub(super) const ANSWER_TAG_WORKFLOW_STARTED: u8 = 6;
pub(super) const ANSWER_TAG_WORKFLOW_KEY_REPLAYED: u8 = 7;
pub(super) const ANSWER_TAG_WORKFLOW_BATCH_APPLIED: u8 = 8;

/// The retention class of one new run, as the held start reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartClass {
    /// A workflow class with period ranges: the run id needs its open range.
    Period,
    /// A workflow class kept forever: one leaf, no range.
    Forever,
    /// No class, or a class of another family.
    NotAWorkflowClass,
}

impl StartClass {
    /// From `family` (2 workflow) and `kind` (1 period, 2 forever) of
    /// `horsies_retention_classes`; the codes stop here.
    fn of_row(family: Option<i16>, kind: Option<i16>) -> Self {
        let workflow = family == Some(RetentionFamily::Workflow.as_i16());
        match (workflow, kind) {
            (true, Some(1)) => Self::Period,
            (true, Some(2)) => Self::Forever,
            (true | false, _) => Self::NotAWorkflowClass,
        }
    }
}

static READ_CLOCK_AND_LIMIT: TypedStatement = TypedStatement::new(
    "outbox_held_start_read_clock",
    "SELECT horsies_now() AS db_now, cs.stored_value_limit \
     FROM (SELECT 1) AS _probe LEFT JOIN horsies_cluster_settings cs ON true",
    &[],
);

static RESOLVE_WORKFLOW_RANGES: TypedStatement = TypedStatement::new(
    "outbox_held_start_resolve_ranges",
    "SELECT u.item_index, c.family, c.kind, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN horsies_retention_classes c ON c.retention_class_id = u.retention_class_id \
     LEFT JOIN horsies_partition_ranges p \
       ON p.retention_class_id = u.retention_class_id \
      AND p.lower_id <= u.workflow_run_id \
      AND p.upper_id > u.workflow_run_id \
     ORDER BY u.item_index",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// The held workflow call kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldWorkflowKind {
    Start,
    StartBatch,
}

impl HeldWorkflowKind {
    pub(crate) const fn command_kind(self) -> CallerCommandKind {
        match self {
            Self::Start => CallerCommandKind::WorkflowStart,
            Self::StartBatch => CallerCommandKind::WorkflowStartBatch,
        }
    }
}

/// A decoded held workflow command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeldWorkflowCommand {
    Start(Box<PreparedWorkflowStart>),
    StartBatch(PreparedWorkflowStartBatch),
}

impl HeldWorkflowCommand {
    /// The starts of the command, in item order.
    pub(crate) fn items(&self) -> &[PreparedWorkflowStart] {
        match self {
            Self::Start(item) => std::slice::from_ref(item.as_ref()),
            Self::StartBatch(batch) => &batch.items,
        }
    }
}

/// A held workflow call: the deferred call record that `call_answer` reads
/// later, and the caller's transaction id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldWorkflowCall {
    pub call: DeferredCallRecord,
    pub caller_transaction: CallerTransactionId,
}

// ---------------------------------------------------------------------------
// The payload
// ---------------------------------------------------------------------------

/// The payload header: the payload version, then the command kind code (1 or
/// 6) as one byte, as the task payloads of the outbox write it.
fn payload_header(kind: HeldWorkflowKind) -> Vec<u8> {
    let [_, kind_byte] = kind.command_kind().to_db_code().to_be_bytes();
    vec![COMMAND_PAYLOAD_VERSION, kind_byte]
}

fn payload_over(bytes: usize) -> OutboxError {
    OutboxError::PayloadOverMaximum {
        actual_bytes: bytes,
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    }
}

/// The payload of a held start (kind 1).
pub(crate) fn encode_start_payload(item: &PreparedWorkflowStart) -> Result<Vec<u8>, OutboxError> {
    let mut buf = payload_header(HeldWorkflowKind::Start);
    write_prepared_workflow_start(&mut buf, item).map_err(|_| payload_over(item.stored_bytes()))?;
    bounded_payload(buf)
}

/// The payload of a held start batch (kind 6): every item in one row.
pub(crate) fn encode_start_batch_payload(
    batch: &PreparedWorkflowStartBatch,
) -> Result<Vec<u8>, OutboxError> {
    let count = batch_count(batch.items.len())?;
    let mut buf = payload_header(HeldWorkflowKind::StartBatch);
    buf.extend_from_slice(&count.to_be_bytes());
    for item in &batch.items {
        write_prepared_workflow_start(&mut buf, item)
            .map_err(|_| payload_over(batch.total_stored_bytes))?;
    }
    bounded_payload(buf)
}

fn batch_count(items: usize) -> Result<u32, OutboxError> {
    let refused = match items {
        0 => WorkflowStartValidationError::BatchEmpty,
        count if count > BATCH_ITEM_MAXIMUM => WorkflowStartValidationError::BatchOverMaximum {
            count,
            maximum: BATCH_ITEM_MAXIMUM,
        },
        count => return u32::try_from(count).map_err(|_| payload_over(count)),
    };
    Err(StartWorkflowError::Validation(refused).into())
}

fn bounded_payload(buf: Vec<u8>) -> Result<Vec<u8>, OutboxError> {
    if buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(payload_over(buf.len()));
    }
    Ok(buf)
}

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

/// Decodes the payload of a held workflow command of `kind`.
pub(crate) fn decode_held_workflow_payload(
    kind: HeldWorkflowKind,
    bytes: &[u8],
) -> Result<HeldWorkflowCommand, OutboxError> {
    let header = payload_header(kind);
    let body = bytes
        .strip_prefix(header.as_slice())
        .ok_or_else(|| malformed("held workflow payload header does not match its kind"))?;
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let command = match kind {
        HeldWorkflowKind::Start => HeldWorkflowCommand::Start(Box::new(
            read_prepared_workflow_start(&mut reader)
                .map_err(|_| malformed("invalid workflow start in held start payload"))?,
        )),
        HeldWorkflowKind::StartBatch => {
            HeldWorkflowCommand::StartBatch(read_start_batch(&mut reader)?)
        }
    };
    reader
        .finish()
        .map_err(|_| malformed("trailing bytes in held workflow payload"))?;
    Ok(command)
}

fn read_start_batch(
    reader: &mut BinaryReader<'_>,
) -> Result<PreparedWorkflowStartBatch, OutboxError> {
    let count = reader
        .read_u32()
        .map_err(|_| malformed("truncated start batch item count"))?;
    let count = usize::try_from(count).map_err(|_| malformed("start batch count overflow"))?;
    if count == 0 || count > BATCH_ITEM_MAXIMUM {
        return Err(malformed("start batch item count out of range"));
    }
    let mut items = Vec::with_capacity(count);
    let mut total_stored_bytes: usize = 0;
    for _ in 0..count {
        let item = read_prepared_workflow_start(reader)
            .map_err(|_| malformed("invalid item in held start batch payload"))?;
        total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
        items.push(item);
    }
    Ok(PreparedWorkflowStartBatch {
        items,
        total_stored_bytes,
    })
}

// ---------------------------------------------------------------------------
// The answer
// ---------------------------------------------------------------------------

/// The stored answer of an applied held workflow command.
pub(crate) fn encode_workflow_applied_answer(
    kind: HeldWorkflowKind,
    answer: &StartWorkflowBatchAnswer,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = vec![ANSWER_DETAIL_VERSION];
    let code = match kind {
        HeldWorkflowKind::Start => match answer.items.first() {
            Some(StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            }) => {
                buf.push(ANSWER_TAG_WORKFLOW_STARTED);
                buf.extend_from_slice(workflow_run_id.as_bytes());
                CallerCommandAnswerCode::Applied
            }
            Some(StartWorkflowItemOutcome::Replayed {
                workflow_run_id,
                end_kind,
                kept_until,
            }) => {
                buf.push(ANSWER_TAG_WORKFLOW_KEY_REPLAYED);
                buf.extend_from_slice(workflow_run_id.as_bytes());
                write_opt_i16(&mut buf, *end_kind);
                write_opt_timestamp(&mut buf, *kept_until);
                CallerCommandAnswerCode::KeyReplayed
            }
            None => {
                return Err(OutboxError::CorruptCommandRecord {
                    reason: "a held start produced no outcome".to_owned(),
                })
            }
        },
        HeldWorkflowKind::StartBatch => {
            write_batch_answer(&mut buf, &answer.items)?;
            CallerCommandAnswerCode::Applied
        }
    };
    if buf.len() > COMMAND_ANSWER_DETAIL_MAXIMUM {
        return Err(OutboxError::AnswerDetailOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: COMMAND_ANSWER_DETAIL_MAXIMUM,
        });
    }
    Ok((code, buf))
}

fn write_batch_answer(
    buf: &mut Vec<u8>,
    items: &[StartWorkflowItemOutcome],
) -> Result<(), OutboxError> {
    let item_count = batch_count(items.len())?;
    let replayed = items
        .iter()
        .filter(|item| match item {
            StartWorkflowItemOutcome::Replayed { .. } => true,
            StartWorkflowItemOutcome::Started { .. } => false,
        })
        .count();
    let replayed = u32::try_from(replayed).map_err(|_| payload_over(replayed))?;
    buf.push(ANSWER_TAG_WORKFLOW_BATCH_APPLIED);
    buf.extend_from_slice(&item_count.to_be_bytes());
    buf.extend_from_slice(&(item_count - replayed).to_be_bytes());
    buf.extend_from_slice(&replayed.to_be_bytes());
    if items.len() > MAX_INLINE_BATCH_ANSWER_ITEMS {
        buf.push(0);
        return Ok(());
    }
    buf.push(1);
    for item in items {
        let (flag, run_id) = match item {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => (0_u8, workflow_run_id),
            StartWorkflowItemOutcome::Replayed {
                workflow_run_id, ..
            } => (1_u8, workflow_run_id),
        };
        buf.push(flag);
        buf.extend_from_slice(run_id.as_bytes());
    }
    Ok(())
}

/// Reads the answer of a held start (`ANSWER_TAG_WORKFLOW_STARTED`).
pub(super) fn read_workflow_started(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: read_uuid_detail(reader)?,
        },
    ))
}

/// Reads the answer of a held start that replayed its key's run.
pub(super) fn read_workflow_key_replayed(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowKeyReplayed {
            workflow_run_id: read_uuid_detail(reader)?,
            end_kind: read_opt_i16_detail(reader)?,
            kept_until: read_opt_timestamp_detail(reader)?,
        },
    ))
}

/// Reads the answer of a held start batch.
pub(super) fn read_workflow_batch_applied(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let item_count = read_u32_detail(reader)?;
    let started_count = read_u32_detail(reader)?;
    let replayed_count = read_u32_detail(reader)?;
    let items = match read_u8_detail(reader)? {
        0 => None,
        1 => Some(read_batch_items(reader, item_count)?),
        other => {
            return Err(OutboxError::CorruptCommandRecord {
                reason: format!("invalid has_items flag {other}"),
            })
        }
    };
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::WorkflowBatchApplied {
            item_count,
            started_count,
            replayed_count,
            items,
        },
    ))
}

fn read_batch_items(
    reader: &mut BinaryReader<'_>,
    item_count: u32,
) -> Result<Vec<WorkflowBatchAppliedItem>, OutboxError> {
    let count = usize::try_from(item_count).unwrap_or(usize::MAX);
    if count > MAX_INLINE_BATCH_ANSWER_ITEMS {
        return Err(OutboxError::CorruptCommandRecord {
            reason: "inline start batch answer item count exceeds bound".to_owned(),
        });
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let replayed = match read_u8_detail(reader)? {
            0 => false,
            1 => true,
            other => {
                return Err(OutboxError::CorruptCommandRecord {
                    reason: format!("invalid replayed flag {other}"),
                })
            }
        };
        items.push(WorkflowBatchAppliedItem {
            workflow_run_id: read_uuid_detail(reader)?,
            replayed,
        });
    }
    Ok(items)
}

// ---------------------------------------------------------------------------
// The held write
// ---------------------------------------------------------------------------

/// Holds one start in the caller's open transaction on the horsies database
/// (caller command kind 1; its command id is the new run's id).
pub(crate) async fn start_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    item: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let payload = encode_start_payload(item)?;
    let held = HeldWrite {
        command_id: item.workflow_run_id,
        kind: HeldWorkflowKind::Start,
        items: std::slice::from_ref(item),
        payload: &payload,
    };
    hold_workflow_command(tx, log, app_database, &held, deadline).await
}

/// Holds a start batch of `1..=BATCH_ITEM_MAXIMUM` items in the caller's open
/// transaction as one row of kind 6 (the relay applies it all or none). The
/// command id is `explicit_command_id`, else the first item's run id.
pub(crate) async fn start_batch_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    batch: &PreparedWorkflowStartBatch,
    explicit_command_id: Option<Uuid>,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let payload = encode_start_batch_payload(batch)?;
    let first = batch.items.first().map(|item| item.workflow_run_id);
    let Some(command_id) = explicit_command_id.or(first) else {
        return Err(
            StartWorkflowError::Validation(WorkflowStartValidationError::BatchEmpty).into(),
        );
    };
    let held = HeldWrite {
        command_id,
        kind: HeldWorkflowKind::StartBatch,
        items: &batch.items,
        payload: &payload,
    };
    hold_workflow_command(tx, log, app_database, &held, deadline).await
}

/// One held workflow command to write.
struct HeldWrite<'a> {
    command_id: Uuid,
    kind: HeldWorkflowKind,
    items: &'a [PreparedWorkflowStart],
    payload: &'a [u8],
}

async fn hold_workflow_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    held: &HeldWrite<'_>,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    if !is_client_uuid7(held.command_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: held.command_id,
        });
    }
    check_items_at_clock(tx, log, held.items, deadline).await?;
    let ranges = resolve_period_ranges(tx, log, held.items, deadline).await?;
    let caller_transaction = insert_held_row(tx, log, held, &ranges, deadline).await?;
    Ok(HeldWorkflowCall {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            kind: held.kind.command_kind(),
            command_id: held.command_id,
            run_entries: held
                .items
                .iter()
                .map(|item| (item.workflow_run_id, item.retention_class_id))
                .collect(),
        },
        caller_transaction,
    })
}

/// The stored value limit and the client clock skew bound, at the database clock.
async fn check_items_at_clock(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<(), OutboxError> {
    let rows = query_in(tx, log, &READ_CLOCK_AND_LIMIT.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &READ_CLOCK_AND_LIMIT).map_err(BrokerError::from)?;
    let db_now: DateTime<Utc> =
        column(&row, &READ_CLOCK_AND_LIMIT, "db_now").map_err(BrokerError::from)?;
    let limit: Option<i64> =
        column(&row, &READ_CLOCK_AND_LIMIT, "stored_value_limit").map_err(BrokerError::from)?;
    let Some(limit) = limit else {
        return Err(StartWorkflowError::ClusterSettingsNotRegistered.into());
    };
    let maximum = usize::try_from(STORED_VALUE_MAXIMUM).unwrap_or(usize::MAX);
    let limit_bytes = usize::try_from(limit).unwrap_or(maximum).min(maximum);
    let mut total_bytes: usize = 0;
    for (item_index, item) in items.iter().enumerate() {
        check_item(item_index, item, limit_bytes, db_now)?;
        total_bytes = total_bytes.saturating_add(item.stored_bytes());
        if total_bytes > limit_bytes {
            return Err(StartWorkflowError::BatchTooLarge {
                total_bytes,
                limit_bytes,
            }
            .into());
        }
    }
    Ok(())
}

fn check_item(
    item_index: usize,
    item: &PreparedWorkflowStart,
    limit_bytes: usize,
    db_now: DateTime<Utc>,
) -> Result<(), OutboxError> {
    if item.encoded_input.len() > limit_bytes {
        return Err(StartWorkflowError::ValueOverRegisteredLimit {
            item_index,
            actual_bytes: item.encoded_input.len(),
            limit_bytes,
        }
        .into());
    }
    let Some(id_time) = uuid7_birth_at(item.workflow_run_id) else {
        return Err(StartWorkflowError::Validation(
            WorkflowStartValidationError::InvalidWorkflowRunId {
                id: item.workflow_run_id,
            },
        )
        .into());
    };
    let skew = ChronoDuration::seconds(i64::try_from(MAX_CLIENT_CLOCK_SKEW_SECS).unwrap_or(300));
    if (id_time - db_now).abs() > skew {
        return Err(StartWorkflowError::ClientClockSkewTooLarge {
            item_index,
            workflow_run_id: item.workflow_run_id,
            id_time,
            db_now,
        }
        .into());
    }
    Ok(())
}

/// The period ranges of the new run ids (sorted, distinct); a class that is
/// not a workflow class, or a run id with no range, refuses the call.
async fn resolve_period_ranges(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<BTreeSet<i32>, OutboxError> {
    let indexes: Vec<i32> = (0..items.len())
        .map(|index| i32::try_from(index).unwrap_or(i32::MAX))
        .collect();
    let classes: Vec<i16> = items.iter().map(|item| item.retention_class_id).collect();
    let ids: Vec<Uuid> = items.iter().map(|item| item.workflow_run_id).collect();
    let statement = RESOLVE_WORKFLOW_RANGES
        .bind()
        .value(&indexes)
        .value(&classes)
        .value(&ids)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let mut ranges = BTreeSet::new();
    for (item_index, row) in rows.iter().enumerate() {
        let family: Option<i16> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "family").map_err(BrokerError::from)?;
        let class_kind: Option<i16> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "kind").map_err(BrokerError::from)?;
        let range_id: Option<i32> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "range_id").map_err(BrokerError::from)?;
        let retention_class_id = classes[item_index];
        match (StartClass::of_row(family, class_kind), range_id) {
            (StartClass::Period, Some(range)) => {
                let _new = ranges.insert(range);
            }
            (StartClass::Period, None) => {
                return Err(StartWorkflowError::IdRangeNotOpen {
                    item_index,
                    retention_class_id,
                    range_id: None,
                }
                .into())
            }
            (StartClass::Forever, _) => {}
            (StartClass::NotAWorkflowClass, _) => {
                return Err(StartWorkflowError::RetentionClassNotRegistered {
                    item_index,
                    retention_class_id,
                }
                .into())
            }
        }
    }
    Ok(ranges)
}

/// Admits the ranges (shared range locks), inserts the held row in state 1
/// and owes the relay its doorbell notice, in one statement.
async fn insert_held_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    held: &HeldWrite<'_>,
    ranges: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<CallerTransactionId, OutboxError> {
    let range_ids: Vec<i32> = ranges.iter().copied().collect();
    let range_csv = format_range_ids_csv(&range_ids);
    let kind_code = held.kind.command_kind().to_db_code();
    let statement = HELD_CALLER_COMMAND_INSERT
        .bind()
        .value(&held.command_id)
        .value(&kind_code)
        .value(&held.payload)
        .value(&range_csv)
        .value(&RELAY_NOTICE_CHANNEL)
        .value(&RELAY_NOTICE_PAYLOAD)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &HELD_CALLER_COMMAND_INSERT).map_err(BrokerError::from)?;
    let inserted: Option<Uuid> =
        column(&row, &HELD_CALLER_COMMAND_INSERT, "command_id").map_err(BrokerError::from)?;
    let not_open: Option<String> =
        column(&row, &HELD_CALLER_COMMAND_INSERT, "not_open_ranges").map_err(BrokerError::from)?;
    let caller_xid: i64 = column(&row, &HELD_CALLER_COMMAND_INSERT, "caller_transaction")
        .map_err(BrokerError::from)?;
    if inserted.is_some() {
        return Ok(CallerTransactionId::from_i64(caller_xid));
    }
    let not_open = parse_range_ids(not_open.as_deref().unwrap_or(""))?;
    Err(range_not_open(held.items, &not_open))
}

/// The range ids of the admission's "not open" list.
fn parse_range_ids(csv: &str) -> Result<Vec<i32>, OutboxError> {
    csv.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse::<i32>()
                .map_err(|err| OutboxError::CorruptCommandRecord {
                    reason: format!("range admission listed {part:?}: {err}"),
                })
        })
        .collect()
}

/// The refusal of a held start whose range closed before the admission.
fn range_not_open(items: &[PreparedWorkflowStart], not_open: &[i32]) -> OutboxError {
    let retention_class_id = items.first().map_or(0, |item| item.retention_class_id);
    StartWorkflowError::IdRangeNotOpen {
        item_index: 0,
        retention_class_id,
        range_id: not_open.first().copied(),
    }
    .into()
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn prepared(run: u128) -> PreparedWorkflowStart {
        PreparedWorkflowStart {
            workflow_run_id: Uuid::from_u128(run),
            workflow_name: "wf.held".to_owned(),
            version: Some(1),
            priority_override: None,
            retention_class_id: 2,
            request_digest: Uuid::from_u128(run + 1),
            encoded_input: b"{}".to_vec(),
            started_at: DateTime::<Utc>::UNIX_EPOCH,
            due: crate::workflow_engine::start::WorkflowStartDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
        }
    }

    #[test]
    fn a_held_start_and_a_held_start_batch_payload_round_trip_and_a_wrong_kind_is_malformed() {
        let single = prepared(7);
        let bytes = encode_start_payload(&single).expect("encode");
        let decoded =
            decode_held_workflow_payload(HeldWorkflowKind::Start, &bytes).expect("decode");
        assert_eq!(decoded, HeldWorkflowCommand::Start(Box::new(single)));
        assert!(decode_held_workflow_payload(HeldWorkflowKind::StartBatch, &bytes).is_err());
        let batch = PreparedWorkflowStartBatch {
            items: vec![prepared(9), prepared(11)],
            total_stored_bytes: 4,
        };
        let bytes = encode_start_batch_payload(&batch).expect("encode batch");
        let decoded =
            decode_held_workflow_payload(HeldWorkflowKind::StartBatch, &bytes).expect("decode");
        assert_eq!(decoded.items(), batch.items.as_slice());
    }
}
