//! Held workflow starts of a caller's transaction: a start (caller command
//! kind 1) and a start batch (kind 6), as a held row on the Perennial database
//! or as an outbox row on a separate app database.
//!
//! A keyed start takes the root start id lock and a key row that other writers
//! can name, so it never runs in the caller's transaction (an unkeyed one does:
//! `crate::workflow_engine::start_statement::inline`): the call inserts one
//! held `perennial_caller_commands` row (state 1, the typed payload) and a
//! doorbell notice for the relay, after it admits the id ranges of its new run
//! ids (the shared range lock that a close tries and never waits for). The
//! relay applies the row after the caller's commit, in one engine transaction
//! (a batch all or none), and stores the answer that `call_answer` reads.
//!
//! On a separate app database, the call inserts one `perennial_app_outbox` row
//! with the same payload under the shared call lock; the relay applies it on
//! the Perennial database, commits the answer there, then deletes the outbox row.
//!
//! This module holds the payload and answer forms of kinds 1 and 6, the held
//! and outbox writes, and the clock read, range resolution and held insert
//! that the held signal kinds share. It does not commit: the caller owns the
//! transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use uuid::Uuid;

use super::{app_outbox_insert_statement, held_caller_command_statement};
use super::{
    format_range_ids_csv, read_opt_timestamp_detail, read_replayed_end_detail, read_u32_detail,
    read_u8_detail, read_uuid_detail, refused_range_ids, write_opt_i16, write_opt_timestamp,
    AppOutbox, AppliedCommandOutcome, CallAnswerOutcome, CallerCommandAnswerCode,
    CallerCommandKind, DeferredCallRecord, DeferredCallStorage, DeferredRunEntry, DeferredVerb,
    HeldCallOrigin, Keying, OutboxError, RunDefinition, WorkflowBatchAppliedItem,
    ANSWER_DETAIL_VERSION, CALLER_COMMAND_PAYLOAD_MAXIMUM, COMMAND_PAYLOAD_VERSION,
    HELD_CALLER_COMMAND_INSERT, MAX_INLINE_BATCH_ANSWER_ITEMS,
};
use crate::broker::core_rows::{column, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::RetentionFamily;
use crate::broker::repeat::{
    read_prepared_workflow_start, write_prepared_workflow_start, BinaryReader, TextFormKind,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, COMMAND_ANSWER_DETAIL_MAXIMUM, RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD,
};
use crate::core::history::identity::call_clock::{CallClock, IdTimeTooFar};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::history::partitions::range_of_id::range_of_id;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::history::rerun::{
    CallerColumn, CallerRowRefused, CallerStatement, CallerTransaction, CallerType, RowBound,
    RowShape, StatementValue, CALLER_ROWS_MAXIMUM,
};
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::operations::caller::runner::{CallerRun, CallerTxError};
use crate::operations::caller::values::{read, read_opt};
use crate::workflow_engine::engine_clock::stored_value_limit_bytes;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use crate::workflow_engine::start_statement::check_start_items;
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
    /// `perennial_retention_classes`; the codes stop here.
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
    "SELECT perennial.perennial_now() AS db_now, perennial.perennial_clock_timestamp() AS called_at, \
            cs.stored_value_limit \
     FROM (SELECT 1) AS _probe LEFT JOIN perennial.perennial_cluster_settings cs ON true",
    &[],
);

static RESOLVE_WORKFLOW_RANGES: TypedStatement = TypedStatement::new(
    "outbox_held_start_resolve_ranges",
    concat!(
        "SELECT u.item_index, c.family, c.kind, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN perennial.perennial_retention_classes c ON c.retention_class_id = u.retention_class_id \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.workflow_run_id"),
        " \
     ORDER BY u.item_index"
    ),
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
    pub(crate) fn items_mut(&mut self) -> &mut [PreparedWorkflowStart] {
        match self {
            Self::Start(item) => std::slice::from_mut(item.as_mut()),
            Self::StartBatch(batch) => &mut batch.items,
        }
    }
}

/// A held workflow call: the held call record that `call_answer` reads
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
pub(crate) fn encode_start_payload(
    item: &PreparedWorkflowStart,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    let mut buf = payload_header(HeldWorkflowKind::Start);
    origin.write(&mut buf);
    write_prepared_workflow_start(&mut buf, item).map_err(|_| payload_over(item.stored_bytes()))?;
    bounded_payload(buf)
}

/// The payload of a held start batch (kind 6): every item in one row.
pub(crate) fn encode_start_batch_payload(
    batch: &PreparedWorkflowStartBatch,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    let count = batch_count(batch.items.len())?;
    let mut buf = payload_header(HeldWorkflowKind::StartBatch);
    origin.write(&mut buf);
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
) -> Result<(HeldWorkflowCommand, HeldCallOrigin), OutboxError> {
    let Some(&version) = bytes.first() else {
        return Err(malformed("truncated held workflow payload version"));
    };
    if version != COMMAND_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let header = payload_header(kind);
    let body = bytes
        .strip_prefix(header.as_slice())
        .ok_or_else(|| malformed("held workflow payload header does not match its kind"))?;
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let origin = HeldCallOrigin::read(&mut reader)?;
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
    Ok((command, origin))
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
                write_opt_i16(&mut buf, end_kind.stored_code());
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
            end_kind: read_replayed_end_detail(reader)?,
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
    let items = read_batch_items(reader, item_count)?;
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
            reason: "start batch answer item count exceeds bound".to_owned(),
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

#[cfg(test)]
/// Holds one start in the caller's open transaction on the Perennial database
/// (caller command kind 1; its command id is the new run's id).
pub(crate) async fn start_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    item: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let payload = encode_start_payload(item, HeldCallOrigin::Caller)?;
    let held = HeldWrite {
        command_id: item.workflow_run_id,
        verb: DeferredVerb::of(
            CallerCommandKind::WorkflowStart,
            Keying::of_once(&item.once),
        ),
        payload: &payload,
        definition: test_definition_of(std::slice::from_ref(item)),
    };
    let items = std::slice::from_ref(item);
    hold_workflow_command(tx, log, app_database, &held, items, deadline).await
}

#[cfg(test)]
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
    let payload = encode_start_batch_payload(batch, HeldCallOrigin::Caller)?;
    let first = batch.items.first().map(|item| item.workflow_run_id);
    let Some(command_id) = explicit_command_id.or(first) else {
        return Err(
            StartWorkflowError::Validation(WorkflowStartValidationError::BatchEmpty).into(),
        );
    };
    let held = HeldWrite {
        command_id,
        verb: DeferredVerb::of(
            CallerCommandKind::WorkflowStartBatch,
            batch_keying(&batch.items),
        ),
        payload: &payload,
        definition: test_definition_of(&batch.items),
    };
    hold_workflow_command(tx, log, app_database, &held, &batch.items, deadline).await
}

/// The keying of a batch of starts: keyed when any item is. Pure.
pub(crate) fn batch_keying(items: &[PreparedWorkflowStart]) -> Keying {
    Keying::of_any(items.iter().map(|item| Keying::of_once(&item.once)))
}

/// One held caller command to write: its id, its verb and its payload.
pub(crate) struct HeldWrite<'a> {
    pub command_id: Uuid,
    pub verb: DeferredVerb,
    pub payload: &'a [u8],
    /// What every run of the call is, as the caller stated it.
    pub definition: RunDefinition,
}

/// Owned counterpart of [`HeldWrite`] for callers that already own the encoded
/// payload bytes, avoiding a `payload.to_vec()` copy when building the
/// [`CallerStatement`].
pub(crate) struct HeldWriteOwned {
    pub command_id: Uuid,
    pub verb: DeferredVerb,
    pub payload: Vec<u8>,
    /// What every run of the call is, as the caller stated it.
    pub definition: RunDefinition,
}

/// The definition of the starts in a test: graph runs of the version that
/// the first item names.
#[cfg(test)]
pub(crate) fn test_definition_of(items: &[PreparedWorkflowStart]) -> RunDefinition {
    let first = items.first().expect("a test start names an item");
    RunDefinition::Workflow {
        workflow_name: first.workflow_name.clone(),
        version: first.version.expect("a test start names a version"),
        form: crate::broker::registries::WorkflowForm::Graph,
    }
}

#[cfg(test)]
async fn hold_workflow_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    held: &HeldWrite<'_>,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    if !is_client_uuid7(held.command_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: held.command_id,
        });
    }
    let _limit_bytes = check_items_at_clock(tx, log, items, deadline).await?;
    let caller_transaction = admit_and_hold_starts(tx, log, held, items, deadline).await?;
    Ok(HeldWorkflowCall {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            verb: held.verb,
            command_id: held.command_id,
            caller_transaction: Some(caller_transaction),
            run_entries: run_entries_of(items),
            definition: held.definition.clone(),
        },
        caller_transaction,
    })
}

/// The `(run id, retention class)` pairs of the starts, in item order.
pub(crate) fn run_classes_of(items: &[PreparedWorkflowStart]) -> Vec<(Uuid, i16)> {
    items
        .iter()
        .map(|item| (item.workflow_run_id, item.retention_class_id))
        .collect()
}

/// The entries of a held call of the starts, in item order.
pub(crate) fn run_entries_of(items: &[PreparedWorkflowStart]) -> Vec<DeferredRunEntry> {
    DeferredRunEntry::in_classes(&run_classes_of(items))
}

/// Resolves the period ranges of the starts' run ids, then admits them and
/// inserts the held row (with its relay notice) in one statement.
pub(super) async fn admit_and_hold_starts(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    held: &HeldWrite<'_>,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<CallerTransactionId, OutboxError> {
    let resolved = match resolve_period_ranges(tx, log, &run_classes_of(items), deadline).await? {
        EntryRanges::Resolved(resolved) => resolved,
        EntryRanges::NoOpenRange {
            entry_index,
            retention_class_id,
        } => {
            return Err(StartWorkflowError::IdRangeNotOpen {
                item_index: entry_index,
                retention_class_id,
                range_id: None,
            }
            .into())
        }
        EntryRanges::NotAWorkflowClass {
            entry_index,
            retention_class_id,
        } => {
            return Err(StartWorkflowError::RetentionClassNotRegistered {
                item_index: entry_index,
                retention_class_id,
            }
            .into())
        }
    };
    match insert_held_row(tx, log, held, &resolved.distinct, deadline).await? {
        HeldInsert::Inserted(caller_transaction) => Ok(caller_transaction),
        HeldInsert::RangesNotOpen(not_open) => {
            Err(range_not_open(items, &resolved.of_entry, &not_open))
        }
    }
}

/// The registered stored value limit, at the database clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StoredValueLimit {
    /// The limit of `perennial_cluster_settings` (its CHECK bounds it).
    Registered { limit_bytes: usize },
    /// No cluster settings row: no value can be checked.
    NotRegistered,
}

/// The database clock and the registered stored value limit, in one read.
pub(super) async fn read_clock_and_limit(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(CallClock, StoredValueLimit), OutboxError> {
    let rows = query_in(tx, log, &READ_CLOCK_AND_LIMIT.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = one_row(rows, &READ_CLOCK_AND_LIMIT).map_err(BrokerError::from)?;
    let db_now = CallClock {
        transaction_start: column(&row, &READ_CLOCK_AND_LIMIT, "db_now")
            .map_err(BrokerError::from)?,
        called_at: column(&row, &READ_CLOCK_AND_LIMIT, "called_at").map_err(BrokerError::from)?,
    };
    let limit: Option<i64> =
        column(&row, &READ_CLOCK_AND_LIMIT, "stored_value_limit").map_err(BrokerError::from)?;
    let limit = match limit {
        Some(limit) => StoredValueLimit::Registered {
            limit_bytes: stored_value_limit_bytes(READ_CLOCK_AND_LIMIT.name(), limit)
                .map_err(BrokerError::from)?,
        },
        None => StoredValueLimit::NotRegistered,
    };
    Ok((db_now, limit))
}

/// The stored value limit and the client clock skew bound, at the database
/// clock. Returns the registered limit in bytes.
pub(super) async fn check_items_at_clock(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    deadline: WorkDeadline,
) -> Result<usize, OutboxError> {
    let (db_now, limit) = read_clock_and_limit(tx, log, deadline).await?;
    let limit_bytes = match limit {
        StoredValueLimit::Registered { limit_bytes } => limit_bytes,
        StoredValueLimit::NotRegistered => {
            return Err(StartWorkflowError::ClusterSettingsNotRegistered.into())
        }
    };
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
    Ok(limit_bytes)
}

fn check_item(
    item_index: usize,
    item: &PreparedWorkflowStart,
    limit_bytes: usize,
    db_now: CallClock,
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
    db_now
        .check_id_time(id_time)
        .map_err(
            |IdTimeTooFar { from }| StartWorkflowError::ClientClockSkewTooLarge {
                item_index,
                workflow_run_id: item.workflow_run_id,
                id_time,
                db_now: from,
            },
        )?;
    Ok(())
}

/// The period ranges of `(id, retention class)` entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EntryRanges {
    /// Every period-class entry has its range; a forever class adds none.
    Resolved(ResolvedRanges),
    /// No range covers the entry's id in its period class yet.
    NoOpenRange {
        entry_index: usize,
        retention_class_id: i16,
    },
    /// The entry's class is not a workflow class, or has no row.
    NotAWorkflowClass {
        entry_index: usize,
        retention_class_id: i16,
    },
}

/// The period ranges of the entries of a held call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedRanges {
    /// The distinct ranges, sorted.
    pub(crate) distinct: BTreeSet<i32>,
    /// The range of each period-class entry, by entry index.
    pub(crate) of_entry: BTreeMap<usize, i32>,
}

/// Resolves the period ranges of the entries' ids in their workflow classes,
/// in one read (no lock).
pub(super) async fn resolve_period_ranges(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    entries: &[(Uuid, i16)],
    deadline: WorkDeadline,
) -> Result<EntryRanges, OutboxError> {
    let indexes: Vec<i32> = (0..entries.len())
        .map(|index| i32::try_from(index).unwrap_or(i32::MAX))
        .collect();
    let classes: Vec<i16> = entries.iter().map(|(_, class)| *class).collect();
    let ids: Vec<Uuid> = entries.iter().map(|(id, _)| *id).collect();
    let statement = RESOLVE_WORKFLOW_RANGES
        .bind()
        .value(&indexes)
        .value(&classes)
        .value(&ids)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let mut ranges = ResolvedRanges {
        distinct: BTreeSet::new(),
        of_entry: BTreeMap::new(),
    };
    for (entry_index, row) in rows.iter().enumerate() {
        let family: Option<i16> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "family").map_err(BrokerError::from)?;
        let class_kind: Option<i16> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "kind").map_err(BrokerError::from)?;
        let range_id: Option<i32> =
            column(row, &RESOLVE_WORKFLOW_RANGES, "range_id").map_err(BrokerError::from)?;
        let retention_class_id = classes[entry_index];
        match (StartClass::of_row(family, class_kind), range_id) {
            (StartClass::Period, Some(range)) => {
                let _new = ranges.distinct.insert(range);
                let _before = ranges.of_entry.insert(entry_index, range);
            }
            (StartClass::Period, None) => {
                return Ok(EntryRanges::NoOpenRange {
                    entry_index,
                    retention_class_id,
                })
            }
            (StartClass::Forever, _) => {}
            (StartClass::NotAWorkflowClass, _) => {
                return Ok(EntryRanges::NotAWorkflowClass {
                    entry_index,
                    retention_class_id,
                })
            }
        }
    }
    Ok(EntryRanges::Resolved(ranges))
}

/// What the held insert did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeldInsert {
    /// The row is written in the caller's transaction, with its notice.
    Inserted(CallerTransactionId),
    /// A range closed before the admission: nothing was written.
    RangesNotOpen(Vec<i32>),
}

/// Admits the ranges (shared range locks), inserts the held row in state 1
/// and owes the relay its doorbell notice, in one statement.
pub(super) async fn insert_held_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    held: &HeldWrite<'_>,
    ranges: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<HeldInsert, OutboxError> {
    let range_ids: Vec<i32> = ranges.iter().copied().collect();
    let range_csv = format_range_ids_csv(&range_ids);
    let kind_code = held.verb.kind().to_db_code();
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
        return Ok(HeldInsert::Inserted(CallerTransactionId::from_i64(
            caller_xid,
        )));
    }
    Ok(HeldInsert::RangesNotOpen(refused_range_ids(
        not_open.as_deref(),
    )?))
}

/// The refusal of a held start whose range closed before the admission: the
/// first item that holds a closed range, with its class and range. Pure.
///
/// The admission is asked about the ranges of the items only. A refused
/// range that no item holds breaks that contract: the answer is a corrupt
/// record and names no item.
pub(super) fn range_not_open(
    items: &[PreparedWorkflowStart],
    of_entry: &BTreeMap<usize, i32>,
    not_open: &[i32],
) -> OutboxError {
    let failing = (0..items.len()).find(|index| {
        of_entry
            .get(index)
            .is_some_and(|range| not_open.contains(range))
    });
    match failing {
        Some(index) => StartWorkflowError::IdRangeNotOpen {
            item_index: index,
            retention_class_id: items[index].retention_class_id,
            range_id: of_entry.get(&index).copied(),
        }
        .into(),
        None => OutboxError::CorruptCommandRecord {
            reason: format!(
                "the admission refused ranges {not_open:?} and no item of the batch holds one"
            ),
        },
    }
}

// ---------------------------------------------------------------------------
// The outbox write on a separate app database
// ---------------------------------------------------------------------------

/// Inserts one outbox row of a held call kind on the app database and names
/// the call for `call_answer_outbox`.
pub(super) async fn write_outbox_row(
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    outbox: &AppOutbox,
    held: &HeldWrite<'_>,
    run_entries: Vec<DeferredRunEntry>,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    if !is_client_uuid7(held.command_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: held.command_id,
        });
    }
    super::insert_into_app_outbox(
        app_tx,
        log,
        outbox,
        held.command_id,
        held.verb.kind(),
        held.payload,
        deadline,
    )
    .await?;
    Ok(DeferredCallRecord {
        app_database: outbox.database().clone(),
        storage: DeferredCallStorage::SeparateAppOutbox,
        verb: held.verb,
        command_id: held.command_id,
        caller_transaction: None,
        run_entries,
        definition: held.definition.clone(),
    })
}

// ---------------------------------------------------------------------------
// The held write on the caller's transaction
// ---------------------------------------------------------------------------

/// Why a held or outbox write on the caller's transaction was not written.
#[derive(Debug, thiserror::Error)]
pub enum HeldWriteError {
    /// The start was refused before any write: a bound, the clock, the
    /// retention class or the id range.
    #[error(transparent)]
    Start(#[from] StartWorkflowError),
    /// The command cannot be written: its id or its payload.
    #[error(transparent)]
    Command(#[from] OutboxError),
    /// A statement failed on the caller's transaction.
    #[error(transparent)]
    Statement(#[from] CallerTxError),
}

const RANGE_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "item_index",
        value_type: CallerType::Int4,
    },
    CallerColumn {
        name: "family",
        value_type: CallerType::Int2,
    },
    CallerColumn {
        name: "kind",
        value_type: CallerType::Int2,
    },
    CallerColumn {
        name: "range_id",
        value_type: CallerType::Int4,
    },
];

/// Owned-payload form of holding starts: checks `items` at the database clock,
/// admits the id ranges of their run ids, and moves `payload` straight into
/// the `CallerStatement` without copying it. Gives the id of the caller's
/// transaction. Never commits.
///
/// Errors: [`HeldWriteError::Command`] for an id that is not a client UUIDv7;
/// [`HeldWriteError::Start`] for a start that breaks a bound or whose range is
/// not open; [`HeldWriteError::Statement`] for a failed statement (the caller
/// rolls back).
pub(crate) async fn hold_starts_owned_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    command_id: Uuid,
    verb: DeferredVerb,
    payload: Vec<u8>,
    items: &[PreparedWorkflowStart],
) -> Result<CallerTransactionId, HeldWriteError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id }.into());
    }
    let clock = run.read_clock().await?;
    check_start_items(items, clock.now, clock.stored_value_limit)?;
    let resolved = resolve_ranges_in_caller(run, &run_classes_of(items)).await?;
    let resolved = match resolved {
        EntryRanges::Resolved(resolved) => resolved,
        EntryRanges::NoOpenRange {
            entry_index,
            retention_class_id,
        } => {
            return Err(StartWorkflowError::IdRangeNotOpen {
                item_index: entry_index,
                retention_class_id,
                range_id: None,
            }
            .into())
        }
        EntryRanges::NotAWorkflowClass {
            entry_index,
            retention_class_id,
        } => {
            return Err(StartWorkflowError::RetentionClassNotRegistered {
                item_index: entry_index,
                retention_class_id,
            }
            .into())
        }
    };
    match insert_held_row_owned_in_caller(run, command_id, verb, payload, &resolved.distinct)
        .await?
    {
        HeldInsert::Inserted(caller_transaction) => Ok(caller_transaction),
        HeldInsert::RangesNotOpen(not_open) => {
            Err(range_not_open(items, &resolved.of_entry, &not_open).into())
        }
    }
}

/// The period ranges of `(id, retention class)` entries, read on the caller's
/// transaction (no lock).
pub(crate) async fn resolve_ranges_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    entries: &[(Uuid, i16)],
) -> Result<EntryRanges, CallerTxError> {
    let indexes: Vec<i32> = (0..entries.len())
        .map(|index| i32::try_from(index).unwrap_or(i32::MAX))
        .collect();
    let classes: Vec<i16> = entries.iter().map(|(_, class)| *class).collect();
    let ids: Vec<Uuid> = entries.iter().map(|(id, _)| *id).collect();
    let bound = RowBound::new(entries.len().max(1)).map_err(|refused| {
        CallerRowRefused::MoreRowsThanBound {
            statement: RESOLVE_WORKFLOW_RANGES.name(),
            bound: CALLER_ROWS_MAXIMUM,
            given: refused.given,
        }
    })?;
    let statement = CallerStatement::with_shape(
        &RESOLVE_WORKFLOW_RANGES,
        vec![
            StatementValue::Int4Array(indexes),
            StatementValue::Int2Array(classes),
            StatementValue::UuidArray(ids),
        ],
        RANGE_COLUMNS,
        RowShape::AtMost(bound),
    )?;
    let rows = run.rows(&statement).await?;
    let mut found = Vec::with_capacity(rows.rows().len());
    for row in rows.rows() {
        found.push((
            read_opt::<i16>(row, &statement, "family")?,
            read_opt::<i16>(row, &statement, "kind")?,
            read_opt::<i32>(row, &statement, "range_id")?,
        ));
    }
    Ok(entry_ranges_of_entries(entries, &found))
}

/// The ranges of the entries from the `(family, kind, range)` of each row of
/// the range statement. Pure.
fn entry_ranges_of_entries(
    entries: &[(Uuid, i16)],
    rows: &[(Option<i16>, Option<i16>, Option<i32>)],
) -> EntryRanges {
    let mut ranges = ResolvedRanges {
        distinct: BTreeSet::new(),
        of_entry: BTreeMap::new(),
    };
    for (entry_index, (family, kind, range_id)) in rows.iter().enumerate() {
        let retention_class_id = entries[entry_index].1;
        match (StartClass::of_row(*family, *kind), range_id) {
            (StartClass::Period, Some(range)) => {
                let _new = ranges.distinct.insert(*range);
                let _before = ranges.of_entry.insert(entry_index, *range);
            }
            (StartClass::Period, None) => {
                return EntryRanges::NoOpenRange {
                    entry_index,
                    retention_class_id,
                }
            }
            (StartClass::Forever, _) => {}
            (StartClass::NotAWorkflowClass, _) => {
                return EntryRanges::NotAWorkflowClass {
                    entry_index,
                    retention_class_id,
                }
            }
        }
    }
    EntryRanges::Resolved(ranges)
}

/// Admits the ranges and inserts the held row with its relay notice, in one
/// statement on the caller's transaction.
#[cfg(test)]
pub(crate) async fn insert_held_row_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    held: &HeldWrite<'_>,
    ranges: &BTreeSet<i32>,
) -> Result<HeldInsert, HeldWriteError> {
    insert_held_row_owned_in_caller(
        run,
        held.command_id,
        held.verb,
        held.payload.to_vec(),
        ranges,
    )
    .await
}

/// Owned-payload form of [`insert_held_row_in_caller`]: moves `payload`
/// straight into the `CallerStatement` without copying it.
pub(crate) async fn insert_held_row_owned_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    command_id: Uuid,
    verb: DeferredVerb,
    payload: Vec<u8>,
    ranges: &BTreeSet<i32>,
) -> Result<HeldInsert, HeldWriteError> {
    let range_ids: Vec<i32> = ranges.iter().copied().collect();
    let statement = held_caller_command_statement(command_id, verb.kind(), payload, &range_ids)?;
    let row = run.one(&statement).await?;
    let inserted: Option<Uuid> = read_opt(&row, &statement, "command_id")?;
    let not_open: Option<String> = read_opt(&row, &statement, "not_open_ranges")?;
    let caller_xid: i64 = read(&row, &statement, "caller_transaction")?;
    match inserted {
        Some(_) => Ok(HeldInsert::Inserted(CallerTransactionId::from_i64(
            caller_xid,
        ))),
        None => Ok(HeldInsert::RangesNotOpen(refused_range_ids(
            not_open.as_deref(),
        )?)),
    }
}

/// Inserts one outbox row of a held call kind on the caller's transaction on
/// the app database, under the shared call lock, and names the call for
/// `call_answer_outbox`. Never commits.
///
/// Errors: [`HeldWriteError::Command`] for an id that is not a client UUIDv7
/// or a payload over its bound; [`HeldWriteError::Statement`] for a failed
/// statement.
pub(crate) async fn write_outbox_row_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    held: &HeldWrite<'_>,
    run_entries: Vec<DeferredRunEntry>,
) -> Result<DeferredCallRecord, HeldWriteError> {
    let owned = HeldWriteOwned {
        command_id: held.command_id,
        verb: held.verb,
        payload: held.payload.to_vec(),
        definition: held.definition.clone(),
    };
    write_outbox_row_owned_in_caller(run, outbox, owned, run_entries).await
}

/// Owned-payload form of [`write_outbox_row_in_caller`]: moves `held.payload`
/// and `held.definition` without copying either.
pub(crate) async fn write_outbox_row_owned_in_caller<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    outbox: &AppOutbox,
    held: HeldWriteOwned,
    run_entries: Vec<DeferredRunEntry>,
) -> Result<DeferredCallRecord, HeldWriteError> {
    let statement =
        app_outbox_insert_statement(outbox, held.command_id, held.verb.kind(), held.payload)?;
    let _row = run.one(&statement).await?;
    Ok(DeferredCallRecord {
        app_database: outbox.database().clone(),
        storage: DeferredCallStorage::SeparateAppOutbox,
        verb: held.verb,
        command_id: held.command_id,
        caller_transaction: None,
        run_entries,
        definition: held.definition,
    })
}

#[cfg(test)]
/// The caller statements of the held workflow start, for the
/// declared-column check of the test adapter.
pub(super) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let build = |statement: &TypedStatement, columns: &'static [CallerColumn], shape: RowShape| {
        crate::core::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    vec![build(
        &RESOLVE_WORKFLOW_RANGES,
        RANGE_COLUMNS,
        RowShape::One,
    )]
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    /// A refused held insert lists its refused ranges. A missing column, an
    /// empty list and a text that is not a range id are three corrupt rows;
    /// none of them reads as "no range" and none is dropped.
    #[test]
    fn a_refused_insert_without_a_readable_list_of_ranges_is_a_corrupt_record() {
        assert_eq!(
            refused_range_ids(Some("3, 7")).expect("two ranges"),
            vec![3, 7]
        );
        for unreadable in [None, Some(""), Some(" , "), Some("3,x")] {
            assert!(
                matches!(
                    refused_range_ids(unreadable),
                    Err(OutboxError::CorruptCommandRecord { .. })
                ),
                "{unreadable:?}"
            );
        }
    }

    fn prepared(run: u128) -> PreparedWorkflowStart {
        PreparedWorkflowStart {
            workflow_run_id: Uuid::from_u128(run),
            workflow_name: "wf.held".to_owned(),
            version: Some(1),
            priority_override: None,
            retention_class_id: 2,
            request_digest: Uuid::from_u128(run + 1),
            encoded_input: b"{}".to_vec(),
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            due: crate::workflow_engine::start::WorkflowStartDue::Immediate,
            deadline: crate::workflow_engine::start::WorkflowStartDeadline::OfVersion,
            once: None,
            declared_run_limit: None,
            trace: None,
        }
    }

    /// A held start batch names the first item that holds a closed range,
    /// with that item's class and range. A closed range that no item holds
    /// names no item (and no class 0).
    #[test]
    fn a_closed_range_of_a_held_batch_names_the_item_that_holds_it() {
        let mut items = [prepared(7), prepared(9), prepared(11)];
        items[2].retention_class_id = 6;
        let of_entry = BTreeMap::from([(0, 10), (1, 11), (2, 12)]);
        let refused = range_not_open(&items, &of_entry, &[12]);
        assert!(
            matches!(
                refused,
                OutboxError::Start(StartWorkflowError::IdRangeNotOpen {
                    item_index: 2,
                    retention_class_id: 6,
                    range_id: Some(12)
                })
            ),
            "{refused:?}"
        );
        let none = range_not_open(&items, &of_entry, &[99]);
        assert!(
            matches!(none, OutboxError::CorruptCommandRecord { .. }),
            "{none:?}"
        );
        let empty = range_not_open(&[], &BTreeMap::new(), &[1]);
        assert!(
            matches!(empty, OutboxError::CorruptCommandRecord { .. }),
            "{empty:?}"
        );
    }

    #[test]
    fn a_held_start_and_a_held_start_batch_payload_round_trip_and_a_wrong_kind_is_malformed() {
        let single = prepared(7);
        let bytes = encode_start_payload(&single, HeldCallOrigin::Caller).expect("encode");
        let decoded =
            decode_held_workflow_payload(HeldWorkflowKind::Start, &bytes).expect("decode");
        assert_eq!(decoded.0, HeldWorkflowCommand::Start(Box::new(single)));
        assert_eq!(decoded.1, HeldCallOrigin::Caller);
        assert!(decode_held_workflow_payload(HeldWorkflowKind::StartBatch, &bytes).is_err());
        let batch = PreparedWorkflowStartBatch {
            items: vec![prepared(9), prepared(11)],
            total_stored_bytes: 4,
        };
        let bytes =
            encode_start_batch_payload(&batch, HeldCallOrigin::Caller).expect("encode batch");
        let mut decoded =
            decode_held_workflow_payload(HeldWorkflowKind::StartBatch, &bytes).expect("decode");
        assert_eq!(decoded.0.items_mut(), batch.items.as_slice());
    }

    #[test]
    fn a_held_start_origin_round_trips_the_database_step_lineage() {
        let single = prepared(7);
        let workflow_run_id = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0044);
        let origin = HeldCallOrigin::database_step(workflow_run_id, 5);
        let bytes = encode_start_payload(&single, origin).expect("encode");
        let (_, decoded) =
            decode_held_workflow_payload(HeldWorkflowKind::Start, &bytes).expect("decode");
        assert_eq!(decoded, origin);
        assert_eq!(
            decoded.start_lineage(),
            crate::workflow_engine::start_statement::StartLineage::StartedByDurableRun {
                started_by_workflow_run_id: workflow_run_id,
                started_by_step_seq: 5,
            }
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("unused mock error")]
    struct MockCaptureErr;

    struct CaptureTx {
        captured_payload_addr: Option<usize>,
        reply_row: Vec<StatementValue>,
    }

    impl crate::core::history::rerun::CallerTransaction for CaptureTx {
        type Error = MockCaptureErr;

        async fn run(
            &mut self,
            statement: &CallerStatement,
        ) -> Result<crate::core::history::rerun::caller::CallerResult, Self::Error> {
            for param in statement.parameters() {
                if let StatementValue::Bytea(bytes) = param {
                    self.captured_payload_addr = Some(bytes.as_ptr() as usize);
                }
            }
            let row = crate::core::history::rerun::caller::CallerRow::new(self.reply_row.clone());
            Ok(crate::core::history::rerun::caller::CallerResult::One(row))
        }

        fn sql_state(_error: &Self::Error) -> crate::core::history::rerun::caller::SqlStateOf {
            crate::core::history::rerun::caller::SqlStateOf::NotADatabaseError
        }
    }

    #[tokio::test]
    async fn owned_held_write_moves_payload_into_statements_without_copy() {
        use crate::core::config::app_databases::{AppDatabaseName, OutboxSchema};
        use crate::operations::caller::runner::CallerRun;

        let command_id = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0099);

        let held_payload = vec![0xAB_u8; 65_536];
        let held_addr = held_payload.as_ptr() as usize;
        let mut held_tx = CaptureTx {
            captured_payload_addr: None,
            reply_row: vec![
                StatementValue::Uuid(command_id),
                StatementValue::Null(CallerType::Text),
                StatementValue::Int8(1),
                StatementValue::Int8(42),
            ],
        };
        let mut run = CallerRun::new(&mut held_tx);
        let inserted = insert_held_row_owned_in_caller(
            &mut run,
            command_id,
            DeferredVerb::of(CallerCommandKind::WorkflowStart, Keying::Keyed),
            held_payload,
            &BTreeSet::new(),
        )
        .await
        .expect("held insert succeeds");
        assert_eq!(
            inserted,
            HeldInsert::Inserted(CallerTransactionId::from_i64(42))
        );
        assert_eq!(held_tx.captured_payload_addr, Some(held_addr));

        let outbox = AppOutbox::new(
            AppDatabaseName::parse("zero_copy_db").expect("valid db name"),
            OutboxSchema::public(),
            super::super::OutboxNotice::NoNotice,
        );
        let outbox_payload = vec![0xCD_u8; 65_536];
        let outbox_addr = outbox_payload.as_ptr() as usize;
        let mut outbox_tx = CaptureTx {
            captured_payload_addr: None,
            reply_row: vec![StatementValue::Uuid(command_id)],
        };
        let mut outbox_run = CallerRun::new(&mut outbox_tx);
        let owned = HeldWriteOwned {
            command_id,
            verb: DeferredVerb::of(CallerCommandKind::WorkflowRerun, Keying::Keyed),
            payload: outbox_payload,
            definition: test_definition_of(&[prepared(7)]),
        };
        let _record = write_outbox_row_owned_in_caller(&mut outbox_run, &outbox, owned, Vec::new())
            .await
            .expect("outbox insert succeeds");
        assert_eq!(outbox_tx.captured_payload_addr, Some(outbox_addr));
    }
}
