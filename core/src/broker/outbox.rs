//! Caller-transaction sends, separate app-database outbox, `DeferredCall`
//! text-form serialization, and `call_answer` state resolution.
//!
//! Two caller-transaction storage models share one closed answer model:
//!
//! 1. **Same database as perennial**:
//!    - Unkeyed sends and unkeyed send batches run inline inside the caller's
//!      transaction via [`crate::broker::enqueue_task::apply_send_items_on_tx`]
//!      under `SendTxPolicy::InlineCallerTransaction`. Route priorities are
//!      pre-inserted in autocommit beforehand via
//!      [`crate::broker::enqueue_task::ensure_route_priorities_for_items`],
//!      and limited runs enter `state = 7, arrives_at = due_at` with no
//!      run-limit key lock held inside the caller's transaction.
//!    - Keyed sends (`kind = 3`) and keyed send batches (`kind = 7`) are held
//!      in `perennial_caller_commands` (`state = 1`) after admitting their
//!      period partition ranges (`perennial_id_range_admit`) and owing a relay
//!      notice (`perennial_owe_notice('perennial_relay', 'command')`). The worker
//!      relay applies them after commit.
//!    - Unkeyed starts and unkeyed start batches run inline too
//!      (`crate::workflow_engine::start_statement::inline`). Keyed starts
//!      (`kind = 1`), start batches with a key (`kind = 6`), signals
//!      (`kind = 2`) and signal-or-start calls (`kind = 5`) are held the same
//!      way as keyed sends (`held_workflow_calls`, `held_signal_calls`).
//! 2. **Separate app database**:
//!    - Every call (kinds 1 to 7) is inserted into `perennial_app_outbox` in the
//!      declared schema of the app database ([`AppOutbox`]) inside the
//!      caller's transaction, with a NOTIFY for a relay that listens, while
//!      holding the shared advisory lock
//!      `pg_advisory_xact_lock_shared(LOCK_NS_APP_OUTBOX_CALL, hashtext(command_id::text))`
//!      on the **app database only** (never on the Perennial database).
//!    - `call_answer_outbox` resolves the call in three ordered steps without
//!      blocking open writers:
//!      1. Exclusive try-lock `pg_try_advisory_xact_lock(LOCK_NS_APP_OUTBOX_CALL, ...)`
//!         on the app database; `false` -> [`CallAnswerOutcome::NotCommittedYet`].
//!      2. Fresh `READ COMMITTED` statement on the same app-DB transaction
//!         probing `perennial_app_outbox`; present -> [`CallAnswerOutcome::NotYetApplied`].
//!      3. Probe `perennial_caller_commands` + `perennial_sweep_marks (record_kind = 1)`
//!         on the Perennial database -> [`CallAnswerOutcome::Applied`],
//!         [`CallAnswerOutcome::RefusedAtApply`],
//!         [`CallAnswerOutcome::NotYetApplied`],
//!         [`CallAnswerOutcome::OutcomeUnknowable`], or
//!         [`CallAnswerOutcome::NotCommitted`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, one_row, query_in, query_on, required_column, roll_back,
    RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::UnknownRunEndCode;
use crate::broker::enqueue_task::{
    apply_rerun_item_on_tx, apply_send_items_on_tx, ensure_route_priorities_for_items,
    ReplayedRunEnd, RerunLineage, SendItemOutcome, SendMode, SendTaskBatchAnswer, SendTaskError,
};
use crate::broker::enqueue_task::{DurableSendLineage, SendTaskLineage};
use crate::broker::error::BrokerError;
use crate::broker::installation::{
    read_installation_on, InstallationId, InstallationQueryFailure, RecordedInstallation,
};
use crate::broker::registries::{RetentionFamily, WorkflowForm};
use crate::broker::repeat::{
    read_prepared_task_send, write_len_prefixed, write_prepared_task_send, BinaryReader,
    DeferredCallText, TextFormError, TextFormKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, COMMAND_ANSWER_DETAIL_MAXIMUM, LOCK_NS_APP_OUTBOX_CALL,
    MAX_CLIENT_CLOCK_SKEW_SECS, RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD, STORED_VALUE_MAXIMUM,
    STORED_VALUE_WRAPPER_MARGIN,
};
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::enqueue::{PreparedTaskSend, PreparedTaskSendBatch, SendValidationError};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::history::names::run_rows_table;
use crate::core::history::partitions::lost_rows::loss_reaches;
use crate::core::history::partitions::range_of_id::range_of_id;
use crate::core::history::periods::first_day_of_range;
use crate::core::history::rerun::caller::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerTransactionId, CallerType,
    StatementValue,
};
use crate::core::width::item_index_i32;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, StatementFailure, Transaction,
    TypedStatement, WorkDeadline,
};
use crate::workflow_engine::signals::{SignalDelivery, SignalSendAnswer, SignalSender};
use crate::workflow_engine::start_statement::{StartLineage, StartWorkflowError};

pub(crate) use crate::broker::enqueue_task::ensure_route_priorities_for_items as pre_insert_route_priorities;

mod app_outbox;
pub(crate) mod call_names;
#[cfg(test)]
mod caller_timing_tests;
mod held_signal_answers;
mod held_signal_calls;
mod held_workflow_calls;
mod held_workflow_reruns;
#[cfg(test)]
mod install_tests;
#[cfg(test)]
mod names_test_rows;
#[cfg(test)]
mod own_transaction_calls;
mod owner;
pub(crate) mod task_caller;
#[cfg(test)]
mod two_installations_tests;
#[cfg(test)]
pub(crate) use names_test_rows::{
    outbox_send_batch_in_tx, outbox_send_batch_row, outbox_send_in_tx, outbox_send_row,
    outbox_start_batch_in_tx, outbox_start_batch_row, outbox_start_in_tx, outbox_start_item_of,
    outbox_start_row, FIXTURE_RETENTION,
};
#[cfg(test)]
pub(crate) use own_transaction_calls::{
    outbox_rerun_prepared_in_tx, send_batch_in_caller_tx, send_in_caller_tx,
};

pub(crate) use app_outbox::AppOutboxStatements;
pub use app_outbox::{AppOutbox, OutboxNotice, APP_OUTBOX_NOTICE_CHANNEL};
pub(crate) use owner::{read_outbox_owner, take_outbox, verify_outbox_owner, OutboxOwner};

pub use held_signal_answers::SignalRefusedAtApply;
pub(crate) use held_signal_answers::{
    encode_run_started_with_signal_answer, encode_signal_sent_answer,
    encode_signaled_open_run_answer,
};
pub use held_signal_calls::HeldSignalCallError;
pub(crate) use held_signal_calls::{
    check_call_id_skew, encode_held_values, encode_outbox_signal_payload,
    encode_signal_or_start_payload, encode_signal_payload, signal_target_not_yet_located,
    HeldPayloadTooLarge, PayloadBound,
};
pub(crate) use held_signal_calls::{
    decode_held_signal_payload, decode_outbox_signal_payload, outbox_signal_in_tx,
    signal_in_caller_tx, HeldMatchKey, HeldSignalCommand, HeldSignalKind, HeldSignalValues,
};
#[cfg(test)]
pub(crate) use held_signal_calls::{outbox_retention_of_class, outbox_signal_or_start_row};
#[cfg(test)]
pub(crate) use held_signal_calls::{outbox_signal_or_start_in_tx, signal_or_start_in_caller_tx};
#[cfg(test)]
pub(crate) use held_workflow_calls::test_definition_of;
pub(crate) use held_workflow_calls::{
    batch_keying, decode_held_workflow_payload, encode_start_batch_payload, encode_start_payload,
    encode_workflow_applied_answer, hold_starts_owned_in_caller, run_entries_of,
    write_outbox_row_in_caller, write_outbox_row_owned_in_caller, HeldWorkflowCall,
    HeldWorkflowCommand, HeldWorkflowKind, HeldWrite, HeldWriteError, HeldWriteOwned,
};
#[cfg(test)]
pub(crate) use held_workflow_calls::{start_batch_in_caller_tx, start_in_caller_tx};
pub(crate) use held_workflow_reruns::{
    decode_workflow_rerun_payload, encode_workflow_rerun_answer, encode_workflow_rerun_payload,
    WorkflowRerunCommand,
};

/// Table name installed on separate app databases for caller-transaction
/// outbox rows, in the schema that the app declares for each
/// ([`AppOutbox`]).
///
/// This table lives strictly on separate app databases and is never part of
/// the Perennial baseline schema.
pub const APP_OUTBOX_TABLE: &str = "perennial_app_outbox";

/// Maximum encoded byte length of a caller command or app-outbox payload
/// (`STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN`).
pub const CALLER_COMMAND_PAYLOAD_MAXIMUM: usize =
    (STORED_VALUE_MAXIMUM as u64 + STORED_VALUE_WRAPPER_MARGIN) as usize;

/// `perennial_sweep_marks.record_kind` for applied `perennial_caller_commands`.
pub const SWEEP_MARK_CALLER_COMMANDS: i16 = 1;

pub(crate) const COMMAND_PAYLOAD_VERSION: u8 = 2;
const ANSWER_DETAIL_VERSION: u8 = 1;
const DEFERRED_CALL_VERSION: u8 = 5;

/// The tag of a [`RunDefinition::Task`] in the text form.
const DEFINITION_TAG_TASK: u8 = 1;
/// The tag of a [`RunDefinition::Workflow`] in the text form.
const DEFINITION_TAG_WORKFLOW: u8 = 2;
/// The tag of a [`RunDefinition::SignalTarget`] in the text form.
const DEFINITION_TAG_SIGNAL_TARGET: u8 = 3;
/// The tag of a [`RunDefinition::TaskById`] in the text form.
const DEFINITION_TAG_TASK_BY_ID: u8 = 4;
/// The tag of a [`RunDefinition::WorkflowById`] in the text form.
const DEFINITION_TAG_WORKFLOW_BY_ID: u8 = 5;

/// The tag of a [`DeferredRunEntry::InClass`] in the text form.
const RUN_ENTRY_TAG_IN_CLASS: u8 = 1;
/// The tag of a [`DeferredRunEntry::NotYetFound`] in the text form.
const RUN_ENTRY_TAG_NOT_YET_FOUND: u8 = 2;

const ANSWER_TAG_TASK_SENT: u8 = 1;
const ANSWER_TAG_TASK_BATCH_APPLIED: u8 = 2;
const ANSWER_TAG_TASK_KEY_REPLAYED: u8 = 3;
const ANSWER_TAG_REFUSED: u8 = 4;
const ANSWER_TAG_TASK_RERUN_APPLIED: u8 = 5;

pub(crate) const REFUSAL_TAG_KEY_CONFLICT: u8 = 1;
pub(crate) const REFUSAL_TAG_RUN_LIMIT_FULL: u8 = 2;
pub(crate) const REFUSAL_TAG_ID_RANGE_CLOSED: u8 = 3;
pub(crate) const REFUSAL_TAG_TASK_RUN_ID_CONFLICT: u8 = 4;
pub(crate) const REFUSAL_TAG_DEPLOY: u8 = 5;
pub(crate) const REFUSAL_TAG_INVALID_CALL: u8 = 6;
pub(crate) const REFUSAL_TAG_PAYLOAD_MALFORMED: u8 = 7;
pub(crate) const REFUSAL_TAG_RERUN_SOURCE_COMPLETED: u8 = 8;
pub(crate) const REFUSAL_TAG_RERUN_SOURCE_NOT_ENDED: u8 = 9;
pub(crate) const REFUSAL_TAG_RUN_NOT_FOUND: u8 = 10;
pub(crate) const REFUSAL_TAG_RUN_DROPPED_BY_RETENTION: u8 = 11;
pub(crate) const REFUSAL_TAG_VALUE_ERASED: u8 = 12;
pub(crate) const REFUSAL_TAG_WORKFLOW_KEY_CONFLICT: u8 = 13;
pub(crate) const REFUSAL_TAG_WORKFLOW_RUN_ID_CONFLICT: u8 = 14;
pub(crate) const REFUSAL_TAG_RUN_NOT_FOUND_MAY_STILL_COMMIT: u8 = 15;
pub(crate) const REFUSAL_TAG_RUN_OF_ANOTHER_DEFINITION: u8 = 16;
pub(crate) const REFUSAL_TAG_SIGNAL: u8 = 17;
pub(crate) const REFUSAL_TAG_RERUN_SOURCE_IS_CHILD: u8 = 18;
pub(crate) const REFUSAL_TAG_RUN_DROPPED_OUTSIDE_RETENTION: u8 = 19;

/// Maximum per-item outcome entries of a batch `answer_detail`: the largest
/// batch. A batch answer of `BATCH_ITEM_MAXIMUM` items is
/// `14 + 1,000 * 17 = 17,014` bytes, inside `COMMAND_ANSWER_DETAIL_MAXIMUM`.
const MAX_INLINE_BATCH_ANSWER_ITEMS: usize = BATCH_ITEM_MAXIMUM;

static READ_CLOCK_AND_SETTINGS: TypedStatement = TypedStatement::new(
    "outbox_read_clock_and_settings",
    "SELECT \
         perennial.perennial_now() AS db_now, \
         cs.stored_value_limit \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_cluster_settings cs ON true",
    &[],
);

static LOAD_TASK_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "outbox_load_retention_classes",
    "SELECT retention_class_id, family, kind \
     FROM perennial.perennial_retention_classes \
     WHERE retention_class_id = ANY($1::smallint[])",
    &[ParameterType::Int2Array],
);

static RESOLVE_PERIOD_RANGES: TypedStatement = TypedStatement::new(
    "outbox_resolve_period_ranges",
    concat!(
        "SELECT u.item_index, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, task_run_id) \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.task_run_id"),
        ""
    ),
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// Single-statement held caller command insert on the Perennial database:
/// admits any comma-separated period range IDs (`$4`, or `NULL` for
/// forever-only calls), inserts the queued command row (`state = 1`) when all
/// ranges are open, owes a relay doorbell notice on `perennial_relay`, and
/// returns the inserted `command_id`, any non-open range IDs, the notice
/// count, and the caller's `xid8` transaction ID.
pub static HELD_CALLER_COMMAND_INSERT: TypedStatement = TypedStatement::new(
    "outbox_held_caller_command_insert",
    "WITH admitted AS MATERIALIZED ( \
         SELECT CASE \
                    WHEN ($4) IS NULL OR ($4) = '' THEN ARRAY[]::integer[] \
                    ELSE perennial.perennial_id_range_admit(string_to_array($4, ',')::integer[]) \
                END AS not_open \
     ), \
     inserted AS ( \
         INSERT INTO perennial.perennial_caller_commands ( \
             command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail \
         ) \
         SELECT $1, perennial.perennial_now(), NULL, $2, 1::smallint, NULL, $3, NULL \
         FROM admitted a \
         WHERE cardinality(a.not_open) = 0 \
         RETURNING command_id \
     ), \
     noticed AS MATERIALIZED ( \
         SELECT perennial.perennial_owe_notice($5, $6) \
         FROM inserted \
     ) \
     SELECT \
         (SELECT command_id FROM inserted) AS command_id, \
         (SELECT array_to_string(not_open, ',') FROM admitted) AS not_open_ranges, \
         (SELECT count(*) FROM noticed) AS notices_owed, \
         pg_current_xact_id()::text::bigint AS caller_transaction",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// Result columns of [`HELD_CALLER_COMMAND_INSERT`].
pub const HELD_CALLER_COMMAND_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "command_id",
        value_type: CallerType::Uuid,
    },
    CallerColumn {
        name: "not_open_ranges",
        value_type: CallerType::Text,
    },
    CallerColumn {
        name: "notices_owed",
        value_type: CallerType::Int8,
    },
    CallerColumn {
        name: "caller_transaction",
        value_type: CallerType::Int8,
    },
];

/// Result columns of the outbox insert of an [`AppOutbox`].
pub const APP_OUTBOX_INSERT_COLUMNS: &[CallerColumn] = &[CallerColumn {
    name: "command_id",
    value_type: CallerType::Uuid,
}];

static TRY_APP_OUTBOX_CALL_LOCK: TypedStatement = TypedStatement::new(
    "outbox_try_app_call_lock",
    "SELECT pg_try_advisory_xact_lock($1, hashtext(($2)::text)) AS acquired",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX: TypedStatement = TypedStatement::new(
    "outbox_probe_perennial_command",
    "SELECT \
         cc.command_id AS found_command_id, \
         cc.kind AS cmd_kind, \
         cc.state AS cmd_state, \
         cc.answer AS cmd_answer, \
         cc.answer_detail AS cmd_answer_detail, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             perennial.perennial_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_sweep_mark \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_caller_commands cc ON cc.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = 1",
    &[ParameterType::Uuid, ParameterType::Int8],
);

static PROBE_PERENNIAL_HELD_CALL: TypedStatement = TypedStatement::new(
    "outbox_probe_perennial_held_call",
    concat!(
        "SELECT \
         cc.command_id AS found_command_id, \
         cc.kind AS cmd_kind, \
         cc.state AS cmd_state, \
         cc.answer AS cmd_answer, \
         cc.answer_detail AS cmd_answer_detail, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             perennial.perennial_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_sweep_mark, \
         u.item_index, \
         u.retention_class_id, \
         rc.kind AS class_kind, \
         rc.family AS class_family, \
         u.task_run_id AS item_run_id, \
         p.range_id, \
         p.lower_id AS range_lower_id, \
         p.state AS range_state, \
         p.purged_at, \
         p.run_rows_lost_at \
     FROM unnest($3::integer[], $4::smallint[], $5::uuid[]) \
          AS u(item_index, retention_class_id, task_run_id) \
     LEFT JOIN perennial.perennial_caller_commands cc ON cc.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = 1 \
     LEFT JOIN perennial.perennial_retention_classes rc \
       ON rc.retention_class_id = u.retention_class_id \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.task_run_id"),
        " \
     ORDER BY u.item_index"
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// The status of one caller's transaction, as `pg_xact_status` reads it.
///
/// `pg_xact_status` refuses an id that the server did not come to. A standby
/// that is behind did not come to a transaction that the primary has, so there
/// the id reads as in progress. A server that is not in recovery gives out the
/// ids itself, so its refusal is a proof that it never gave this one.
static CALLER_TRANSACTION_STATUS: TypedStatement = TypedStatement::new(
    "outbox_caller_transaction_status",
    "SELECT CASE \
         WHEN pg_is_in_recovery() \
              AND ($1::text)::xid8 >= pg_snapshot_xmax(pg_current_snapshot()) \
         THEN 'in progress' \
         ELSE pg_xact_status(($1::text)::xid8) \
     END AS status",
    &[ParameterType::Int8],
);

static PROBE_PERENNIAL_INLINE_CALL: TypedStatement = TypedStatement::new(
    "outbox_probe_perennial_inline_call",
    concat!(
        "SELECT \
         (t.id IS NOT NULL) AS found, \
         t.rerun_of_task_run_id, \
         t.rerun_root_task_run_id, \
         u.item_index, \
         u.retention_class_id, \
         rc.kind AS class_kind, \
         rc.family AS class_family, \
         u.task_run_id AS item_run_id, \
         p.range_id, \
         p.lower_id AS range_lower_id, \
         p.state AS range_state, \
         p.purged_at, \
         p.run_rows_lost_at \
     FROM unnest($3::integer[], $4::smallint[], $5::uuid[]) \
          AS u(item_index, retention_class_id, task_run_id) \
     LEFT JOIN perennial.perennial_task_runs t \
       ON t.retention_class_id = $1 \
      AND t.id = $2 \
     LEFT JOIN perennial.perennial_retention_classes rc \
       ON rc.retention_class_id = u.retention_class_id \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.task_run_id"),
        " \
     ORDER BY u.item_index"
    ),
    &[
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "outbox_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

// ---------------------------------------------------------------------------
// Closed domain enums
// ---------------------------------------------------------------------------

/// Closed command kind stored in `perennial_caller_commands.kind` and
/// `perennial_app_outbox.kind` (`1..=8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallerCommandKind {
    WorkflowStart,
    Signal,
    TaskSend,
    TaskRerun,
    SignalOrStart,
    WorkflowStartBatch,
    TaskSendBatch,
    WorkflowRerun,
}

impl CallerCommandKind {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::WorkflowStart => 1,
            Self::Signal => 2,
            Self::TaskSend => 3,
            Self::TaskRerun => 4,
            Self::SignalOrStart => 5,
            Self::WorkflowStartBatch => 6,
            Self::TaskSendBatch => 7,
            Self::WorkflowRerun => 8,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::WorkflowStart),
            2 => Some(Self::Signal),
            3 => Some(Self::TaskSend),
            4 => Some(Self::TaskRerun),
            5 => Some(Self::SignalOrStart),
            6 => Some(Self::WorkflowStartBatch),
            7 => Some(Self::TaskSendBatch),
            8 => Some(Self::WorkflowRerun),
            _ => None,
        }
    }
}

/// Whether a held call carries an idempotency key. Not a part of the
/// stored command kind: the key travels in the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Keying {
    Unkeyed,
    Keyed,
}

impl Keying {
    /// `Keyed` when `once` holds a key. Pure.
    pub const fn of_once<T>(once: &Option<T>) -> Self {
        match once {
            Some(_) => Self::Keyed,
            None => Self::Unkeyed,
        }
    }

    /// `Keyed` when any of `keyed_items` is keyed (a batch is keyed when any
    /// item is). Pure.
    pub fn of_any(mut keyed_items: impl Iterator<Item = Self>) -> Self {
        match keyed_items.any(|keying| keying == Self::Keyed) {
            true => Self::Keyed,
            false => Self::Unkeyed,
        }
    }
}

/// The verb of a held call: its caller command kind and, for the verbs
/// that have both forms, whether it is keyed. A call that is answered through
/// `call_answer` gives the outcomes of its own verb only. Closed: a new verb
/// is a new variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeferredVerb {
    TaskSend,
    TaskSendKeyed,
    TaskSendBatch,
    TaskSendBatchKeyed,
    TaskRerun,
    TaskRerunKeyed,
    WorkflowStart,
    WorkflowStartKeyed,
    WorkflowStartBatch,
    WorkflowStartBatchKeyed,
    WorkflowRerun,
    WorkflowRerunKeyed,
    Signal,
    SignalOrStart,
}

impl DeferredVerb {
    /// Every verb, in the order of its byte.
    pub const ALL: [Self; 14] = [
        Self::TaskSend,
        Self::TaskSendKeyed,
        Self::TaskSendBatch,
        Self::TaskSendBatchKeyed,
        Self::TaskRerun,
        Self::TaskRerunKeyed,
        Self::WorkflowStart,
        Self::WorkflowStartKeyed,
        Self::WorkflowStartBatch,
        Self::WorkflowStartBatchKeyed,
        Self::WorkflowRerun,
        Self::WorkflowRerunKeyed,
        Self::Signal,
        Self::SignalOrStart,
    ];

    /// The verb of a call of `kind` with `keying`. A signal and a signal or
    /// start have one verb each: their `keying` is not part of it. Pure.
    pub const fn of(kind: CallerCommandKind, keying: Keying) -> Self {
        match (kind, keying) {
            (CallerCommandKind::TaskSend, Keying::Unkeyed) => Self::TaskSend,
            (CallerCommandKind::TaskSend, Keying::Keyed) => Self::TaskSendKeyed,
            (CallerCommandKind::TaskSendBatch, Keying::Unkeyed) => Self::TaskSendBatch,
            (CallerCommandKind::TaskSendBatch, Keying::Keyed) => Self::TaskSendBatchKeyed,
            (CallerCommandKind::TaskRerun, Keying::Unkeyed) => Self::TaskRerun,
            (CallerCommandKind::TaskRerun, Keying::Keyed) => Self::TaskRerunKeyed,
            (CallerCommandKind::WorkflowStart, Keying::Unkeyed) => Self::WorkflowStart,
            (CallerCommandKind::WorkflowStart, Keying::Keyed) => Self::WorkflowStartKeyed,
            (CallerCommandKind::WorkflowStartBatch, Keying::Unkeyed) => Self::WorkflowStartBatch,
            (CallerCommandKind::WorkflowStartBatch, Keying::Keyed) => Self::WorkflowStartBatchKeyed,
            (CallerCommandKind::WorkflowRerun, Keying::Unkeyed) => Self::WorkflowRerun,
            (CallerCommandKind::WorkflowRerun, Keying::Keyed) => Self::WorkflowRerunKeyed,
            (CallerCommandKind::Signal, Keying::Unkeyed | Keying::Keyed) => Self::Signal,
            (CallerCommandKind::SignalOrStart, Keying::Unkeyed | Keying::Keyed) => {
                Self::SignalOrStart
            }
        }
    }

    /// The caller command kind that the verb is stored under. Pure.
    pub const fn kind(self) -> CallerCommandKind {
        match self {
            Self::TaskSend | Self::TaskSendKeyed => CallerCommandKind::TaskSend,
            Self::TaskSendBatch | Self::TaskSendBatchKeyed => CallerCommandKind::TaskSendBatch,
            Self::TaskRerun | Self::TaskRerunKeyed => CallerCommandKind::TaskRerun,
            Self::WorkflowStart | Self::WorkflowStartKeyed => CallerCommandKind::WorkflowStart,
            Self::WorkflowStartBatch | Self::WorkflowStartBatchKeyed => {
                CallerCommandKind::WorkflowStartBatch
            }
            Self::WorkflowRerun | Self::WorkflowRerunKeyed => CallerCommandKind::WorkflowRerun,
            Self::Signal => CallerCommandKind::Signal,
            Self::SignalOrStart => CallerCommandKind::SignalOrStart,
        }
    }

    /// Whether the verb carries an idempotency key: the keyed verbs, and the
    /// signal or start (it starts a run under a key). A plain signal does
    /// not. Pure.
    pub const fn keying(self) -> Keying {
        match self {
            Self::TaskSendKeyed
            | Self::TaskSendBatchKeyed
            | Self::TaskRerunKeyed
            | Self::WorkflowStartKeyed
            | Self::WorkflowStartBatchKeyed
            | Self::WorkflowRerunKeyed
            | Self::SignalOrStart => Keying::Keyed,
            Self::TaskSend
            | Self::TaskSendBatch
            | Self::TaskRerun
            | Self::WorkflowStart
            | Self::WorkflowStartBatch
            | Self::WorkflowRerun
            | Self::Signal => Keying::Unkeyed,
        }
    }

    /// The name of the verb on the wire to the clients: upper snake case, one
    /// name for each variant. Pure.
    pub const fn name(self) -> &'static str {
        match self {
            Self::TaskSend => "TASK_SEND",
            Self::TaskSendKeyed => "TASK_SEND_KEYED",
            Self::TaskSendBatch => "TASK_SEND_BATCH",
            Self::TaskSendBatchKeyed => "TASK_SEND_BATCH_KEYED",
            Self::TaskRerun => "TASK_RERUN",
            Self::TaskRerunKeyed => "TASK_RERUN_KEYED",
            Self::WorkflowStart => "WORKFLOW_START",
            Self::WorkflowStartKeyed => "WORKFLOW_START_KEYED",
            Self::WorkflowStartBatch => "WORKFLOW_START_BATCH",
            Self::WorkflowStartBatchKeyed => "WORKFLOW_START_BATCH_KEYED",
            Self::WorkflowRerun => "WORKFLOW_RERUN",
            Self::WorkflowRerunKeyed => "WORKFLOW_RERUN_KEYED",
            Self::Signal => "SIGNAL",
            Self::SignalOrStart => "SIGNAL_OR_START",
        }
    }

    /// The byte of the verb in the text form of a held call.
    const fn to_byte(self) -> u8 {
        match self {
            Self::TaskSend => 1,
            Self::TaskSendKeyed => 2,
            Self::TaskSendBatch => 3,
            Self::TaskSendBatchKeyed => 4,
            Self::TaskRerun => 5,
            Self::TaskRerunKeyed => 6,
            Self::WorkflowStart => 7,
            Self::WorkflowStartKeyed => 8,
            Self::WorkflowStartBatch => 9,
            Self::WorkflowStartBatchKeyed => 10,
            Self::WorkflowRerun => 11,
            Self::WorkflowRerunKeyed => 12,
            Self::Signal => 13,
            Self::SignalOrStart => 14,
        }
    }

    /// The verb of `byte`, or `None` for a byte that no verb has.
    const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::TaskSend),
            2 => Some(Self::TaskSendKeyed),
            3 => Some(Self::TaskSendBatch),
            4 => Some(Self::TaskSendBatchKeyed),
            5 => Some(Self::TaskRerun),
            6 => Some(Self::TaskRerunKeyed),
            7 => Some(Self::WorkflowStart),
            8 => Some(Self::WorkflowStartKeyed),
            9 => Some(Self::WorkflowStartBatch),
            10 => Some(Self::WorkflowStartBatchKeyed),
            11 => Some(Self::WorkflowRerun),
            12 => Some(Self::WorkflowRerunKeyed),
            13 => Some(Self::Signal),
            14 => Some(Self::SignalOrStart),
            _ => None,
        }
    }
}

/// Closed answer code stored in `perennial_caller_commands.answer` when `state = 2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallerCommandAnswerCode {
    /// Command applied and created its run(s).
    Applied,
    /// Single keyed send replayed an existing run under its idempotency key.
    KeyReplayed,
    /// Command was durably refused at apply time (details in `answer_detail`).
    Refused,
}

impl CallerCommandAnswerCode {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Applied => 1,
            Self::KeyReplayed => 2,
            Self::Refused => 3,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Applied),
            2 => Some(Self::KeyReplayed),
            3 => Some(Self::Refused),
            _ => None,
        }
    }
}

/// Per-item summary inside [`AppliedCommandOutcome::TaskBatchApplied`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchAppliedItem {
    pub task_run_id: Uuid,
    pub replayed: bool,
}

/// Per-item summary inside [`AppliedCommandOutcome::WorkflowBatchApplied`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowBatchAppliedItem {
    pub workflow_run_id: Uuid,
    pub replayed: bool,
}

/// Applied outcome recorded for a caller-transaction send, send batch, or rerun.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppliedCommandOutcome {
    /// Single task run created.
    TaskSent { task_run_id: Uuid },
    /// Single task rerun (`origin = 3`) created with provenance lineage.
    TaskRerunApplied {
        new_task_run_id: Uuid,
        source_task_run_id: Uuid,
        rerun_root_task_run_id: Uuid,
    },
    /// Single keyed task send or rerun replayed an existing open or kept task run.
    TaskKeyReplayed {
        task_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// Task send batch committed atomically. `items` holds one outcome for
    /// each item of the batch, in the order of the batch.
    TaskBatchApplied {
        item_count: u32,
        sent_count: u32,
        replayed_count: u32,
        items: Vec<BatchAppliedItem>,
    },
    /// Held workflow start (kind 1): the root run started.
    WorkflowStarted { workflow_run_id: Uuid },
    /// Held keyed workflow start replayed the open or kept run of its key.
    WorkflowKeyReplayed {
        workflow_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// Workflow rerun of a caller's transaction (kind 8, or its inline form):
    /// the new root run, with its source, the first run of its rerun chain and
    /// the form of the located source run.
    WorkflowRerunApplied {
        workflow_run_id: Uuid,
        rerun_of_workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
        form: WorkflowForm,
    },
    /// Held keyed workflow rerun whose key replayed an existing run: the run
    /// of the key and the form of the located source run.
    WorkflowRerunKeyReplayed {
        workflow_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
        form: WorkflowForm,
    },
    /// Held workflow start batch (kind 6) committed atomically; `items` holds
    /// one outcome for each item of the batch, in the order of the batch.
    WorkflowBatchApplied {
        item_count: u32,
        started_count: u32,
        replayed_count: u32,
        items: Vec<WorkflowBatchAppliedItem>,
    },
    /// Held signal (kind 2): the receiving run's answer: accepted, a repeat of
    /// the same request (its first answer), or a duplicate of another request.
    SignalSent {
        receiver: WorkflowRunLocation,
        answer: SignalSendAnswer,
    },
    /// Held signal-or-start (kind 5): a new run started with the key, and the
    /// signal waits in its inbox.
    RunStartedWithSignal {
        run: WorkflowRunLocation,
        signal_seq: i64,
        delivery: SignalDelivery,
        buffered: u32,
        /// The dedup digest of the signal: with `run`, the signal as a reply
        /// wait names it.
        dedup_digest: Uuid,
    },
    /// Held signal-or-start (kind 5): the key's open run took the signal.
    SignaledOpenRun {
        run: WorkflowRunLocation,
        answer: SignalSendAnswer,
    },
}

/// Durable apply-time refusal stored in `perennial_caller_commands` (`state = 2`,
/// `answer = 3`). Contains only closed codes, IDs, and timestamps — never user
/// values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallRefusedAtApply {
    KeyConflict {
        item_index: u32,
        key_digest: Uuid,
        existing_task_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    RunLimitFull {
        item_index: u32,
        run_limit_id: i32,
        limit_key_digest: Uuid,
    },
    IdRangeClosed {
        item_index: u32,
        retention_class_id: i16,
        range_id: i32,
    },
    TaskRunIdConflict {
        task_run_id: Uuid,
    },
    DeployRefused {
        item_index: u32,
        code: DeployCode,
    },
    InvalidCallRefused {
        item_index: u32,
        code: InvalidCallCode,
    },
    PayloadMalformed,
    RerunSourceCompleted {
        source_task_run_id: Uuid,
    },
    RerunSourceNotEnded {
        source_task_run_id: Uuid,
    },
    RerunSourceIsChild {
        root_workflow_run_id: Uuid,
    },
    RunNotFound {
        target_id: Uuid,
    },
    RunDroppedByRetention {
        target_id: Uuid,
    },
    /// Something other than retention dropped the partition of the target.
    RunDroppedOutsideRetention {
        target_id: Uuid,
    },
    /// No run has the target id yet, and the id's range is open: a start of
    /// that run may still commit.
    RunNotFoundMayStillCommit {
        target_id: Uuid,
    },
    /// The target run is a run of another workflow than the call names.
    RunOfAnotherDefinition {
        target_id: Uuid,
    },
    /// A stored value of the call could not be read: the codec key of `root`
    /// was destroyed (for a held signal, `root` is `CodecRoot::HeldCall(call_id)`).
    ValueErased {
        root: crate::core::value_codec::CodecRoot,
    },
    /// The receiving run, or the key's run, refused a held signal.
    Signal(SignalRefusedAtApply),
    /// A held workflow start met another run's key.
    WorkflowKeyConflict {
        item_index: u32,
        key_digest: Uuid,
        existing_workflow_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// A held workflow start's run id exists already.
    WorkflowRunIdConflict {
        workflow_run_id: Uuid,
    },
}

impl CallRefusedAtApply {
    /// The tag of the refusal in a stored answer and in a feed event. Pure.
    pub(crate) const fn stored_tag(&self) -> u8 {
        match self {
            Self::KeyConflict { .. } => REFUSAL_TAG_KEY_CONFLICT,
            Self::RunLimitFull { .. } => REFUSAL_TAG_RUN_LIMIT_FULL,
            Self::IdRangeClosed { .. } => REFUSAL_TAG_ID_RANGE_CLOSED,
            Self::TaskRunIdConflict { .. } => REFUSAL_TAG_TASK_RUN_ID_CONFLICT,
            Self::DeployRefused { .. } => REFUSAL_TAG_DEPLOY,
            Self::InvalidCallRefused { .. } => REFUSAL_TAG_INVALID_CALL,
            Self::PayloadMalformed => REFUSAL_TAG_PAYLOAD_MALFORMED,
            Self::RerunSourceCompleted { .. } => REFUSAL_TAG_RERUN_SOURCE_COMPLETED,
            Self::RerunSourceNotEnded { .. } => REFUSAL_TAG_RERUN_SOURCE_NOT_ENDED,
            Self::RunNotFound { .. } => REFUSAL_TAG_RUN_NOT_FOUND,
            Self::RunDroppedByRetention { .. } => REFUSAL_TAG_RUN_DROPPED_BY_RETENTION,
            Self::RunDroppedOutsideRetention { .. } => REFUSAL_TAG_RUN_DROPPED_OUTSIDE_RETENTION,
            Self::RunNotFoundMayStillCommit { .. } => REFUSAL_TAG_RUN_NOT_FOUND_MAY_STILL_COMMIT,
            Self::RunOfAnotherDefinition { .. } => REFUSAL_TAG_RUN_OF_ANOTHER_DEFINITION,
            Self::ValueErased { .. } => REFUSAL_TAG_VALUE_ERASED,
            Self::Signal(_) => REFUSAL_TAG_SIGNAL,
            Self::RerunSourceIsChild { .. } => REFUSAL_TAG_RERUN_SOURCE_IS_CHILD,
            Self::WorkflowKeyConflict { .. } => REFUSAL_TAG_WORKFLOW_KEY_CONFLICT,
            Self::WorkflowRunIdConflict { .. } => REFUSAL_TAG_WORKFLOW_RUN_ID_CONFLICT,
        }
    }

    /// The item of the call that the refusal names, from 0. `None`: the refusal
    /// is of the whole call. Pure.
    pub(crate) const fn item_index(&self) -> Option<u32> {
        match self {
            Self::KeyConflict { item_index, .. }
            | Self::RunLimitFull { item_index, .. }
            | Self::IdRangeClosed { item_index, .. }
            | Self::DeployRefused { item_index, .. }
            | Self::InvalidCallRefused { item_index, .. }
            | Self::WorkflowKeyConflict { item_index, .. } => Some(*item_index),
            Self::TaskRunIdConflict { .. }
            | Self::PayloadMalformed
            | Self::RerunSourceCompleted { .. }
            | Self::RerunSourceNotEnded { .. }
            | Self::RerunSourceIsChild { .. }
            | Self::RunNotFound { .. }
            | Self::RunDroppedByRetention { .. }
            | Self::RunDroppedOutsideRetention { .. }
            | Self::RunNotFoundMayStillCommit { .. }
            | Self::RunOfAnotherDefinition { .. }
            | Self::ValueErased { .. }
            | Self::Signal(_)
            | Self::WorkflowRunIdConflict { .. } => None,
        }
    }
}

/// Why `call_answer` could no longer prove whether a call committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutcomeUnknowableReason {
    /// The caller-command sweep mark (`record_kind = 1`) advanced past the
    /// command ID's birth time minus `MAX_CLIENT_CLOCK_SKEW_SECS`.
    SweptPastMark { deleted_below: DateTime<Utc> },
    /// The period partition range covering the call ID is detaching (`3`),
    /// dropped (`4`), or pinned (`5`), or it is open (`1`) or closed (`2`) and its
    /// partition was dropped outside retention.
    PartitionRangeLost {
        retention_class_id: i16,
        range_id: i32,
        state: i16,
    },
    /// The period partition range covering the call ID was closed and purged.
    PartitionRangePurged {
        retention_class_id: i16,
        range_id: i32,
    },
    /// `pg_xact_status` gave no status for the caller transaction id: it is
    /// older than the commit log that the server keeps.
    CallerTransactionStatusUnknown { transaction: CallerTransactionId },
    /// The caller transaction committed, its held command row is absent, and
    /// the sweep of the applied commands can have deleted it.
    CallerTransactionCommittedRecordAbsent { transaction: CallerTransactionId },
}

/// Complete state-machine result returned by [`call_answer_perennial`] and
/// [`call_answer_outbox`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallAnswerOutcome {
    /// Call committed and applied successfully.
    Applied(AppliedCommandOutcome),
    /// Call committed and was durably refused at apply time.
    RefusedAtApply(CallRefusedAtApply),
    /// Call committed in the caller's transaction and is waiting for the relay.
    NotYetApplied,
    /// Caller's transaction may still be open (shared range lock or app-DB
    /// advisory call lock is still held, or period range is still open).
    NotCommittedYet,
    /// The database has no commit of the call, and none can come: the caller's
    /// transaction rolled back, the caller rolled the call back to a savepoint
    /// and committed the rest, or a failover lost the commit.
    NotCommitted,
    /// Retention swept or detached/dropped/purged the call's record before the
    /// answer was read.
    OutcomeUnknowable(OutcomeUnknowableReason),
}

/// Where a [`DeferredCallRecord`] was written by the caller's transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeferredCallStorage {
    SameDbInline,
    SameDbHeld,
    SeparateAppOutbox,
}

impl DeferredCallStorage {
    const fn to_byte(self) -> u8 {
        match self {
            Self::SameDbInline => 1,
            Self::SameDbHeld => 2,
            Self::SeparateAppOutbox => 3,
        }
    }

    const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::SameDbInline),
            2 => Some(Self::SameDbHeld),
            3 => Some(Self::SeparateAppOutbox),
            _ => None,
        }
    }
}

/// Who made a held call: a caller, or a database step of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldCallOrigin {
    Caller,
    DurableRun {
        workflow_run_id: Uuid,
        step_seq: i32,
    },
}

impl HeldCallOrigin {
    /// The origin of a call made by the database step `step_seq` of the run
    /// `workflow_run_id`. Pure.
    pub(crate) const fn database_step(workflow_run_id: Uuid, step_seq: i32) -> Self {
        Self::DurableRun {
            workflow_run_id,
            step_seq,
        }
    }

    /// The start lineage of the runs that this origin creates. Pure.
    pub(crate) const fn start_lineage(self) -> StartLineage {
        match self {
            Self::Caller => StartLineage::Caller,
            Self::DurableRun {
                workflow_run_id,
                step_seq,
            } => StartLineage::StartedByDurableRun {
                started_by_workflow_run_id: workflow_run_id,
                started_by_step_seq: step_seq,
            },
        }
    }

    /// The durable sender of an inline task send, or `None` for a caller. Pure.
    pub(crate) const fn durable_send_lineage(self) -> Option<DurableSendLineage> {
        match self {
            Self::Caller => None,
            Self::DurableRun {
                workflow_run_id,
                step_seq,
            } => Some(DurableSendLineage {
                sent_by_workflow_run_id: workflow_run_id,
                sent_by_step_seq: step_seq,
            }),
        }
    }

    /// The task-send lineage of a held command, or `None` for a caller. Pure.
    pub(crate) fn send_lineage(self) -> Option<SendTaskLineage> {
        self.durable_send_lineage()
            .map(SendTaskLineage::SentByDurableRun)
    }

    /// The task-rerun lineage of this origin. Pure.
    pub(crate) const fn rerun_send_lineage(self, rerun: RerunLineage) -> SendTaskLineage {
        match self.durable_send_lineage() {
            None => SendTaskLineage::Rerun(rerun),
            Some(sent_by) => SendTaskLineage::RerunByDurableRun { rerun, sent_by },
        }
    }

    /// The workflow-rerun start lineage of this origin. Pure.
    pub(crate) const fn rerun_start_lineage(
        self,
        rerun_of_workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
    ) -> StartLineage {
        match self {
            Self::Caller => StartLineage::RerunOf {
                rerun_of_workflow_run_id,
                rerun_root_workflow_run_id,
            },
            Self::DurableRun {
                workflow_run_id,
                step_seq,
            } => StartLineage::RerunByDurableRun {
                rerun_of_workflow_run_id,
                rerun_root_workflow_run_id,
                started_by_workflow_run_id: workflow_run_id,
                started_by_step_seq: step_seq,
            },
        }
    }

    /// The signal sender of a held signal or signal-or-start. Pure.
    pub(crate) const fn signal_sender(self) -> SignalSender {
        match self {
            Self::Caller => SignalSender::Caller,
            Self::DurableRun {
                workflow_run_id,
                step_seq,
            } => SignalSender::DurableRun {
                workflow_run_id,
                step_seq,
            },
        }
    }

    /// Writes the origin into a payload buffer: tag `0` caller, tag `2` a
    /// database step (run id and step sequence). Pure.
    pub(crate) fn write(self, buf: &mut Vec<u8>) {
        match self {
            Self::Caller => buf.push(0),
            Self::DurableRun {
                workflow_run_id,
                step_seq,
            } => {
                buf.push(2);
                buf.extend_from_slice(workflow_run_id.as_bytes());
                buf.extend_from_slice(&step_seq.to_be_bytes());
            }
        }
    }

    /// Reads the origin of a held payload. Errors: [`OutboxError::MalformedPayload`]
    /// for a tag that no origin has, or a truncated one.
    pub(crate) fn read(reader: &mut BinaryReader<'_>) -> Result<Self, OutboxError> {
        let malformed = |reason: &'static str| OutboxError::MalformedPayload { reason };
        match reader
            .read_u8()
            .map_err(|_| malformed("truncated held call origin tag"))?
        {
            0 => Ok(Self::Caller),
            2 => {
                let workflow_run_id = reader
                    .read_uuid()
                    .map_err(|_| malformed("truncated held call origin run id"))?;
                let step_seq = reader
                    .read_i32()
                    .map_err(|_| malformed("truncated held call origin step"))?;
                Ok(Self::DurableRun {
                    workflow_run_id,
                    step_seq,
                })
            }
            _ => Err(malformed("unknown held call origin tag")),
        }
    }
}

/// One run that a held call names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferredRunEntry {
    /// A run whose id the call pre-assigned, or whose run the call found: its
    /// retention class names its leaves.
    InClass {
        run_id: Uuid,
        retention_class_id: i16,
    },
    /// A target that the call did not find (a signal to a run that may start
    /// in the caller's own transaction). No class is known: the relay finds
    /// the run when it applies the call. The id is the id of the call.
    NotYetFound { call_id: Uuid },
}

impl DeferredRunEntry {
    /// The entry of the run `run_id` in the class `retention_class_id`. Pure.
    pub const fn in_class(run_id: Uuid, retention_class_id: i16) -> Self {
        Self::InClass {
            run_id,
            retention_class_id,
        }
    }

    /// The entries of `(run id, class)` pairs, in order. Pure.
    pub fn in_classes(pairs: &[(Uuid, i16)]) -> Vec<Self> {
        pairs
            .iter()
            .map(|(run_id, class_id)| Self::in_class(*run_id, *class_id))
            .collect()
    }

    /// The id that the entry holds: the run id, or the call id of a target
    /// not yet found. Pure.
    pub const fn id(&self) -> Uuid {
        match self {
            Self::InClass { run_id, .. } => *run_id,
            Self::NotYetFound { call_id } => *call_id,
        }
    }
}

/// One version of one workflow, in one form: what a workflow run is a run of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowDefinition {
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
}

impl WorkflowDefinition {
    /// The definition of the runs of a call that this workflow takes. Pure.
    pub fn run_definition(&self) -> RunDefinition {
        RunDefinition::Workflow {
            workflow_name: self.workflow_name.clone(),
            version: self.version,
            form: self.form,
        }
    }
}

/// What every run of one held call is. A call names one definition: a send
/// or a batch names one task or one workflow, a rerun names the definition of
/// its source, a signal names a target that the caller gave.
///
/// The client states the definition on its request from its typed definition.
/// The core stores it as given and does not read the registry when it holds a
/// call, so a held call never depends on the Perennial database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunDefinition {
    /// The runs of the task `task_name`.
    Task { task_name: String },
    /// The runs of one version of one workflow.
    Workflow {
        workflow_name: String,
        version: i16,
        form: WorkflowForm,
    },
    /// A run that the caller named in a signal. The call creates no run and
    /// the caller's request holds no definition of the target.
    SignalTarget,
    /// A task run that the caller named by id alone in a rerun. The relay
    /// locates it on the Perennial database when it applies the row.
    TaskById,
    /// A workflow run that the caller named by id alone in a rerun. `form`
    /// comes from the caller's ref type; the relay locates the run on the
    /// Perennial database when it applies the row.
    WorkflowById { form: WorkflowForm },
}

impl RunDefinition {
    fn write_text(&self, buf: &mut Vec<u8>) -> Result<(), TextFormError> {
        match self {
            Self::Task { task_name } => {
                buf.push(DEFINITION_TAG_TASK);
                write_len_prefixed(buf, task_name.as_bytes())
            }
            Self::Workflow {
                workflow_name,
                version,
                form,
            } => {
                buf.push(DEFINITION_TAG_WORKFLOW);
                write_len_prefixed(buf, workflow_name.as_bytes())?;
                buf.extend_from_slice(&version.to_be_bytes());
                buf.push(
                    u8::try_from(form.as_i16()).map_err(|_| TextFormError::Malformed {
                        expected: TextFormKind::HeldCall,
                        reason: "workflow form code does not fit one byte",
                    })?,
                );
                Ok(())
            }
            Self::SignalTarget => {
                buf.push(DEFINITION_TAG_SIGNAL_TARGET);
                Ok(())
            }
            Self::TaskById => {
                buf.push(DEFINITION_TAG_TASK_BY_ID);
                Ok(())
            }
            Self::WorkflowById { form } => {
                buf.push(DEFINITION_TAG_WORKFLOW_BY_ID);
                buf.push(
                    u8::try_from(form.as_i16()).map_err(|_| TextFormError::Malformed {
                        expected: TextFormKind::HeldCall,
                        reason: "workflow form code does not fit one byte",
                    })?,
                );
                Ok(())
            }
        }
    }

    fn read_text(reader: &mut BinaryReader<'_>) -> Result<Self, TextFormError> {
        let malformed = |reason: &'static str| TextFormError::Malformed {
            expected: TextFormKind::HeldCall,
            reason,
        };
        match reader.read_u8()? {
            DEFINITION_TAG_TASK => Ok(Self::Task {
                task_name: reader.read_string()?,
            }),
            DEFINITION_TAG_WORKFLOW => {
                let workflow_name = reader.read_string()?;
                let version = reader.read_i16()?;
                let form = WorkflowForm::from_i16(i16::from(reader.read_u8()?))
                    .map_err(|_| malformed("unknown held call workflow form"))?;
                Ok(Self::Workflow {
                    workflow_name,
                    version,
                    form,
                })
            }
            DEFINITION_TAG_SIGNAL_TARGET => Ok(Self::SignalTarget),
            DEFINITION_TAG_TASK_BY_ID => Ok(Self::TaskById),
            DEFINITION_TAG_WORKFLOW_BY_ID => {
                let form = WorkflowForm::from_i16(i16::from(reader.read_u8()?))
                    .map_err(|_| malformed("unknown held call workflow form"))?;
                Ok(Self::WorkflowById { form })
            }
            _ => Err(malformed("unknown held call definition tag")),
        }
    }
}

/// Portable, payload-free reference to one caller-transaction call, encoded in
/// the `dc_...` [`DeferredCallText`] opaque text form (`<= 32 KiB`).
///
/// Text form, version 5, after the `dc_` frame: one version byte (`5`), one
/// storage byte, the verb (one byte, [`DeferredVerb`]), the app database name
/// (`u32` length and bytes), the command id (16 bytes), the caller's
/// transaction id (one presence byte; `1` then its `i64` big-endian value, or
/// `0` absent), the entry count
/// (`u16`, `1..=1,000`), then each entry as a tag byte and its members: tag
/// `1` (in a class) holds the run id (16 bytes) and the retention class
/// (`i16`); tag `2` (not yet found) holds the call id (16 bytes) and no class;
/// then the definition of the runs ([`RunDefinition`]): a tag byte, tag `1`
/// (task) holds the task name (`u32` length and bytes), tag `2` (workflow)
/// holds the workflow name, the version (`i16`) and the form (one byte), tag
/// `3` (signal target) holds nothing, tag `4` (task by id) holds nothing, and
/// tag `5` (workflow by id) holds the form (one byte).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredCallRecord {
    pub app_database: AppDatabaseName,
    pub storage: DeferredCallStorage,
    pub verb: DeferredVerb,
    pub command_id: Uuid,
    /// The caller's transaction id for a same-database held call; `None` for
    /// an inline or separate-outbox call.
    pub(crate) caller_transaction: Option<CallerTransactionId>,
    /// The runs that the call names (`1..=1,000`).
    pub run_entries: Vec<DeferredRunEntry>,
    /// What every run of the call is.
    pub definition: RunDefinition,
}

impl DeferredCallRecord {
    /// Encodes this record as a `dc_...` opaque text form, enforcing the
    /// 32 KiB [`TextFormKind::HeldCall`] cap.
    pub fn to_text(&self) -> Result<String, TextFormError> {
        if self.run_entries.is_empty() || self.run_entries.len() > BATCH_ITEM_MAXIMUM {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "held call run_entries count out of range",
            });
        }
        let mut buf = Vec::with_capacity(
            4 + self.app_database.as_str().len() + 16 + self.run_entries.len() * 19,
        );
        buf.push(DEFERRED_CALL_VERSION);
        buf.push(self.storage.to_byte());
        buf.push(self.verb.to_byte());
        write_len_prefixed(&mut buf, self.app_database.as_str().as_bytes())?;
        buf.extend_from_slice(self.command_id.as_bytes());
        match self.caller_transaction {
            None => buf.push(0),
            Some(xid) => {
                buf.push(1);
                buf.extend_from_slice(&xid.as_i64().to_be_bytes());
            }
        }
        let count =
            u16::try_from(self.run_entries.len()).map_err(|_| TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "held call run_entries count overflow",
            })?;
        buf.extend_from_slice(&count.to_be_bytes());
        for entry in &self.run_entries {
            match entry {
                DeferredRunEntry::InClass {
                    run_id,
                    retention_class_id,
                } => {
                    buf.push(RUN_ENTRY_TAG_IN_CLASS);
                    buf.extend_from_slice(run_id.as_bytes());
                    buf.extend_from_slice(&retention_class_id.to_be_bytes());
                }
                DeferredRunEntry::NotYetFound { call_id } => {
                    buf.push(RUN_ENTRY_TAG_NOT_YET_FOUND);
                    buf.extend_from_slice(call_id.as_bytes());
                }
            }
        }
        self.definition.write_text(&mut buf)?;
        DeferredCallText(buf).to_text()
    }

    /// Parses a `dc_...` opaque text form back into a [`DeferredCallRecord`].
    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let wrapped = DeferredCallText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::HeldCall);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "held call version must be >= 1",
            });
        }
        if version > DEFERRED_CALL_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::HeldCall,
                version,
            });
        }
        if version < DEFERRED_CALL_VERSION {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "held call version is older than the form that this build reads",
            });
        }
        let storage_byte = reader.read_u8()?;
        let storage =
            DeferredCallStorage::from_byte(storage_byte).ok_or(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "unknown held call storage tag",
            })?;
        let verb_byte = reader.read_u8()?;
        let verb = DeferredVerb::from_byte(verb_byte).ok_or(TextFormError::Malformed {
            expected: TextFormKind::HeldCall,
            reason: "unknown held call verb",
        })?;
        let db_name_raw = reader.read_string()?;
        let app_database =
            AppDatabaseName::parse(&db_name_raw).map_err(|_| TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "invalid app database name",
            })?;
        let command_id = reader.read_uuid()?;
        if !is_client_uuid7(command_id) {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "command_id is not a client UUIDv7",
            });
        }
        let caller_transaction = match reader.read_u8()? {
            0 => None,
            1 => Some(CallerTransactionId::from_i64(reader.read_i64()?)),
            _ => {
                return Err(TextFormError::Malformed {
                    expected: TextFormKind::HeldCall,
                    reason: "unknown held call caller transaction tag",
                })
            }
        };
        let count = usize::from(reader.read_u16()?);
        if count == 0 || count > BATCH_ITEM_MAXIMUM {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::HeldCall,
                reason: "held call run_entries count out of range",
            });
        }
        let mut run_entries = Vec::with_capacity(count);
        for _ in 0..count {
            let tag = reader.read_u8()?;
            let id = reader.read_uuid()?;
            run_entries.push(match tag {
                RUN_ENTRY_TAG_IN_CLASS => DeferredRunEntry::InClass {
                    run_id: id,
                    retention_class_id: reader.read_i16()?,
                },
                RUN_ENTRY_TAG_NOT_YET_FOUND => DeferredRunEntry::NotYetFound { call_id: id },
                _ => {
                    return Err(TextFormError::Malformed {
                        expected: TextFormKind::HeldCall,
                        reason: "unknown held call run entry tag",
                    })
                }
            });
        }
        let definition = RunDefinition::read_text(&mut reader)?;
        reader.finish()?;
        Ok(Self {
            app_database,
            storage,
            verb,
            command_id,
            caller_transaction,
            run_entries,
            definition,
        })
    }

    /// The `(run id, retention class)` pairs of the entries, for a call that
    /// is stored on the Perennial database. Every run of such a call is in a
    /// class: only the outbox of a separate app database holds a target that
    /// the call did not find.
    ///
    /// Errors: [`OutboxError::CorruptCommandRecord`] for an entry that names no
    /// class.
    pub(crate) fn located_entries(&self) -> Result<Vec<(Uuid, i16)>, OutboxError> {
        self.run_entries
            .iter()
            .map(|entry| match entry {
                DeferredRunEntry::InClass {
                    run_id,
                    retention_class_id,
                } => Ok((*run_id, *retention_class_id)),
                DeferredRunEntry::NotYetFound { call_id } => {
                    Err(OutboxError::CorruptCommandRecord {
                        reason: format!(
                            "a call stored on the Perennial database names the target of call \
                             {call_id} as not yet found"
                        ),
                    })
                }
            })
            .collect()
    }

    /// Validates that this record belongs to `expected_database`.
    pub fn verify_app_database(
        &self,
        expected_database: &AppDatabaseName,
    ) -> Result<(), OutboxError> {
        if &self.app_database != expected_database {
            return Err(OutboxError::CallOfAnotherDatabase {
                expected: expected_database.clone(),
                actual: self.app_database.clone(),
            });
        }
        Ok(())
    }
}

/// Outcome of [`send_in_caller_tx`] before the caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerSendOutcome {
    /// Unkeyed send written inline inside the caller's transaction.
    Written {
        outcome: SendItemOutcome,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    /// Keyed send held in `perennial_caller_commands` (`state = 1`) for relay
    /// application after commit.
    Deferred {
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
}

impl CallerSendOutcome {
    pub(crate) fn caller_transaction_id(&self) -> Option<CallerTransactionId> {
        match self {
            Self::Written { .. } => None,
            Self::Deferred {
                caller_transaction_xid,
                ..
            } => Some(CallerTransactionId::from_i64(*caller_transaction_xid)),
        }
    }
}

/// Outcome of [`send_batch_in_caller_tx`] before the caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerBatchOutcome {
    /// Unkeyed batch written inline inside the caller's transaction.
    Written {
        answer: SendTaskBatchAnswer,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    /// Keyed batch held in `perennial_caller_commands` (`state = 1`) for relay
    /// application after commit.
    Deferred {
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
}

impl CallerBatchOutcome {
    pub(crate) fn caller_transaction_id(&self) -> Option<CallerTransactionId> {
        match self {
            Self::Written { .. } => None,
            Self::Deferred {
                caller_transaction_xid,
                ..
            } => Some(CallerTransactionId::from_i64(*caller_transaction_xid)),
        }
    }
}

/// Held/outbox binary payload for a task rerun command (`kind = 4`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRerunCommandPayload {
    pub source_task_run_id: Uuid,
    pub source_retention_class_id: Option<i16>,
    pub rerun_root_task_run_id: Uuid,
    pub send: PreparedTaskSend,
}

/// Decoded payload from `perennial_caller_commands.payload` or
/// `perennial_app_outbox.payload`.
#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodedCallerCommand {
    TaskSend(Box<PreparedTaskSend>),
    TaskRerun(Box<TaskRerunCommandPayload>),
    TaskSendBatch(PreparedTaskSendBatch),
}

/// Errors produced by caller-transaction, outbox, and `call_answer` operations.
#[derive(Debug, thiserror::Error)]
pub enum OutboxError {
    #[error(transparent)]
    Send(#[from] SendTaskError),
    #[error(transparent)]
    Start(#[from] StartWorkflowError),
    #[error(transparent)]
    HeldSignal(#[from] HeldSignalCallError),
    #[error(transparent)]
    Validation(#[from] SendValidationError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    StatementBuild(#[from] CallerStatementRefused),
    #[error("installation probe failed: {0}")]
    Installation(#[from] InstallationQueryFailure),
    #[error("command_id {command_id} must be a client-minted UUIDv7")]
    InvalidCommandId { command_id: Uuid },
    #[error("caller command payload of {actual_bytes} bytes exceeds maximum {limit_bytes} bytes")]
    PayloadOverMaximum {
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("command answer detail of {actual_bytes} bytes exceeds maximum {limit_bytes} bytes")]
    AnswerDetailOverMaximum {
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("separate app database points to the Perennial database itself (installation {installation_id})")]
    SeparateDatabaseIsEngineDatabase { installation_id: InstallationId },
    #[error("separate app database is missing table perennial_app_outbox")]
    AppOutboxTableMissing,
    #[error("{detail}")]
    AppOutboxSchemaOld { detail: String },
    #[error(
        "the outbox table {schema}.perennial_app_outbox belongs to the Perennial installation {owner}, \
         and this is the installation {own}: a second service that shares the app database takes \
         another schema for its outbox. After a reset of the installation id, delete the row of \
         {schema}.perennial_app_outbox_owner"
    )]
    OutboxOfAnotherInstallation {
        /// The schema of the outbox, quoted.
        schema: String,
        owner: InstallationId,
        own: InstallationId,
    },
    #[error("held call belongs to app database {actual}, not {expected}")]
    CallOfAnotherDatabase {
        expected: AppDatabaseName,
        actual: AppDatabaseName,
    },
    #[error("held call storage {actual:?} does not match expected held_answer path {expected:?}")]
    CallStorageMismatch {
        expected: DeferredCallStorage,
        actual: DeferredCallStorage,
    },
    #[error("malformed caller command payload: {reason}")]
    MalformedPayload { reason: &'static str },
    #[error(
        "outbox payload version {found} is not a version this build reads; drain the app outbox before the upgrade"
    )]
    UnsupportedPayloadVersion { found: u8 },
    #[error("corrupt stored command record: {reason}")]
    CorruptCommandRecord { reason: String },
}

// ---------------------------------------------------------------------------
// Separate app-DB outbox schema installer & verification
// ---------------------------------------------------------------------------

/// What the installation-id comparison of two databases found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InstallationComparison {
    /// Both databases record different installation ids.
    Distinct,
    /// At least one database records no installation id.
    NotRecorded,
    /// Both databases record the same installation id: one Perennial installation.
    Same { installation_id: InstallationId },
}

/// Compares the installation ids of the Perennial database and a separate app
/// database, with no URL comparison. Reads only.
///
/// Errors: [`InstallationQueryFailure`] for a failed read of either database.
pub(crate) async fn compare_installations(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
) -> Result<InstallationComparison, InstallationQueryFailure> {
    let perennial_install = read_installation_on(perennial_pool).await?;
    let app_install = read_installation_on(app_pool).await?;
    match (perennial_install, app_install) {
        (RecordedInstallation::Recorded(perennial_id), RecordedInstallation::Recorded(app_id))
            if perennial_id == app_id =>
        {
            Ok(InstallationComparison::Same {
                installation_id: app_id,
            })
        }
        (RecordedInstallation::Recorded(_), RecordedInstallation::Recorded(_)) => {
            Ok(InstallationComparison::Distinct)
        }
        (RecordedInstallation::Recorded(_), RecordedInstallation::NotRecorded)
        | (RecordedInstallation::Recorded(_), RecordedInstallation::NoInstallationTable)
        | (RecordedInstallation::NotRecorded, _)
        | (RecordedInstallation::NoInstallationTable, _) => Ok(InstallationComparison::NotRecorded),
    }
}

/// The outcome of the installation-id check of one separate app database at
/// worker boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AppDatabaseInstallationOutcome {
    /// The app database records a different installation id from the Perennial database.
    Distinct,
    /// One of the two databases records no installation id: no contradiction.
    NotRecorded,
    /// The app database could not be read. The boot goes on.
    Unreachable { cause: String },
    /// The app database records the same installation id as the Perennial database.
    Same { installation_id: InstallationId },
    /// The outbox table of the app database belongs to another installation;
    /// `detail` names both.
    OutboxOfAnotherInstallation { detail: String },
}

impl AppDatabaseInstallationOutcome {
    /// The stable name of this outcome in the worker boot report.
    pub(crate) const fn as_str(&self) -> &'static str {
        match self {
            Self::Distinct => "INSTALLATION_IDS_DIFFER",
            Self::NotRecorded => "INSTALLATION_ID_NOT_RECORDED",
            Self::Unreachable { .. } => "APP_DATABASE_UNREACHABLE",
            Self::Same { .. } => "SAME_INSTALLATION",
            Self::OutboxOfAnotherInstallation { .. } => "OUTBOX_OF_ANOTHER_INSTALLATION",
        }
    }
}

/// The installation-id check of one separate app database at worker boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppDatabaseInstallationCheck {
    pub(crate) database: AppDatabaseName,
    pub(crate) outcome: AppDatabaseInstallationOutcome,
}

/// Takes the lock of the installs of the outbox table `$1` until the end of the
/// transaction. PostgreSQL lets two transactions run `CREATE TABLE IF NOT
/// EXISTS` for one name at one time, and refuses the second one with a unique
/// violation of its catalog when the first one commits.
static LOCK_OUTBOX_INSTALL: TypedStatement = TypedStatement::new(
    "lock_app_outbox_install",
    "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))",
    &[ParameterType::Text],
);

/// Whether the schema `$1` holds an outbox table. It reads the catalog rows, so
/// it finds the table of an install that committed before this statement.
static OUTBOX_TABLE_IS_PRESENT: TypedStatement = TypedStatement::new(
    "app_outbox_table_is_present",
    "SELECT EXISTS ( \
         SELECT 1 FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1::text AND c.relname = 'perennial_app_outbox' \
     ) AS present",
    &[ParameterType::Text],
);

/// What an install found, under its lock, at the place of the outbox table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutboxTableBefore {
    /// No table: the install created it.
    Missing,
    /// The table of an earlier install.
    Present,
}

/// Idempotently creates [`APP_OUTBOX_TABLE`], its ordered queue index and its
/// owner table (with no owner) in the schema of `outbox` on a separate app database, in one transaction, and
/// answers what it found before. Two installs at one time run one after the
/// other ([`LOCK_OUTBOX_INSTALL`]).
/// The schema must exist: the install does not create it (a role without
/// `CREATE` on the database cannot run `CREATE SCHEMA IF NOT EXISTS` even
/// for a schema that exists).
///
/// Never call this on the Perennial database itself; pair with
/// [`verify_separate_app_database`] when installing on a configured separate
/// app database.
///
/// Errors: [`OutboxError::Broker`] for a failed statement (a missing schema
/// is the server's refusal); nothing committed.
pub(crate) async fn ensure_app_outbox_schema(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<OutboxTableBefore, OutboxError> {
    let deadline = app_pool.caller_work_deadline();
    let mut conn = checkout_batch(app_pool, &LOCK_OUTBOX_INSTALL, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    match create_app_outbox_in(&mut tx, outbox, log, deadline).await {
        Ok(before) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(before)
        }
        Err(error) => {
            let _rolled_back = roll_back(tx, deadline).await;
            Err(error.into())
        }
    }
}

/// The statements of [`ensure_app_outbox_schema`] in its transaction `tx`: the
/// lock of the installs, the look for a table, then the three creations.
async fn create_app_outbox_in(
    tx: &mut Transaction<'_>,
    outbox: &AppOutbox,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<OutboxTableBefore, BrokerError> {
    let table = outbox_table_name(outbox);
    let lock = LOCK_OUTBOX_INSTALL.bind().value(&table).finish();
    let _locked = query_in(tx, log, &lock, deadline).await?;
    let schema = outbox.schema().as_str();
    let look = OUTBOX_TABLE_IS_PRESENT.bind().value(&schema).finish();
    let row = one_row(
        query_in(tx, log, &look, deadline).await?,
        &OUTBOX_TABLE_IS_PRESENT,
    )?;
    let before = match column::<bool>(&row, &OUTBOX_TABLE_IS_PRESENT, "present")? {
        true => OutboxTableBefore::Present,
        false => OutboxTableBefore::Missing,
    };
    let statements = outbox.statements();
    for statement in [
        &statements.create_table,
        &statements.create_queued_index,
        &statements.create_owner_table,
    ] {
        let _rows = execute_in(tx, log, &statement.bind().finish(), deadline).await?;
    }
    Ok(before)
}

/// The name of the outbox table of `outbox`, with its quoted schema. Pure.
fn outbox_table_name(outbox: &AppOutbox) -> String {
    format!("{}.{APP_OUTBOX_TABLE}", outbox.schema().quoted())
}

/// The columns of the outbox table of this build, in order.
const OUTBOX_COLUMNS: &str = "command_id,queued_at,kind,payload";

/// The definition of the check of the call kinds, as the server prints it.
const OUTBOX_KIND_CHECK: &str = "CHECK (((kind >= 1) AND (kind <= 8)))";

/// The definition of the check of the payload size, as the server prints it.
const OUTBOX_PAYLOAD_CHECK: &str =
    "CHECK (((octet_length(payload) >= 1) AND (octet_length(payload) <= 269484032)))";

/// The columns of the owner table of this build, in order.
const OUTBOX_OWNER_COLUMNS: &str = "only_row,installation_id";

/// What an outbox table of this build must be, read in one statement: the
/// table `$1` and its owner table `$2`.
fn outbox_schema_statement() -> TypedStatement {
    TypedStatement::with_text(
        "check_live_outbox_schema",
        "SELECT (SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_attribute a \
                 WHERE a.attrelid = to_regclass($1::text) AND a.attnum > 0 \
                   AND NOT a.attisdropped) AS columns, \
                (SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c \
                 WHERE c.conrelid = to_regclass($1::text) \
                   AND c.conname = 'perennial_app_outbox_kind_known') AS kind_check, \
                (SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c \
                 WHERE c.conrelid = to_regclass($1::text) \
                   AND c.conname = 'perennial_app_outbox_payload_length') AS payload_check, \
                (SELECT string_agg(a.attname, ',' ORDER BY a.attnum) FROM pg_attribute a \
                 WHERE a.attrelid = to_regclass($2::text) AND a.attnum > 0 \
                   AND NOT a.attisdropped) AS owner_columns"
            .to_owned(),
        &[ParameterType::Text, ParameterType::Text],
    )
}

/// What differs between the stored outbox table and the table of this build,
/// in the order: columns, call kinds, payload size, owner table. Pure.
pub(crate) fn outbox_schema_difference(facts: &OutboxSchemaFacts) -> Option<String> {
    let differences: Vec<String> = [
        ("columns", OUTBOX_COLUMNS, facts.columns.as_deref()),
        (
            "call kind check",
            OUTBOX_KIND_CHECK,
            facts.kind_check.as_deref(),
        ),
        (
            "payload size check",
            OUTBOX_PAYLOAD_CHECK,
            facts.payload_check.as_deref(),
        ),
        (
            "columns of perennial_app_outbox_owner",
            OUTBOX_OWNER_COLUMNS,
            facts.owner_columns.as_deref(),
        ),
    ]
    .into_iter()
    .filter(|(_, expected, found)| *found != Some(*expected))
    .map(|(what, expected, found)| format!("{what}: expected {expected}, found {found:?}"))
    .collect();
    match differences.is_empty() {
        true => None,
        false => Some(differences.join("; ")),
    }
}

/// The outbox table and its owner table, as the server holds them; `None` for
/// what the server does not have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboxSchemaFacts {
    columns: Option<String>,
    kind_check: Option<String>,
    payload_check: Option<String>,
    owner_columns: Option<String>,
}

/// Reads the columns and the two checks of the outbox table of `outbox`, and
/// the columns of its owner table.
pub(crate) async fn read_outbox_schema(
    pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<OutboxSchemaFacts, BrokerError> {
    let statement = outbox_schema_statement();
    let table = outbox_table_name(outbox);
    let owner_table = format!("{table}_owner");
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &statement, deadline).await?;
    let bound = statement.bind().value(&table).value(&owner_table).finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &statement)?;
    Ok(OutboxSchemaFacts {
        columns: column(&row, &statement, "columns")?,
        kind_check: column(&row, &statement, "kind_check")?,
        payload_check: column(&row, &statement, "payload_check")?,
        owner_columns: column(&row, &statement, "owner_columns")?,
    })
}

/// Whether the outbox table of `outbox` exists on `pool`.
async fn app_outbox_table_exists(
    pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<bool, OutboxError> {
    let check_table = &outbox.statements().check_table;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, check_table, deadline).await?;
    match query_on(&mut conn, log, &check_table.bind().finish(), deadline).await {
        Ok(_) => Ok(true),
        Err(failure) if failure.names_a_missing_object() => Ok(false),
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

/// What the install of an outbox did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutboxInstallState {
    /// The call created the outbox table and its queue index.
    Installed,
    /// The outbox table and its queue index were already those of this build.
    AlreadyCurrent,
}

/// Installs the outbox table and its queue index on `app_pool`, or reports
/// that they were already current. The databases must be distinct (not the
/// same perennial installation). A missing schema is left to the server: the
/// install does not create it. An existing table that is not this build's
/// table is refused without a write, and the detail says what to do. The outbox
/// then belongs to the installation of `perennial_pool` ([`take_outbox`]).
///
/// Errors: [`OutboxError::SeparateDatabaseIsEngineDatabase`] for one
/// installation id on both databases, [`OutboxError::AppOutboxSchemaOld`] for
/// an existing table that is not this build's table,
/// [`OutboxError::OutboxOfAnotherInstallation`] for a table that another
/// installation owns,
/// [`OutboxError::Broker`] or [`OutboxError::Installation`] for a failed read
/// or write (nothing committed).
pub(crate) async fn install_app_outbox(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<OutboxInstallState, OutboxError> {
    if let InstallationComparison::Same { installation_id } =
        compare_installations(perennial_pool, app_pool).await?
    {
        return Err(OutboxError::SeparateDatabaseIsEngineDatabase { installation_id });
    }
    let state = create_or_check_outbox(app_pool, outbox, log).await?;
    let owner = read_outbox_owner(app_pool, outbox, log).await?;
    take_outbox(perennial_pool, app_pool, outbox, owner, log).await?;
    Ok(state)
}

/// Creates the outbox of [`install_app_outbox`], or checks the table that is
/// there.
///
/// Errors: as [`install_app_outbox`], but for the owner of the outbox.
async fn create_or_check_outbox(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<OutboxInstallState, OutboxError> {
    if !app_outbox_table_exists(app_pool, outbox, log).await? {
        match ensure_app_outbox_schema(app_pool, outbox, log).await? {
            OutboxTableBefore::Missing => return Ok(OutboxInstallState::Installed),
            // Another install created the table after the look above.
            OutboxTableBefore::Present => {}
        }
    }
    let facts = read_outbox_schema(app_pool, outbox, log).await?;
    match outbox_schema_difference(&facts) {
        None => Ok(OutboxInstallState::AlreadyCurrent),
        Some(difference) => {
            let table = outbox_table_name(outbox);
            Err(OutboxError::AppOutboxSchemaOld {
                detail: format!(
                    "{table} is not the outbox table of this build ({difference}); pre-1.0 has no \
                     migration of the outbox table: drop the old table and call install_outbox again"
                ),
            })
        }
    }
}

/// Verifies that `app_pool` is a distinct database from `perennial_pool` (not
/// the same perennial installation), that the table of `outbox` is installed in
/// its schema, and that it belongs to no other installation
/// ([`verify_outbox_owner`]). Reads only.
pub(crate) async fn verify_separate_app_database(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> Result<(), OutboxError> {
    if let InstallationComparison::Same { installation_id } =
        compare_installations(perennial_pool, app_pool).await?
    {
        return Err(OutboxError::SeparateDatabaseIsEngineDatabase { installation_id });
    }

    match app_outbox_table_exists(app_pool, outbox, log).await? {
        true => verify_outbox_owner(perennial_pool, app_pool, outbox, log).await,
        false => Err(OutboxError::AppOutboxTableMissing),
    }
}

// ---------------------------------------------------------------------------
// Canonical binary payload & answer_detail codecs
// ---------------------------------------------------------------------------

pub(crate) fn encode_task_send_command_payload(
    item: &PreparedTaskSend,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    let mut buf = Vec::with_capacity(item.encoded_input.len() + 160);
    buf.push(COMMAND_PAYLOAD_VERSION);
    buf.push(CallerCommandKind::TaskSend.to_db_code() as u8);
    origin.write(&mut buf);
    write_prepared_task_send(&mut buf, item).map_err(|_| OutboxError::PayloadOverMaximum {
        actual_bytes: item.encoded_input.len(),
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    })?;
    if buf.is_empty() || buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    Ok(buf)
}

pub(crate) fn encode_task_rerun_command_payload(
    rerun: &TaskRerunCommandPayload,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    let mut buf = Vec::with_capacity(rerun.send.encoded_input.len() + 224);
    buf.push(COMMAND_PAYLOAD_VERSION);
    buf.push(CallerCommandKind::TaskRerun.to_db_code() as u8);
    origin.write(&mut buf);
    buf.extend_from_slice(rerun.source_task_run_id.as_bytes());
    write_opt_i16(&mut buf, rerun.source_retention_class_id);
    buf.extend_from_slice(rerun.rerun_root_task_run_id.as_bytes());
    write_prepared_task_send(&mut buf, &rerun.send).map_err(|_| {
        OutboxError::PayloadOverMaximum {
            actual_bytes: rerun.send.encoded_input.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        }
    })?;
    if buf.is_empty() || buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    Ok(buf)
}

pub(crate) fn encode_task_send_batch_command_payload(
    batch: &PreparedTaskSendBatch,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, OutboxError> {
    if batch.items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if batch.items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: batch.items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }
    let mut buf = Vec::with_capacity(batch.total_stored_bytes + batch.items.len() * 160);
    buf.push(COMMAND_PAYLOAD_VERSION);
    buf.push(CallerCommandKind::TaskSendBatch.to_db_code() as u8);
    origin.write(&mut buf);
    let count = u32::try_from(batch.items.len()).map_err(|_| OutboxError::PayloadOverMaximum {
        actual_bytes: batch.items.len(),
        limit_bytes: BATCH_ITEM_MAXIMUM,
    })?;
    buf.extend_from_slice(&count.to_be_bytes());
    for item in &batch.items {
        write_prepared_task_send(&mut buf, item).map_err(|_| OutboxError::PayloadOverMaximum {
            actual_bytes: batch.total_stored_bytes,
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        })?;
    }
    if buf.is_empty() || buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    Ok(buf)
}

pub(crate) fn decode_caller_command_payload(
    kind: CallerCommandKind,
    bytes: &[u8],
) -> Result<(DecodedCallerCommand, HeldCallOrigin), OutboxError> {
    let mut reader = BinaryReader::new(bytes, TextFormKind::OutcomeUnknown);
    let version = reader
        .read_u8()
        .map_err(|_| OutboxError::MalformedPayload {
            reason: "truncated payload version",
        })?;
    if version != COMMAND_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let inner_kind = reader
        .read_u8()
        .map_err(|_| OutboxError::MalformedPayload {
            reason: "truncated payload kind",
        })?;
    if i16::from(inner_kind) != kind.to_db_code() {
        return Err(OutboxError::MalformedPayload {
            reason: "payload kind does not match command row kind",
        });
    }
    let origin = HeldCallOrigin::read(&mut reader)?;

    let command =
        match kind {
            CallerCommandKind::TaskSend => {
                let send = read_prepared_task_send(&mut reader).map_err(|_| {
                    OutboxError::MalformedPayload {
                        reason: "invalid PreparedTaskSend payload",
                    }
                })?;
                reader.finish().map_err(|_| OutboxError::MalformedPayload {
                    reason: "trailing bytes in TaskSend payload",
                })?;
                DecodedCallerCommand::TaskSend(Box::new(send))
            }
            CallerCommandKind::TaskRerun => {
                let source_task_run_id =
                    reader
                        .read_uuid()
                        .map_err(|_| OutboxError::MalformedPayload {
                            reason: "truncated source_task_run_id in TaskRerun payload",
                        })?;
                let has_source_class =
                    reader
                        .read_u8()
                        .map_err(|_| OutboxError::MalformedPayload {
                            reason: "truncated source_retention_class_id flag in TaskRerun payload",
                        })?;
                let source_retention_class_id = match has_source_class {
                    0 => None,
                    1 => Some(
                        reader
                            .read_i16()
                            .map_err(|_| OutboxError::MalformedPayload {
                                reason: "truncated source_retention_class_id in TaskRerun payload",
                            })?,
                    ),
                    _ => {
                        return Err(OutboxError::MalformedPayload {
                            reason: "invalid source_retention_class_id flag in TaskRerun payload",
                        });
                    }
                };
                let rerun_root_task_run_id =
                    reader
                        .read_uuid()
                        .map_err(|_| OutboxError::MalformedPayload {
                            reason: "truncated rerun_root_task_run_id in TaskRerun payload",
                        })?;
                let send = read_prepared_task_send(&mut reader).map_err(|_| {
                    OutboxError::MalformedPayload {
                        reason: "invalid PreparedTaskSend in TaskRerun payload",
                    }
                })?;
                reader.finish().map_err(|_| OutboxError::MalformedPayload {
                    reason: "trailing bytes in TaskRerun payload",
                })?;
                DecodedCallerCommand::TaskRerun(Box::new(TaskRerunCommandPayload {
                    source_task_run_id,
                    source_retention_class_id,
                    rerun_root_task_run_id,
                    send,
                }))
            }
            CallerCommandKind::TaskSendBatch => {
                let count = usize::try_from(reader.read_u32().map_err(|_| {
                    OutboxError::MalformedPayload {
                        reason: "truncated TaskSendBatch item count",
                    }
                })?)
                .map_err(|_| OutboxError::MalformedPayload {
                    reason: "TaskSendBatch item count overflow",
                })?;
                if count == 0 || count > BATCH_ITEM_MAXIMUM {
                    return Err(OutboxError::MalformedPayload {
                        reason: "TaskSendBatch item count out of range",
                    });
                }
                let mut items = Vec::with_capacity(count);
                let mut total_stored_bytes: usize = 0;
                for _ in 0..count {
                    let item = read_prepared_task_send(&mut reader).map_err(|_| {
                        OutboxError::MalformedPayload {
                            reason: "invalid item in TaskSendBatch payload",
                        }
                    })?;
                    total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
                    items.push(item);
                }
                reader.finish().map_err(|_| OutboxError::MalformedPayload {
                    reason: "trailing bytes in TaskSendBatch payload",
                })?;
                DecodedCallerCommand::TaskSendBatch(PreparedTaskSendBatch {
                    items,
                    total_stored_bytes,
                })
            }
            CallerCommandKind::WorkflowStart
            | CallerCommandKind::Signal
            | CallerCommandKind::SignalOrStart
            | CallerCommandKind::WorkflowStartBatch
            | CallerCommandKind::WorkflowRerun => {
                return Err(OutboxError::MalformedPayload {
                    reason: "unsupported caller command kind for task payload decoder",
                })
            }
        };
    Ok((command, origin))
}

pub(crate) fn encode_applied_answer(
    kind: CallerCommandKind,
    answer: &SendTaskBatchAnswer,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = Vec::with_capacity(64);
    buf.push(ANSWER_DETAIL_VERSION);

    let code = match kind {
        CallerCommandKind::TaskSend => {
            let Some(item) = answer.items.first() else {
                return Err(OutboxError::CorruptCommandRecord {
                    reason: "single task send produced no outcome".to_owned(),
                });
            };
            match item {
                SendItemOutcome::Sent { task_run_id, .. } => {
                    buf.push(ANSWER_TAG_TASK_SENT);
                    buf.extend_from_slice(task_run_id.as_bytes());
                    CallerCommandAnswerCode::Applied
                }
                SendItemOutcome::Replayed {
                    task_run_id,
                    end_kind,
                    kept_until,
                } => {
                    buf.push(ANSWER_TAG_TASK_KEY_REPLAYED);
                    buf.extend_from_slice(task_run_id.as_bytes());
                    write_opt_i16(&mut buf, end_kind.stored_code());
                    write_opt_timestamp(&mut buf, *kept_until);
                    CallerCommandAnswerCode::KeyReplayed
                }
            }
        }
        CallerCommandKind::TaskSendBatch => {
            let item_count = u32::try_from(answer.items.len()).unwrap_or(BATCH_ITEM_MAXIMUM as u32);
            let mut sent_count: u32 = 0;
            let mut replayed_count: u32 = 0;
            for item in &answer.items {
                match item {
                    SendItemOutcome::Sent { .. } => sent_count = sent_count.saturating_add(1),
                    SendItemOutcome::Replayed { .. } => {
                        replayed_count = replayed_count.saturating_add(1);
                    }
                }
            }
            buf.push(ANSWER_TAG_TASK_BATCH_APPLIED);
            buf.extend_from_slice(&item_count.to_be_bytes());
            buf.extend_from_slice(&sent_count.to_be_bytes());
            buf.extend_from_slice(&replayed_count.to_be_bytes());
            for item in &answer.items {
                match item {
                    SendItemOutcome::Sent { task_run_id, .. } => {
                        buf.push(0);
                        buf.extend_from_slice(task_run_id.as_bytes());
                    }
                    SendItemOutcome::Replayed { task_run_id, .. } => {
                        buf.push(1);
                        buf.extend_from_slice(task_run_id.as_bytes());
                    }
                }
            }
            CallerCommandAnswerCode::Applied
        }
        CallerCommandKind::WorkflowStart
        | CallerCommandKind::Signal
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::SignalOrStart
        | CallerCommandKind::WorkflowStartBatch
        | CallerCommandKind::WorkflowRerun => {
            return Err(OutboxError::CorruptCommandRecord {
                reason: format!("unsupported command kind {kind:?} for task answer encoding"),
            });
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

pub(crate) fn encode_task_rerun_applied_answer(
    source_task_run_id: Uuid,
    rerun_root_task_run_id: Uuid,
    item: &SendItemOutcome,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = Vec::with_capacity(64);
    buf.push(ANSWER_DETAIL_VERSION);
    let code = match item {
        SendItemOutcome::Sent { task_run_id, .. } => {
            buf.push(ANSWER_TAG_TASK_RERUN_APPLIED);
            buf.extend_from_slice(task_run_id.as_bytes());
            buf.extend_from_slice(source_task_run_id.as_bytes());
            buf.extend_from_slice(rerun_root_task_run_id.as_bytes());
            CallerCommandAnswerCode::Applied
        }
        SendItemOutcome::Replayed {
            task_run_id,
            end_kind,
            kept_until,
        } => {
            buf.push(ANSWER_TAG_TASK_KEY_REPLAYED);
            buf.extend_from_slice(task_run_id.as_bytes());
            write_opt_i16(&mut buf, end_kind.stored_code());
            write_opt_timestamp(&mut buf, *kept_until);
            CallerCommandAnswerCode::KeyReplayed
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

pub(crate) fn encode_refused_answer(
    refusal: &CallRefusedAtApply,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = Vec::with_capacity(64);
    buf.push(ANSWER_DETAIL_VERSION);
    buf.push(ANSWER_TAG_REFUSED);
    buf.push(refusal.stored_tag());

    match refusal {
        CallRefusedAtApply::KeyConflict {
            item_index,
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
        } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            buf.extend_from_slice(key_digest.as_bytes());
            buf.extend_from_slice(existing_task_run_id.as_bytes());
            write_opt_i16(&mut buf, existing_end_kind.stored_code());
            write_opt_timestamp(&mut buf, *kept_until);
        }
        CallRefusedAtApply::RunLimitFull {
            item_index,
            run_limit_id,
            limit_key_digest,
        } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            buf.extend_from_slice(&run_limit_id.to_be_bytes());
            buf.extend_from_slice(limit_key_digest.as_bytes());
        }
        CallRefusedAtApply::IdRangeClosed {
            item_index,
            retention_class_id,
            range_id,
        } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            buf.extend_from_slice(&retention_class_id.to_be_bytes());
            buf.extend_from_slice(&range_id.to_be_bytes());
        }
        CallRefusedAtApply::TaskRunIdConflict { task_run_id } => {
            buf.extend_from_slice(task_run_id.as_bytes());
        }
        CallRefusedAtApply::DeployRefused { item_index, code } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            write_short_ascii(&mut buf, code.as_str());
        }
        CallRefusedAtApply::InvalidCallRefused { item_index, code } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            write_short_ascii(&mut buf, code.as_str());
        }
        CallRefusedAtApply::PayloadMalformed => {}
        CallRefusedAtApply::RerunSourceCompleted { source_task_run_id } => {
            buf.extend_from_slice(source_task_run_id.as_bytes());
        }
        CallRefusedAtApply::RerunSourceNotEnded { source_task_run_id } => {
            buf.extend_from_slice(source_task_run_id.as_bytes());
        }
        CallRefusedAtApply::RunNotFound { target_id } => {
            buf.extend_from_slice(target_id.as_bytes());
        }
        CallRefusedAtApply::RunDroppedByRetention { target_id }
        | CallRefusedAtApply::RunDroppedOutsideRetention { target_id } => {
            buf.extend_from_slice(target_id.as_bytes());
        }
        CallRefusedAtApply::RunNotFoundMayStillCommit { target_id } => {
            buf.extend_from_slice(target_id.as_bytes());
        }
        CallRefusedAtApply::RunOfAnotherDefinition { target_id } => {
            buf.extend_from_slice(target_id.as_bytes());
        }
        CallRefusedAtApply::ValueErased { root } => {
            let kind: u8 = match root {
                crate::core::value_codec::CodecRoot::TaskRun(_) => 1,
                crate::core::value_codec::CodecRoot::WorkflowRun(_) => 2,
                crate::core::value_codec::CodecRoot::Schedule(_) => 3,
                crate::core::value_codec::CodecRoot::HeldCall(_) => 4,
            };
            buf.push(kind);
            buf.extend_from_slice(root.uuid().as_bytes());
        }
        CallRefusedAtApply::Signal(refusal) => {
            held_signal_answers::write_signal_refusal(&mut buf, refusal);
        }
        CallRefusedAtApply::RerunSourceIsChild {
            root_workflow_run_id,
        } => {
            buf.extend_from_slice(root_workflow_run_id.as_bytes());
        }
        CallRefusedAtApply::WorkflowKeyConflict {
            item_index,
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
        } => {
            buf.extend_from_slice(&item_index.to_be_bytes());
            buf.extend_from_slice(key_digest.as_bytes());
            buf.extend_from_slice(existing_workflow_run_id.as_bytes());
            write_opt_i16(&mut buf, existing_end_kind.stored_code());
            write_opt_timestamp(&mut buf, *kept_until);
        }
        CallRefusedAtApply::WorkflowRunIdConflict { workflow_run_id } => {
            buf.extend_from_slice(workflow_run_id.as_bytes());
        }
    }

    if buf.len() > COMMAND_ANSWER_DETAIL_MAXIMUM {
        return Err(OutboxError::AnswerDetailOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: COMMAND_ANSWER_DETAIL_MAXIMUM,
        });
    }
    Ok((CallerCommandAnswerCode::Refused, buf))
}

pub(crate) fn decode_command_answer(
    kind: CallerCommandKind,
    answer_code: i16,
    detail: Option<&[u8]>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let code = CallerCommandAnswerCode::from_db_code(answer_code).ok_or_else(|| {
        OutboxError::CorruptCommandRecord {
            reason: format!("unknown caller command answer code {answer_code}"),
        }
    })?;
    let bytes = detail.ok_or_else(|| OutboxError::CorruptCommandRecord {
        reason: format!("missing answer_detail for {kind:?} answer {code:?}"),
    })?;

    let mut reader = BinaryReader::new(bytes, TextFormKind::HeldCall);
    let version = reader
        .read_u8()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated answer_detail version".to_owned(),
        })?;
    if version != ANSWER_DETAIL_VERSION {
        return Err(OutboxError::CorruptCommandRecord {
            reason: format!("unsupported answer_detail version {version}"),
        });
    }
    let tag = reader
        .read_u8()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated answer_detail tag".to_owned(),
        })?;

    let outcome = match (code, tag) {
        (CallerCommandAnswerCode::Applied, ANSWER_TAG_TASK_SENT) => {
            let task_run_id = read_uuid_detail(&mut reader)?;
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent { task_run_id })
        }
        (CallerCommandAnswerCode::Applied, ANSWER_TAG_TASK_RERUN_APPLIED) => {
            let new_task_run_id = read_uuid_detail(&mut reader)?;
            let source_task_run_id = read_uuid_detail(&mut reader)?;
            let rerun_root_task_run_id = read_uuid_detail(&mut reader)?;
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
                new_task_run_id,
                source_task_run_id,
                rerun_root_task_run_id,
            })
        }
        (CallerCommandAnswerCode::KeyReplayed, ANSWER_TAG_TASK_KEY_REPLAYED) => {
            let task_run_id = read_uuid_detail(&mut reader)?;
            let end_kind = read_replayed_end_detail(&mut reader)?;
            let kept_until = read_opt_timestamp_detail(&mut reader)?;
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed {
                task_run_id,
                end_kind,
                kept_until,
            })
        }
        (CallerCommandAnswerCode::Applied, ANSWER_TAG_TASK_BATCH_APPLIED) => {
            let item_count = read_u32_detail(&mut reader)?;
            let sent_count = read_u32_detail(&mut reader)?;
            let replayed_count = read_u32_detail(&mut reader)?;
            let count =
                usize::try_from(item_count).map_err(|_| OutboxError::CorruptCommandRecord {
                    reason: "batch item_count overflow".to_owned(),
                })?;
            if count > MAX_INLINE_BATCH_ANSWER_ITEMS {
                return Err(OutboxError::CorruptCommandRecord {
                    reason: "batch answer item count exceeds bound".to_owned(),
                });
            }
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                let replayed = match read_u8_detail(&mut reader)? {
                    0 => false,
                    1 => true,
                    other => {
                        return Err(OutboxError::CorruptCommandRecord {
                            reason: format!("invalid replayed flag {other}"),
                        });
                    }
                };
                let task_run_id = read_uuid_detail(&mut reader)?;
                items.push(BatchAppliedItem {
                    task_run_id,
                    replayed,
                });
            }
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
                item_count,
                sent_count,
                replayed_count,
                items,
            })
        }
        (CallerCommandAnswerCode::Applied, held_workflow_calls::ANSWER_TAG_WORKFLOW_STARTED) => {
            held_workflow_calls::read_workflow_started(&mut reader)?
        }
        (
            CallerCommandAnswerCode::KeyReplayed,
            held_workflow_calls::ANSWER_TAG_WORKFLOW_KEY_REPLAYED,
        ) => held_workflow_calls::read_workflow_key_replayed(&mut reader)?,
        (
            CallerCommandAnswerCode::Applied,
            held_workflow_calls::ANSWER_TAG_WORKFLOW_BATCH_APPLIED,
        ) => held_workflow_calls::read_workflow_batch_applied(&mut reader)?,
        (
            CallerCommandAnswerCode::Applied,
            held_workflow_reruns::ANSWER_TAG_WORKFLOW_RERUN_STARTED,
        ) => held_workflow_reruns::read_workflow_rerun_started(&mut reader)?,
        (
            CallerCommandAnswerCode::KeyReplayed,
            held_workflow_reruns::ANSWER_TAG_WORKFLOW_RERUN_KEY_REPLAYED,
        ) => held_workflow_reruns::read_workflow_rerun_key_replayed(&mut reader)?,
        (CallerCommandAnswerCode::Applied, held_signal_answers::ANSWER_TAG_SIGNAL_SENT) => {
            held_signal_answers::read_signal_sent(&mut reader)?
        }
        (
            CallerCommandAnswerCode::Applied,
            held_signal_answers::ANSWER_TAG_RUN_STARTED_WITH_SIGNAL,
        ) => held_signal_answers::read_run_started_with_signal(&mut reader)?,
        (CallerCommandAnswerCode::Applied, held_signal_answers::ANSWER_TAG_SIGNALED_OPEN_RUN) => {
            held_signal_answers::read_signaled_open_run(&mut reader)?
        }
        (CallerCommandAnswerCode::Refused, ANSWER_TAG_REFUSED) => {
            let refusal_tag = read_u8_detail(&mut reader)?;
            let refusal = match refusal_tag {
                REFUSAL_TAG_KEY_CONFLICT => CallRefusedAtApply::KeyConflict {
                    item_index: read_u32_detail(&mut reader)?,
                    key_digest: read_uuid_detail(&mut reader)?,
                    existing_task_run_id: read_uuid_detail(&mut reader)?,
                    existing_end_kind: read_replayed_end_detail(&mut reader)?,
                    kept_until: read_opt_timestamp_detail(&mut reader)?,
                },
                REFUSAL_TAG_RUN_LIMIT_FULL => CallRefusedAtApply::RunLimitFull {
                    item_index: read_u32_detail(&mut reader)?,
                    run_limit_id: read_i32_detail(&mut reader)?,
                    limit_key_digest: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_ID_RANGE_CLOSED => CallRefusedAtApply::IdRangeClosed {
                    item_index: read_u32_detail(&mut reader)?,
                    retention_class_id: read_i16_detail(&mut reader)?,
                    range_id: read_i32_detail(&mut reader)?,
                },
                REFUSAL_TAG_TASK_RUN_ID_CONFLICT => CallRefusedAtApply::TaskRunIdConflict {
                    task_run_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_DEPLOY => {
                    let item_index = read_u32_detail(&mut reader)?;
                    let raw = read_short_ascii_detail(&mut reader)?;
                    let deploy_code = DeployCode::from_str_code(&raw).ok_or_else(|| {
                        OutboxError::CorruptCommandRecord {
                            reason: format!("unknown DeployCode {raw:?} in answer_detail"),
                        }
                    })?;
                    CallRefusedAtApply::DeployRefused {
                        item_index,
                        code: deploy_code,
                    }
                }
                REFUSAL_TAG_INVALID_CALL => {
                    let item_index = read_u32_detail(&mut reader)?;
                    let raw = read_short_ascii_detail(&mut reader)?;
                    let invalid_code = InvalidCallCode::from_str_code(&raw).ok_or_else(|| {
                        OutboxError::CorruptCommandRecord {
                            reason: format!("unknown InvalidCallCode {raw:?} in answer_detail"),
                        }
                    })?;
                    CallRefusedAtApply::InvalidCallRefused {
                        item_index,
                        code: invalid_code,
                    }
                }
                REFUSAL_TAG_PAYLOAD_MALFORMED => CallRefusedAtApply::PayloadMalformed,
                REFUSAL_TAG_RERUN_SOURCE_COMPLETED => CallRefusedAtApply::RerunSourceCompleted {
                    source_task_run_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_RERUN_SOURCE_NOT_ENDED => CallRefusedAtApply::RerunSourceNotEnded {
                    source_task_run_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_RERUN_SOURCE_IS_CHILD => CallRefusedAtApply::RerunSourceIsChild {
                    root_workflow_run_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_RUN_NOT_FOUND => CallRefusedAtApply::RunNotFound {
                    target_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_RUN_DROPPED_BY_RETENTION => CallRefusedAtApply::RunDroppedByRetention {
                    target_id: read_uuid_detail(&mut reader)?,
                },
                REFUSAL_TAG_RUN_DROPPED_OUTSIDE_RETENTION => {
                    CallRefusedAtApply::RunDroppedOutsideRetention {
                        target_id: read_uuid_detail(&mut reader)?,
                    }
                }
                REFUSAL_TAG_RUN_NOT_FOUND_MAY_STILL_COMMIT => {
                    CallRefusedAtApply::RunNotFoundMayStillCommit {
                        target_id: read_uuid_detail(&mut reader)?,
                    }
                }
                REFUSAL_TAG_RUN_OF_ANOTHER_DEFINITION => {
                    CallRefusedAtApply::RunOfAnotherDefinition {
                        target_id: read_uuid_detail(&mut reader)?,
                    }
                }
                REFUSAL_TAG_VALUE_ERASED => {
                    let kind = read_u8_detail(&mut reader)?;
                    let id = read_uuid_detail(&mut reader)?;
                    let root = match kind {
                        1 => crate::core::value_codec::CodecRoot::task_run(id),
                        2 => crate::core::value_codec::CodecRoot::workflow_run(id),
                        3 => crate::core::value_codec::CodecRoot::Schedule(id),
                        4 => crate::core::value_codec::CodecRoot::HeldCall(id),
                        other => {
                            return Err(OutboxError::CorruptCommandRecord {
                                reason: format!("unknown codec root kind {other}"),
                            });
                        }
                    };
                    CallRefusedAtApply::ValueErased { root }
                }
                REFUSAL_TAG_SIGNAL => CallRefusedAtApply::Signal(
                    held_signal_answers::read_signal_refusal(&mut reader)?,
                ),
                REFUSAL_TAG_WORKFLOW_KEY_CONFLICT => CallRefusedAtApply::WorkflowKeyConflict {
                    item_index: read_u32_detail(&mut reader)?,
                    key_digest: read_uuid_detail(&mut reader)?,
                    existing_workflow_run_id: read_uuid_detail(&mut reader)?,
                    existing_end_kind: read_replayed_end_detail(&mut reader)?,
                    kept_until: read_opt_timestamp_detail(&mut reader)?,
                },
                REFUSAL_TAG_WORKFLOW_RUN_ID_CONFLICT => CallRefusedAtApply::WorkflowRunIdConflict {
                    workflow_run_id: read_uuid_detail(&mut reader)?,
                },
                other => {
                    return Err(OutboxError::CorruptCommandRecord {
                        reason: format!("unknown refusal tag {other}"),
                    });
                }
            };
            CallAnswerOutcome::RefusedAtApply(refusal)
        }
        (other_code, other_tag) => {
            return Err(OutboxError::CorruptCommandRecord {
                reason: format!(
                    "mismatched answer code {other_code:?} and detail tag {other_tag} for {kind:?}"
                ),
            });
        }
    };

    reader
        .finish()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "trailing bytes in answer_detail".to_owned(),
        })?;
    Ok(outcome)
}

fn write_opt_i16(buf: &mut Vec<u8>, value: Option<i16>) {
    match value {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            buf.extend_from_slice(&v.to_be_bytes());
        }
    }
}

fn write_opt_timestamp(buf: &mut Vec<u8>, value: Option<DateTime<Utc>>) {
    match value {
        None => buf.push(0),
        Some(ts) => {
            buf.push(1);
            buf.extend_from_slice(&ts.timestamp_micros().to_be_bytes());
        }
    }
}

fn write_short_ascii(buf: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    let len = u16::try_from(bytes.len()).unwrap_or(u16::MAX);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&bytes[..usize::from(len)]);
}

fn read_u8_detail(reader: &mut BinaryReader<'_>) -> Result<u8, OutboxError> {
    reader
        .read_u8()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated u8 in answer_detail".to_owned(),
        })
}

fn read_i16_detail(reader: &mut BinaryReader<'_>) -> Result<i16, OutboxError> {
    reader
        .read_i16()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated i16 in answer_detail".to_owned(),
        })
}

fn read_i32_detail(reader: &mut BinaryReader<'_>) -> Result<i32, OutboxError> {
    reader
        .read_i32()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated i32 in answer_detail".to_owned(),
        })
}

fn read_u32_detail(reader: &mut BinaryReader<'_>) -> Result<u32, OutboxError> {
    reader
        .read_u32()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated u32 in answer_detail".to_owned(),
        })
}

fn read_uuid_detail(reader: &mut BinaryReader<'_>) -> Result<Uuid, OutboxError> {
    reader
        .read_uuid()
        .map_err(|_| OutboxError::CorruptCommandRecord {
            reason: "truncated uuid in answer_detail".to_owned(),
        })
}

/// Reads the stored end of a replayed run; a code outside `RunEndKind` is a
/// corrupt command record.
pub(super) fn read_replayed_end_detail(
    reader: &mut BinaryReader<'_>,
) -> Result<ReplayedRunEnd, OutboxError> {
    let code = read_opt_i16_detail(reader)?;
    ReplayedRunEnd::from_stored_code(code).map_err(|UnknownRunEndCode(raw)| {
        OutboxError::CorruptCommandRecord {
            reason: format!("unknown replayed run end_kind {raw} in answer_detail"),
        }
    })
}

fn read_opt_i16_detail(reader: &mut BinaryReader<'_>) -> Result<Option<i16>, OutboxError> {
    match read_u8_detail(reader)? {
        0 => Ok(None),
        1 => Ok(Some(read_i16_detail(reader)?)),
        other => Err(OutboxError::CorruptCommandRecord {
            reason: format!("invalid optional i16 tag {other}"),
        }),
    }
}

fn read_opt_timestamp_detail(
    reader: &mut BinaryReader<'_>,
) -> Result<Option<DateTime<Utc>>, OutboxError> {
    match read_u8_detail(reader)? {
        0 => Ok(None),
        1 => {
            let micros = reader
                .read_i64()
                .map_err(|_| OutboxError::CorruptCommandRecord {
                    reason: "truncated timestamp in answer_detail".to_owned(),
                })?;
            let ts = Utc.timestamp_micros(micros).single().ok_or_else(|| {
                OutboxError::CorruptCommandRecord {
                    reason: "out-of-range timestamp in answer_detail".to_owned(),
                }
            })?;
            Ok(Some(ts))
        }
        other => Err(OutboxError::CorruptCommandRecord {
            reason: format!("invalid optional timestamp tag {other}"),
        }),
    }
}

fn read_short_ascii_detail(reader: &mut BinaryReader<'_>) -> Result<String, OutboxError> {
    let len = usize::from(
        reader
            .read_u16()
            .map_err(|_| OutboxError::CorruptCommandRecord {
                reason: "truncated code length in answer_detail".to_owned(),
            })?,
    );
    let mut raw = Vec::with_capacity(len);
    for _ in 0..len {
        raw.push(read_u8_detail(reader)?);
    }
    String::from_utf8(raw).map_err(|_| OutboxError::CorruptCommandRecord {
        reason: "non-UTF-8 closed code in answer_detail".to_owned(),
    })
}

// ---------------------------------------------------------------------------
// External driver single-statement builders (CallerStatement)
// ---------------------------------------------------------------------------

/// Builds the single `CallerStatement` that inserts a command into the table
/// of `outbox` (in its schema) on a separate app database under the shared
/// `LOCK_NS_APP_OUTBOX_CALL` advisory lock, with the NOTIFY of a relay that
/// listens ([`OutboxNotice`]).
pub fn app_outbox_insert_statement(
    outbox: &AppOutbox,
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: Vec<u8>,
) -> Result<CallerStatement, OutboxError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id });
    }
    if payload.is_empty() || payload.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: payload.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    let mut values = vec![
        StatementValue::Int4(LOCK_NS_APP_OUTBOX_CALL),
        StatementValue::Uuid(command_id),
        StatementValue::Int2(kind.to_db_code()),
        StatementValue::Bytea(payload),
    ];
    match outbox.notice() {
        OutboxNotice::NoNotice => {}
        OutboxNotice::NotifyAtCommit => values.extend([
            StatementValue::Text(APP_OUTBOX_NOTICE_CHANNEL.to_owned()),
            StatementValue::Text(outbox.database().as_str().to_owned()),
        ]),
    }
    let stmt = CallerStatement::new(
        &outbox.statements().insert,
        values,
        APP_OUTBOX_INSERT_COLUMNS,
    )?;
    Ok(stmt)
}

/// The range ids that the admission of a held call refused.
///
/// The insert statement writes the row exactly when no range is refused, so
/// a refused insert lists at least one range id. Pure.
///
/// Errors: [`OutboxError::CorruptCommandRecord`] when the column is missing,
/// lists no range id, or lists a text that is not a range id.
pub(crate) fn refused_range_ids(not_open: Option<&str>) -> Result<Vec<i32>, OutboxError> {
    let csv = not_open.ok_or_else(|| OutboxError::CorruptCommandRecord {
        reason: "the held insert was refused and its not_open_ranges column is missing".to_owned(),
    })?;
    let ids = csv
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse::<i32>()
                .map_err(|err| OutboxError::CorruptCommandRecord {
                    reason: format!("range admission listed {part:?}: {err}"),
                })
        })
        .collect::<Result<Vec<i32>, OutboxError>>()?;
    match ids.is_empty() {
        true => Err(OutboxError::CorruptCommandRecord {
            reason: "the held insert was refused and the admission listed no range id".to_owned(),
        }),
        false => Ok(ids),
    }
}

/// Builds the single `CallerStatement` that admits any period ranges, inserts a
/// held command (`state = 1`) into `perennial_caller_commands`, and owes a relay
/// notice on the Perennial database.
pub fn held_caller_command_statement(
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: Vec<u8>,
    period_range_ids: &[i32],
) -> Result<CallerStatement, OutboxError> {
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id });
    }
    if payload.is_empty() || payload.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(OutboxError::PayloadOverMaximum {
            actual_bytes: payload.len(),
            limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
        });
    }
    let range_csv = format_range_ids_csv(period_range_ids);
    let range_param = match range_csv {
        Some(csv) => StatementValue::Text(csv),
        None => StatementValue::Null(CallerType::Text),
    };
    let stmt = CallerStatement::new(
        &HELD_CALLER_COMMAND_INSERT,
        vec![
            StatementValue::Uuid(command_id),
            StatementValue::Int2(kind.to_db_code()),
            StatementValue::Bytea(payload),
            range_param,
            StatementValue::Text(RELAY_NOTICE_CHANNEL.to_owned()),
            StatementValue::Text(RELAY_NOTICE_PAYLOAD.to_owned()),
        ],
        HELD_CALLER_COMMAND_COLUMNS,
    )?;
    Ok(stmt)
}

#[cfg(test)]
/// The caller statements of the held caller command and the separate app
/// database outbox, for the declared-column check of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    use crate::core::history::rerun::RowShape;
    let build = |statement: &TypedStatement, columns: &'static [CallerColumn], shape: RowShape| {
        crate::core::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    let database =
        crate::core::config::app_databases::AppDatabaseName::parse("caller_column_check")
            .expect("a valid app database name");
    let schema = crate::core::config::app_databases::OutboxSchema::public();
    let mut statements = vec![build(
        &HELD_CALLER_COMMAND_INSERT,
        HELD_CALLER_COMMAND_COLUMNS,
        RowShape::One,
    )];
    for notice in [OutboxNotice::NoNotice, OutboxNotice::NotifyAtCommit] {
        let outbox = AppOutbox::new(database.clone(), schema.clone(), notice);
        statements.push(build(
            &outbox.statements().insert,
            APP_OUTBOX_INSERT_COLUMNS,
            RowShape::One,
        ));
    }
    statements.extend(held_workflow_calls::caller_statements_for_column_check());
    statements
}

fn format_range_ids_csv(range_ids: &[i32]) -> Option<String> {
    let sorted: BTreeSet<i32> = range_ids.iter().copied().collect();
    if sorted.is_empty() {
        return None;
    }
    let parts: Vec<String> = sorted.into_iter().map(|id| id.to_string()).collect();
    Some(parts.join(","))
}

// ---------------------------------------------------------------------------
// Same-DB caller transaction paths
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Separate app-database outbox paths
// ---------------------------------------------------------------------------

/// Inserts one call into the table of `outbox` in the caller's open
/// transaction `app_tx`, under the shared call lock, with the NOTIFY of a
/// relay that listens (delivered at the caller's commit). Commits nothing.
///
/// Errors: [`OutboxError::Broker`] for a failed statement.
async fn insert_into_app_outbox(
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    outbox: &AppOutbox,
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<(), OutboxError> {
    let insert = &outbox.statements().insert;
    let lock_ns = LOCK_NS_APP_OUTBOX_CALL;
    let kind_code = kind.to_db_code();
    let database = outbox.database().as_str();
    let bound = insert
        .bind()
        .value(&lock_ns)
        .value(&command_id)
        .value(&kind_code)
        .value(&payload);
    let bound = match outbox.notice() {
        OutboxNotice::NoNotice => bound,
        OutboxNotice::NotifyAtCommit => bound.value(&APP_OUTBOX_NOTICE_CHANNEL).value(&database),
    };
    let rows = query_in(app_tx, log, &bound.finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let _row = one_row(rows, insert).map_err(BrokerError::from)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// call_answer: same-DB and separate app-DB resolution
// ---------------------------------------------------------------------------

/// Resolves the outcome of a same-database caller-transaction call (either
/// inline or held in `perennial_caller_commands`).
///
/// With no committed record, a held call that names its caller transaction is
/// answered by the status of that transaction. An open transaction goes on with
/// the order below. So does a transaction id that the server never gave, and
/// its [`CallAnswerOutcome::NotCommittedYet`] is
/// [`CallAnswerOutcome::NotCommitted`], because no open transaction has the id.
///
/// Classification order when no committed record is found:
/// 1. Any period partition range in state `3` (detaching), `4` (dropped), `5`
///    (pinned), or closed with `purged_at IS NOT NULL` ->
///    [`CallAnswerOutcome::OutcomeUnknowable`].
/// 2. For held calls only: `perennial_uuid_time(command_id) - MAX_CLIENT_CLOCK_SKEW_SECS`
///    older than `perennial_sweep_marks.deleted_below` (`record_kind = 1`) ->
///    [`CallAnswerOutcome::OutcomeUnknowable`].
/// 3. Any period partition range in state `2` (closed) with `purged_at IS NULL`
///    -> [`CallAnswerOutcome::NotCommitted`].
/// 4. Otherwise (open period range or forever-only retention class) ->
///    [`CallAnswerOutcome::NotCommittedYet`].
pub(crate) async fn call_answer_perennial(
    perennial_pool: &CorePool,
    log: StatementLog,
    expected_database: &AppDatabaseName,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    call.verify_app_database(expected_database)?;
    if !is_client_uuid7(call.command_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: call.command_id,
        });
    }
    if call.run_entries.is_empty() || call.run_entries.len() > BATCH_ITEM_MAXIMUM {
        return Err(OutboxError::CorruptCommandRecord {
            reason: "held call run_entries count out of range".to_owned(),
        });
    }

    match (call.storage, call.verb.kind()) {
        (DeferredCallStorage::SameDbInline, CallerCommandKind::WorkflowRerun) => {
            held_workflow_reruns::call_answer_inline_workflow_rerun(perennial_pool, log, call).await
        }
        (
            DeferredCallStorage::SameDbInline,
            CallerCommandKind::WorkflowStart
            | CallerCommandKind::Signal
            | CallerCommandKind::TaskSend
            | CallerCommandKind::TaskRerun
            | CallerCommandKind::SignalOrStart
            | CallerCommandKind::WorkflowStartBatch
            | CallerCommandKind::TaskSendBatch,
        ) => call_answer_perennial_inline(perennial_pool, log, call).await,
        (DeferredCallStorage::SameDbHeld, _) => {
            call_answer_perennial_held(perennial_pool, log, call).await
        }
        (DeferredCallStorage::SeparateAppOutbox, _) => Err(OutboxError::CallStorageMismatch {
            expected: DeferredCallStorage::SameDbHeld,
            actual: DeferredCallStorage::SeparateAppOutbox,
        }),
    }
}

async fn call_answer_perennial_inline(
    perennial_pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    let entries = call.located_entries()?;
    let (first_run_id, first_class_id) = entries[0];
    let item_indexes: Vec<i32> = (0..entries.len()).map(item_index_i32).collect();
    let class_ids: Vec<i16> = entries.iter().map(|(_, c)| *c).collect();
    let run_ids: Vec<Uuid> = entries.iter().map(|(id, _)| *id).collect();

    let deadline = perennial_pool.caller_work_deadline();
    let mut conn = checkout_batch(perennial_pool, &PROBE_PERENNIAL_INLINE_CALL, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &PROBE_PERENNIAL_INLINE_CALL
            .bind()
            .value(&first_class_id)
            .value(&first_run_id)
            .value(&item_indexes)
            .value(&class_ids)
            .value(&run_ids)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let Some(first_row) = rows.first() else {
        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: PROBE_PERENNIAL_INLINE_CALL.name(),
            reason: "inline call probe returned zero rows".to_owned(),
        })
        .into());
    };

    let found: bool =
        column(first_row, &PROBE_PERENNIAL_INLINE_CALL, "found").map_err(BrokerError::from)?;
    if found {
        wait_for_replication_on(&mut conn, log, deadline).await?;
        let outcome = match call.verb.kind() {
            CallerCommandKind::TaskSend => AppliedCommandOutcome::TaskSent {
                task_run_id: first_run_id,
            },
            CallerCommandKind::TaskRerun => {
                let source_task_run_id: Option<Uuid> = column(
                    first_row,
                    &PROBE_PERENNIAL_INLINE_CALL,
                    "rerun_of_task_run_id",
                )
                .map_err(BrokerError::from)?;
                let rerun_root_task_run_id: Option<Uuid> = column(
                    first_row,
                    &PROBE_PERENNIAL_INLINE_CALL,
                    "rerun_root_task_run_id",
                )
                .map_err(BrokerError::from)?;
                let (Some(src), Some(root)) = (source_task_run_id, rerun_root_task_run_id) else {
                    return Err(OutboxError::CorruptCommandRecord {
                        reason: "inline rerun task_runs row missing rerun lineage columns"
                            .to_owned(),
                    });
                };
                AppliedCommandOutcome::TaskRerunApplied {
                    new_task_run_id: first_run_id,
                    source_task_run_id: src,
                    rerun_root_task_run_id: root,
                }
            }
            CallerCommandKind::TaskSendBatch => {
                // A batch holds at most `BATCH_ITEM_MAXIMUM` items.
                let count = u32::try_from(entries.len()).unwrap_or_else(|_| {
                    panic!(
                        "the held batch holds {} items, above u32::MAX",
                        entries.len()
                    )
                });
                let items = entries
                    .iter()
                    .map(|(task_run_id, _)| BatchAppliedItem {
                        task_run_id: *task_run_id,
                        replayed: false,
                    })
                    .collect();
                AppliedCommandOutcome::TaskBatchApplied {
                    item_count: count,
                    sent_count: count,
                    replayed_count: 0,
                    items,
                }
            }
            other @ (CallerCommandKind::WorkflowStart
            | CallerCommandKind::Signal
            | CallerCommandKind::SignalOrStart
            | CallerCommandKind::WorkflowStartBatch
            | CallerCommandKind::WorkflowRerun) => {
                return Err(OutboxError::CorruptCommandRecord {
                    reason: format!("unsupported inline command kind {other:?}"),
                });
            }
        };
        return Ok(CallAnswerOutcome::Applied(outcome));
    }

    classify_absent_partition_ranges(
        &mut conn,
        log,
        &rows,
        &PROBE_PERENNIAL_INLINE_CALL,
        RecordOfCall::RunRow,
        None,
        deadline,
    )
    .await
}

/// Reads the command row of the held call `call`, with the ranges of its runs:
/// one row for each run, each with the columns of the command row.
///
/// Errors: [`OutboxError::Broker`] for a failed statement, and
/// [`OutboxError::CorruptCommandRecord`] for a call whose runs have no class.
async fn probe_held_call(
    conn: &mut PooledConnection,
    log: StatementLog,
    call: &DeferredCallRecord,
    deadline: WorkDeadline,
) -> Result<Vec<tokio_postgres::Row>, OutboxError> {
    let entries = call.located_entries()?;
    let item_indexes: Vec<i32> = (0..entries.len()).map(item_index_i32).collect();
    let class_ids: Vec<i16> = entries.iter().map(|(_, c)| *c).collect();
    let run_ids: Vec<Uuid> = entries.iter().map(|(id, _)| *id).collect();
    let rows = query_on(
        conn,
        log,
        &PROBE_PERENNIAL_HELD_CALL
            .bind()
            .value(&call.command_id)
            .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
            .value(&item_indexes)
            .value(&class_ids)
            .value(&run_ids)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(rows)
}

/// The first row of a held call probe: the columns of the command row.
fn first_probe_row(rows: &[tokio_postgres::Row]) -> Result<&tokio_postgres::Row, OutboxError> {
    rows.first().ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: PROBE_PERENNIAL_HELD_CALL.name(),
            reason: "held call probe returned zero rows".to_owned(),
        })
        .into()
    })
}

/// The answer that the command row of the held call `call` gives, from a probe
/// row of [`probe_held_call`]; `None` when the probe found no command row.
///
/// Errors: a row that breaks its table's rules
/// ([`OutboxError::CorruptCommandRecord`]), a failed statement.
async fn answer_of_command_row(
    conn: &mut PooledConnection,
    log: StatementLog,
    call: &DeferredCallRecord,
    first_row: &tokio_postgres::Row,
    deadline: WorkDeadline,
) -> Result<Option<CallAnswerOutcome>, OutboxError> {
    let found_id: Option<Uuid> = column(first_row, &PROBE_PERENNIAL_HELD_CALL, "found_command_id")
        .map_err(BrokerError::from)?;
    if found_id.is_none() {
        return Ok(None);
    }
    let cmd_kind_raw: Option<i16> =
        column(first_row, &PROBE_PERENNIAL_HELD_CALL, "cmd_kind").map_err(BrokerError::from)?;
    let cmd_state: Option<i16> =
        column(first_row, &PROBE_PERENNIAL_HELD_CALL, "cmd_state").map_err(BrokerError::from)?;
    let cmd_answer: Option<i16> =
        column(first_row, &PROBE_PERENNIAL_HELD_CALL, "cmd_answer").map_err(BrokerError::from)?;
    let cmd_detail: Option<Vec<u8>> =
        column(first_row, &PROBE_PERENNIAL_HELD_CALL, "cmd_answer_detail")
            .map_err(BrokerError::from)?;

    let stored_kind = cmd_kind_raw
        .and_then(CallerCommandKind::from_db_code)
        .ok_or_else(|| OutboxError::CorruptCommandRecord {
            reason: format!("unknown stored command kind {cmd_kind_raw:?}"),
        })?;
    if stored_kind != call.verb.kind() {
        return Err(OutboxError::CorruptCommandRecord {
            reason: format!(
                "stored command kind {stored_kind:?} disagrees with call kind {:?}",
                call.verb.kind()
            ),
        });
    }

    match cmd_state {
        Some(1) => Ok(Some(CallAnswerOutcome::NotYetApplied)),
        Some(2) => {
            wait_for_replication_on(conn, log, deadline).await?;
            let answer_code = cmd_answer.ok_or_else(|| OutboxError::CorruptCommandRecord {
                reason: "state-2 caller command missing answer code".to_owned(),
            })?;
            decode_command_answer(stored_kind, answer_code, cmd_detail.as_deref()).map(Some)
        }
        other => Err(OutboxError::CorruptCommandRecord {
            reason: format!("unknown caller command state {other:?}"),
        }),
    }
}

/// The mark of the sweep of the applied commands when that sweep can have
/// deleted the record of the call of `first_row`, a row of [`probe_held_call`];
/// `None` when the call is above the mark. Pure.
///
/// Errors: a column that does not decode.
fn sweep_loss_of(first_row: &tokio_postgres::Row) -> Result<Option<DateTime<Utc>>, OutboxError> {
    let statement = &PROBE_PERENNIAL_HELD_CALL;
    let lost_to_sweep: bool =
        column(first_row, statement, "lost_to_sweep_mark").map_err(BrokerError::from)?;
    if !lost_to_sweep {
        return Ok(None);
    }
    let deleted_below: Option<DateTime<Utc>> =
        column(first_row, statement, "deleted_below").map_err(BrokerError::from)?;
    required_column(statement.name(), "deleted_below", deleted_below)
        .map(Some)
        .map_err(|decode| BrokerError::RowDecode(decode).into())
}

/// The answer of a held call whose caller transaction committed after a probe
/// that found no command row: a caller commits its transaction and the command
/// row at one moment, so a second probe finds the row of a commit that came
/// between the two reads.
///
/// With no row at the second probe, the caller rolled the call back to a
/// savepoint of its transaction, or the sweep deleted the record of the applied
/// call. The sweep moves its mark past each record that it deletes, so a call
/// above the mark never committed.
async fn answer_after_the_commit(
    conn: &mut PooledConnection,
    log: StatementLog,
    call: &DeferredCallRecord,
    transaction: CallerTransactionId,
    deadline: WorkDeadline,
) -> Result<CallAnswerOutcome, OutboxError> {
    let rows = probe_held_call(conn, log, call, deadline).await?;
    let first_row = first_probe_row(&rows)?;
    if let Some(answer) = answer_of_command_row(conn, log, call, first_row, deadline).await? {
        return Ok(answer);
    }
    Ok(match sweep_loss_of(first_row)? {
        Some(_deleted_below) => CallAnswerOutcome::OutcomeUnknowable(
            OutcomeUnknowableReason::CallerTransactionCommittedRecordAbsent { transaction },
        ),
        None => CallAnswerOutcome::NotCommitted,
    })
}

async fn call_answer_perennial_held(
    perennial_pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    let deadline = perennial_pool.caller_work_deadline();
    let mut conn = checkout_batch(perennial_pool, &PROBE_PERENNIAL_HELD_CALL, deadline).await?;
    let rows = probe_held_call(&mut conn, log, call, deadline).await?;
    let first_row = first_probe_row(&rows)?;
    if let Some(answer) = answer_of_command_row(&mut conn, log, call, first_row, deadline).await? {
        return Ok(answer);
    }

    let sweep_loss = sweep_loss_of(first_row)?;

    if let Some(transaction) = call.caller_transaction {
        let status = caller_transaction_status(&mut conn, log, transaction, deadline).await?;
        match status {
            CallerTransactionStatus::Aborted => return Ok(CallAnswerOutcome::NotCommitted),
            CallerTransactionStatus::Unknown => {
                return Ok(CallAnswerOutcome::OutcomeUnknowable(
                    OutcomeUnknowableReason::CallerTransactionStatusUnknown { transaction },
                ))
            }
            CallerTransactionStatus::Committed => {
                return answer_after_the_commit(&mut conn, log, call, transaction, deadline).await
            }
            CallerTransactionStatus::NeverGiven => {
                let absence = classify_absent_partition_ranges(
                    &mut conn,
                    log,
                    &rows,
                    &PROBE_PERENNIAL_HELD_CALL,
                    RecordOfCall::CommandRow,
                    sweep_loss,
                    deadline,
                )
                .await?;
                return Ok(answer_of_a_transaction_never_given(absence));
            }
            CallerTransactionStatus::InProgress => {}
        }
    }
    classify_absent_partition_ranges(
        &mut conn,
        log,
        &rows,
        &PROBE_PERENNIAL_HELD_CALL,
        RecordOfCall::CommandRow,
        sweep_loss,
        deadline,
    )
    .await
}

/// The answer of a held call with no command row whose caller transaction the
/// server never gave. `absence` is what the retention says about the missing
/// row: a row that it may have deleted stays unknowable, because a database that
/// was restored into another server has none of its old transaction ids. Pure.
fn answer_of_a_transaction_never_given(absence: CallAnswerOutcome) -> CallAnswerOutcome {
    match absence {
        CallAnswerOutcome::NotCommittedYet => CallAnswerOutcome::NotCommitted,
        answer @ (CallAnswerOutcome::NotCommitted
        | CallAnswerOutcome::OutcomeUnknowable(_)
        | CallAnswerOutcome::Applied(_)
        | CallAnswerOutcome::RefusedAtApply(_)
        | CallAnswerOutcome::NotYetApplied) => answer,
    }
}

/// The status that `pg_xact_status` gives for one caller transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallerTransactionStatus {
    Committed,
    Aborted,
    /// The transaction is open, or the server is a standby that has not received
    /// its end.
    InProgress,
    /// NULL: the transaction is older than the commit log that the server keeps.
    Unknown,
    /// The refusal of an id in the future: the server gives out ids in order and
    /// did not come to this one. The app got it from the server before a
    /// failover to a standby that had not received the transaction, or from
    /// another server that had the database.
    NeverGiven,
}

/// Reads the status of `transaction` with `pg_xact_status`. Reads only.
///
/// Errors: [`OutboxError::Broker`] for a failed statement or row decode, and
/// [`OutboxError::CorruptCommandRecord`] for a status that `pg_xact_status`
/// does not give.
async fn caller_transaction_status(
    conn: &mut PooledConnection,
    log: StatementLog,
    transaction: CallerTransactionId,
    deadline: WorkDeadline,
) -> Result<CallerTransactionStatus, OutboxError> {
    let transaction_id = transaction.as_i64();
    let bound = CALLER_TRANSACTION_STATUS
        .bind()
        .value(&transaction_id)
        .finish();
    let rows = match query_on(conn, log, &bound, deadline).await {
        Ok(rows) => rows,
        // `pg_xact_status` has this code for an id in the future only.
        Err(StatementFailure::StatementRefused { cause, .. })
            if *cause.server_error().code() == SqlState::INVALID_PARAMETER_VALUE =>
        {
            return Ok(CallerTransactionStatus::NeverGiven);
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    let row = one_row(rows, &CALLER_TRANSACTION_STATUS).map_err(BrokerError::from)?;
    let status: Option<String> =
        column(&row, &CALLER_TRANSACTION_STATUS, "status").map_err(BrokerError::from)?;
    match status.as_deref() {
        Some("committed") => Ok(CallerTransactionStatus::Committed),
        Some("aborted") => Ok(CallerTransactionStatus::Aborted),
        Some("in progress") => Ok(CallerTransactionStatus::InProgress),
        None => Ok(CallerTransactionStatus::Unknown),
        Some(other) => Err(OutboxError::CorruptCommandRecord {
            reason: format!("pg_xact_status gave the unknown status {other:?}"),
        }),
    }
}

static FIRST_MISSING_RUN_LEAF: TypedStatement = TypedStatement::new(
    "outbox_first_missing_run_leaf",
    "SELECT u.leaf FROM unnest($1::text[]) AS u(leaf) \
     WHERE to_regclass('perennial.' || u.leaf) IS NULL \
     ORDER BY u.leaf LIMIT 1",
    &[ParameterType::TextArray],
);

/// The leaf of the run rows of the id range of `row`, a row of `stmt` with a recorded
/// range.
///
/// Errors: a column that breaks its contract.
fn run_leaf_of_range(
    row: &tokio_postgres::Row,
    stmt: &'static TypedStatement,
) -> Result<String, BrokerError> {
    let class_id: i16 = column(row, stmt, "retention_class_id")?;
    let family_code: i16 = column(row, stmt, "class_family")?;
    let family = RetentionFamily::from_i16(family_code).map_err(|_unknown| {
        ContractBreach::outside_its_set(
            format!("the retention class {class_id}"),
            "family",
            family_code,
        )
    })?;
    let lower_id: Uuid = column(row, stmt, "range_lower_id")?;
    let first_day = first_day_of_range("the id range of a call", lower_id)?;
    let leaf = period_leaf_name(run_rows_table(family), class_id, first_day)?;
    Ok(leaf.as_str().to_owned())
}

/// The first of the ranges `kept`, by the name of their run leaf, whose leaf something
/// other than retention dropped. One round trip for all of them, and none for no range.
///
/// Errors: a failed statement, or a column that does not decode.
async fn first_range_with_no_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    kept: &BTreeMap<String, OutcomeUnknowableReason>,
    deadline: WorkDeadline,
) -> Result<Option<OutcomeUnknowableReason>, BrokerError> {
    if kept.is_empty() {
        return Ok(None);
    }
    let leaves: Vec<&str> = kept.keys().map(String::as_str).collect();
    let bound = FIRST_MISSING_RUN_LEAF.bind().value(&leaves).finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let missing: String = column(row, &FIRST_MISSING_RUN_LEAF, "leaf")?;
    Ok(kept.get(&missing).cloned())
}

/// Where a call has its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordOfCall {
    /// The row of its run, written in the caller's transaction: it is gone with the
    /// partition of the run.
    RunRow,
    /// Its row in `perennial_caller_commands`, which no partition holds.
    CommandRow,
}

/// What the id ranges of the items of a call say when the call has no `record`. A
/// partition that was dropped outside retention explains it for a run row only.
///
/// Errors: as [`run_leaf_of_range`] and [`first_range_with_no_leaf`].
#[allow(
    clippy::too_many_arguments,
    reason = "the rows of a probe with its statement, and what the caller knows of the call"
)]
async fn classify_absent_partition_ranges(
    conn: &mut PooledConnection,
    log: StatementLog,
    rows: &[tokio_postgres::Row],
    stmt: &'static TypedStatement,
    record: RecordOfCall,
    swept_deleted_below: Option<DateTime<Utc>>,
    deadline: WorkDeadline,
) -> Result<CallAnswerOutcome, OutboxError> {
    let mut closed_unpurged = false;
    let mut kept: BTreeMap<String, OutcomeUnknowableReason> = BTreeMap::new();
    for row in rows {
        let retention_class_id: i16 =
            column(row, stmt, "retention_class_id").map_err(BrokerError::from)?;
        let class_kind: Option<i16> = column(row, stmt, "class_kind").map_err(BrokerError::from)?;
        if class_kind != Some(1) {
            continue;
        }
        let range_id: Option<i32> = column(row, stmt, "range_id").map_err(BrokerError::from)?;
        let range_state: Option<i16> =
            column(row, stmt, "range_state").map_err(BrokerError::from)?;
        let purged_at: Option<DateTime<Utc>> =
            column(row, stmt, "purged_at").map_err(BrokerError::from)?;

        if let (Some(rid), Some(state)) = (range_id, range_state) {
            // Check retention loss (detaching=3, dropped=4, pinned=5, or closed+purged)
            // strictly BEFORE treating state=2 as NotCommitted.
            if matches!(state, 3..=5) {
                return Ok(CallAnswerOutcome::OutcomeUnknowable(
                    OutcomeUnknowableReason::PartitionRangeLost {
                        retention_class_id,
                        range_id: rid,
                        state,
                    },
                ));
            }
            if state == 2 && purged_at.is_some() {
                return Ok(CallAnswerOutcome::OutcomeUnknowable(
                    OutcomeUnknowableReason::PartitionRangePurged {
                        retention_class_id,
                        range_id: rid,
                    },
                ));
            }
            // Before "not committed": a lost partition can have held the run.
            if record == RecordOfCall::RunRow {
                let lost = OutcomeUnknowableReason::PartitionRangeLost {
                    retention_class_id,
                    range_id: rid,
                    state,
                };
                let run_id: Uuid = column(row, stmt, "item_run_id").map_err(BrokerError::from)?;
                let lost_at = column(row, stmt, "run_rows_lost_at").map_err(BrokerError::from)?;
                if loss_reaches(run_id, lost_at) {
                    return Ok(CallAnswerOutcome::OutcomeUnknowable(lost));
                }
                let _same_range = kept.insert(run_leaf_of_range(row, stmt)?, lost);
            }
            if state == 2 {
                closed_unpurged = true;
            }
        }
    }

    if let Some(lost) = first_range_with_no_leaf(conn, log, &kept, deadline).await? {
        return Ok(CallAnswerOutcome::OutcomeUnknowable(lost));
    }

    if let Some(deleted_below) = swept_deleted_below {
        return Ok(CallAnswerOutcome::OutcomeUnknowable(
            OutcomeUnknowableReason::SweptPastMark { deleted_below },
        ));
    }

    if closed_unpurged {
        Ok(CallAnswerOutcome::NotCommitted)
    } else {
        Ok(CallAnswerOutcome::NotCommittedYet)
    }
}

/// Resolves the outcome of a separate app-database outbox call using the exact
/// 3-step check order:
/// 1. Exclusive non-blocking try-lock `pg_try_advisory_xact_lock(1213354830,
///    hashtext(command_id::text))` on `app_pool`; `false` ->
///    [`CallAnswerOutcome::NotCommittedYet`].
/// 2. Separate `READ COMMITTED` statement inside the same `app_pool`
///    transaction probing the table of `outbox` (taking its snapshot strictly
///    after acquiring the exclusive lock); row present ->
///    [`CallAnswerOutcome::NotYetApplied`].
/// 3. Probe `perennial_caller_commands` + `perennial_sweep_marks (record_kind = 1)`
///    on `perennial_pool`; wait for replication when returning a committed
///    `Applied` / `RefusedAtApply` answer.
pub(crate) async fn call_answer_outbox(
    perennial_pool: &CorePool,
    app_pool: &CorePool,
    log: StatementLog,
    outbox: &AppOutbox,
    call: &DeferredCallRecord,
) -> Result<CallAnswerOutcome, OutboxError> {
    call.verify_app_database(outbox.database())?;
    if call.storage != DeferredCallStorage::SeparateAppOutbox {
        return Err(OutboxError::CallStorageMismatch {
            expected: DeferredCallStorage::SeparateAppOutbox,
            actual: call.storage,
        });
    }
    if !is_client_uuid7(call.command_id) {
        return Err(OutboxError::InvalidCommandId {
            command_id: call.command_id,
        });
    }

    // Step 1 + Step 2 on the separate app database in ONE READ COMMITTED
    // transaction with TWO distinct statements so Step 2 takes a fresh MVCC
    // snapshot AFTER Step 1 acquires the exclusive advisory lock.
    let app_deadline = app_pool.caller_work_deadline();
    let mut app_conn = checkout_batch(app_pool, &TRY_APP_OUTBOX_CALL_LOCK, app_deadline).await?;
    let mut app_tx = app_conn
        .begin(IsolationLevel::ReadCommitted, app_deadline)
        .await
        .map_err(BrokerError::from)?;

    let lock_ns = LOCK_NS_APP_OUTBOX_CALL;
    let lock_rows = match query_in(
        &mut app_tx,
        log,
        &TRY_APP_OUTBOX_CALL_LOCK
            .bind()
            .value(&lock_ns)
            .value(&call.command_id)
            .finish(),
        app_deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) => {
            let _ = roll_back(app_tx, app_deadline).await;
            return Err(BrokerError::from(failure).into());
        }
    };
    let lock_row = match one_row(lock_rows, &TRY_APP_OUTBOX_CALL_LOCK) {
        Ok(row) => row,
        Err(err) => {
            let _ = roll_back(app_tx, app_deadline).await;
            return Err(BrokerError::from(err).into());
        }
    };
    let acquired: bool = match column(&lock_row, &TRY_APP_OUTBOX_CALL_LOCK, "acquired") {
        Ok(val) => val,
        Err(err) => {
            let _ = roll_back(app_tx, app_deadline).await;
            return Err(BrokerError::from(err).into());
        }
    };
    if !acquired {
        let _ = roll_back(app_tx, app_deadline).await;
        return Ok(CallAnswerOutcome::NotCommittedYet);
    }

    // Step 2: fresh statement on the same READ COMMITTED tx while holding the
    // exclusive call lock.
    let probe_rows = match query_in(
        &mut app_tx,
        log,
        &outbox
            .statements()
            .probe_row
            .bind()
            .value(&call.command_id)
            .finish(),
        app_deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) => {
            let _ = roll_back(app_tx, app_deadline).await;
            if failure.names_a_missing_object() {
                return Err(OutboxError::AppOutboxTableMissing);
            }
            return Err(BrokerError::from(failure).into());
        }
    };
    let _ = roll_back(app_tx, app_deadline).await;

    if !probe_rows.is_empty() {
        return Ok(CallAnswerOutcome::NotYetApplied);
    }

    // Step 3: probe perennial_caller_commands + perennial_sweep_marks (record_kind = 1)
    // on the Perennial database.
    let perennial_deadline = perennial_pool.caller_work_deadline();
    let mut perennial_conn = checkout_batch(
        perennial_pool,
        &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX,
        perennial_deadline,
    )
    .await?;
    let rows = query_on(
        &mut perennial_conn,
        log,
        &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX
            .bind()
            .value(&call.command_id)
            .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
            .finish(),
        perennial_deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let row = one_row(rows, &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX).map_err(BrokerError::from)?;

    let found_id: Option<Uuid> = column(
        &row,
        &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX,
        "found_command_id",
    )
    .map_err(BrokerError::from)?;
    if found_id.is_some() {
        let cmd_kind_raw: Option<i16> =
            column(&row, &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX, "cmd_kind")
                .map_err(BrokerError::from)?;
        let cmd_state: Option<i16> =
            column(&row, &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX, "cmd_state")
                .map_err(BrokerError::from)?;
        let cmd_answer: Option<i16> =
            column(&row, &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX, "cmd_answer")
                .map_err(BrokerError::from)?;
        let cmd_detail: Option<Vec<u8>> = column(
            &row,
            &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX,
            "cmd_answer_detail",
        )
        .map_err(BrokerError::from)?;

        let stored_kind = cmd_kind_raw
            .and_then(CallerCommandKind::from_db_code)
            .ok_or_else(|| OutboxError::CorruptCommandRecord {
                reason: format!("unknown stored command kind {cmd_kind_raw:?}"),
            })?;
        if stored_kind != call.verb.kind() {
            return Err(OutboxError::CorruptCommandRecord {
                reason: format!(
                    "stored command kind {stored_kind:?} disagrees with call kind {:?}",
                    call.verb.kind()
                ),
            });
        }

        return match cmd_state {
            Some(1) => Ok(CallAnswerOutcome::NotYetApplied),
            Some(2) => {
                wait_for_replication_on(&mut perennial_conn, log, perennial_deadline).await?;
                let answer_code = cmd_answer.ok_or_else(|| OutboxError::CorruptCommandRecord {
                    reason: "state-2 caller command missing answer code".to_owned(),
                })?;
                decode_command_answer(stored_kind, answer_code, cmd_detail.as_deref())
            }
            other => Err(OutboxError::CorruptCommandRecord {
                reason: format!("unknown caller command state {other:?}"),
            }),
        };
    }

    let lost_to_sweep: bool = column(
        &row,
        &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX,
        "lost_to_sweep_mark",
    )
    .map_err(BrokerError::from)?;
    if lost_to_sweep {
        let deleted_below: Option<DateTime<Utc>> = column(
            &row,
            &PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX,
            "deleted_below",
        )
        .map_err(BrokerError::from)?;
        return Ok(CallAnswerOutcome::OutcomeUnknowable(
            OutcomeUnknowableReason::SweptPastMark {
                deleted_below: required_column(
                    PROBE_PERENNIAL_CALLER_COMMAND_OUTBOX.name(),
                    "deleted_below",
                    deleted_below,
                )
                .map_err(BrokerError::RowDecode)?,
            },
        ));
    }

    Ok(CallAnswerOutcome::NotCommitted)
}

async fn wait_for_replication_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), OutboxError> {
    let _ = query_on(
        conn,
        log,
        &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(())
}

// Keep `execute_in` referenced cleanly if future caller helpers use it.
#[allow(dead_code)]
async fn _unused_execute_helper(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    bound: &crate::db::BoundStatement<'_>,
    deadline: WorkDeadline,
) -> Result<u64, BrokerError> {
    execute_in(tx, log, bound, deadline)
        .await
        .map_err(BrokerError::from)
}

#[cfg(test)]
mod tests {
    use crate::operations::CallName;
    use crate::refusal::convert::stored_code::{stored_code_in_test, StoredRefusalCode};
    use std::time::Duration;

    use super::*;
    use crate::broker::enqueue_task::{
        send_task, NoticeDrain, ReplayedRunEnd, SendLimitDisposition,
    };
    use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::broker::run_limits::run_arrival_pass;
    use crate::catalog::RunEndKind;
    use crate::core::defaults::TEXT_FORM_MAX_DEFERRED_CALL;
    use crate::core::history::commands::{CloseOptions, DropOptions};
    use crate::core::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig,
        TaskSendBatch, TaskSendDue, TaskSendItem,
    };
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::core::history::outcomes::RangeDropOutcome;
    use crate::core::task::SendOnce;
    use crate::test_support::{sql, task_send_fixture::TaskSendFixture, TestDatabase};

    fn replayed_task_answer(end_kind: ReplayedRunEnd) -> SendTaskBatchAnswer {
        SendTaskBatchAnswer {
            items: vec![SendItemOutcome::Replayed {
                task_run_id: Uuid::from_u128(7),
                end_kind,
                kept_until: None,
            }],
        }
    }

    #[test]
    fn a_database_step_origin_gives_the_rerun_lineages_with_its_parent_run_and_step() {
        use crate::broker::enqueue_task::{DurableSendLineage, RerunLineage};
        let rerun = RerunLineage {
            rerun_of_task_run_id: Uuid::from_u128(1),
            rerun_root_task_run_id: Uuid::from_u128(2),
        };
        let parent = Uuid::from_u128(3);
        assert_eq!(
            HeldCallOrigin::Caller.rerun_send_lineage(rerun),
            SendTaskLineage::Rerun(rerun)
        );
        assert_eq!(
            HeldCallOrigin::database_step(parent, 7).rerun_send_lineage(rerun),
            SendTaskLineage::RerunByDurableRun {
                rerun,
                sent_by: DurableSendLineage {
                    sent_by_workflow_run_id: parent,
                    sent_by_step_seq: 7,
                },
            }
        );
        assert_eq!(
            HeldCallOrigin::database_step(parent, 7)
                .rerun_start_lineage(Uuid::from_u128(1), Uuid::from_u128(2)),
            StartLineage::RerunByDurableRun {
                rerun_of_workflow_run_id: Uuid::from_u128(1),
                rerun_root_workflow_run_id: Uuid::from_u128(2),
                started_by_workflow_run_id: parent,
                started_by_step_seq: 7,
            }
        );
        assert_eq!(
            HeldCallOrigin::Caller.rerun_start_lineage(Uuid::from_u128(1), Uuid::from_u128(2)),
            StartLineage::RerunOf {
                rerun_of_workflow_run_id: Uuid::from_u128(1),
                rerun_root_workflow_run_id: Uuid::from_u128(2),
            }
        );
    }

    #[test]
    fn a_held_task_answer_that_replayed_a_key_reads_back_its_closed_end_kind() {
        let mut ends = vec![ReplayedRunEnd::NotEnded];
        ends.extend(RunEndKind::ALL.map(ReplayedRunEnd::Ended));
        for end_kind in ends {
            let (code, detail) =
                encode_applied_answer(CallerCommandKind::TaskSend, &replayed_task_answer(end_kind))
                    .expect("encodes");
            let read = decode_command_answer(
                CallerCommandKind::TaskSend,
                code.to_db_code(),
                Some(&detail),
            )
            .expect("decodes");
            assert_eq!(
                read,
                CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed {
                    task_run_id: Uuid::from_u128(7),
                    end_kind,
                    kept_until: None,
                })
            );
        }
    }

    #[test]
    fn a_held_task_answer_with_an_end_code_outside_the_closed_set_is_a_corrupt_record() {
        let (code, mut detail) = encode_applied_answer(
            CallerCommandKind::TaskSend,
            &replayed_task_answer(ReplayedRunEnd::Ended(RunEndKind::Completed)),
        )
        .expect("encodes");
        // version, tag, 16 bytes of run id, presence byte, then the i16 code.
        assert_eq!(detail[18], 1);
        detail[19..21].copy_from_slice(&9_i16.to_be_bytes());
        let read = decode_command_answer(
            CallerCommandKind::TaskSend,
            code.to_db_code(),
            Some(&detail),
        );
        match read {
            Err(OutboxError::CorruptCommandRecord { reason }) => {
                assert!(reason.contains("end_kind 9"), "{reason}");
            }
            other => panic!("expected a corrupt record, got {other:?}"),
        }
    }

    fn make_item(
        task_name: &str,
        run_id: Uuid,
        retention_class_id: i16,
        input: &[u8],
        now: DateTime<Utc>,
    ) -> TaskSendItem {
        let mut item = TaskSendItem::new(task_name, retention_class_id, input.to_vec());
        item.task_run_id = Some(run_id);
        item.priority = 50;
        item.max_attempts = 3;
        item.sent_at = Some(now);
        item.due = TaskSendDue::Immediate;
        item
    }

    fn prepare_one(item: &TaskSendItem) -> PreparedTaskSend {
        prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare task send")
    }

    #[test]
    fn deferred_call_record_text_round_trip_up_to_1000_items_within_32kib() {
        let db = AppDatabaseName::parse("billing").expect("valid db name");
        let cmd_id = mint_task_id().expect("mint cmd id");
        let mut entries = Vec::with_capacity(BATCH_ITEM_MAXIMUM);
        for _ in 0..BATCH_ITEM_MAXIMUM {
            entries.push(DeferredRunEntry::in_class(
                mint_task_id().expect("mint run id"),
                7_i16,
            ));
        }
        let record = DeferredCallRecord {
            app_database: db.clone(),
            storage: DeferredCallStorage::SeparateAppOutbox,
            verb: DeferredVerb::of(CallerCommandKind::TaskSendBatch, Keying::Unkeyed),
            command_id: cmd_id,
            caller_transaction: None,
            run_entries: entries,
            definition: RunDefinition::Task {
                task_name: "billing_task".to_owned(),
            },
        };
        let text = record.to_text().expect("encode 1000-item held call");
        assert!(text.starts_with("dc_"), "expected dc_ prefix: {text}");
        assert!(
            text.len() <= TEXT_FORM_MAX_DEFERRED_CALL,
            "1000-item DeferredCall text len {} exceeded 32 KiB",
            text.len()
        );
        let decoded = DeferredCallRecord::parse(&text).expect("decode held call");
        assert_eq!(decoded, record);

        let other_db = AppDatabaseName::parse("orders").expect("valid db name");
        let err = decoded
            .verify_app_database(&other_db)
            .expect_err("must reject mismatched app database");
        assert_eq!(
            stored_code_in_test(err, CallName::Send),
            Some(StoredRefusalCode::InvalidCall(
                InvalidCallCode::CallOfAnotherDatabase
            ))
        );
    }

    fn record_with_entries(entries: Vec<DeferredRunEntry>) -> DeferredCallRecord {
        DeferredCallRecord {
            app_database: AppDatabaseName::parse("billing").expect("valid db name"),
            storage: DeferredCallStorage::SeparateAppOutbox,
            verb: DeferredVerb::of(CallerCommandKind::Signal, Keying::Unkeyed),
            command_id: Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001),
            caller_transaction: None,
            run_entries: entries,
            definition: RunDefinition::SignalTarget,
        }
    }

    #[test]
    fn each_verb_has_its_own_upper_snake_case_name() {
        let mut names: Vec<&str> = DeferredVerb::ALL.iter().map(|verb| verb.name()).collect();
        for name in &names {
            assert!(
                name.chars().all(|c| c.is_ascii_uppercase() || c == '_'),
                "{name}"
            );
        }
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), DeferredVerb::ALL.len());
    }

    #[test]
    fn each_verb_reads_back_from_its_byte_and_keeps_its_command_kind() {
        let mut bytes: Vec<u8> = DeferredVerb::ALL
            .iter()
            .map(|verb| verb.to_byte())
            .collect();
        for verb in DeferredVerb::ALL {
            assert_eq!(DeferredVerb::from_byte(verb.to_byte()), Some(verb));
        }
        bytes.sort_unstable();
        bytes.dedup();
        assert_eq!(bytes.len(), DeferredVerb::ALL.len());
        assert_eq!(DeferredVerb::from_byte(0), None);
        assert_eq!(DeferredVerb::from_byte(15), None);
    }

    #[test]
    fn a_verb_of_a_kind_and_a_keying_gives_back_its_kind_and_a_keyed_verb_differs_from_an_unkeyed_one(
    ) {
        let kinds = [
            CallerCommandKind::TaskSend,
            CallerCommandKind::TaskSendBatch,
            CallerCommandKind::TaskRerun,
            CallerCommandKind::WorkflowStart,
            CallerCommandKind::WorkflowStartBatch,
            CallerCommandKind::WorkflowRerun,
        ];
        for kind in kinds {
            let unkeyed = DeferredVerb::of(kind, Keying::Unkeyed);
            let keyed = DeferredVerb::of(kind, Keying::Keyed);
            assert_ne!(unkeyed, keyed, "{kind:?}");
            assert_eq!(unkeyed.kind(), kind);
            assert_eq!(keyed.kind(), kind);
        }
        for kind in [CallerCommandKind::Signal, CallerCommandKind::SignalOrStart] {
            assert_eq!(
                DeferredVerb::of(kind, Keying::Unkeyed),
                DeferredVerb::of(kind, Keying::Keyed),
                "{kind:?} has one verb"
            );
        }
    }

    #[test]
    fn the_text_form_of_a_call_keeps_each_verb() {
        for verb in DeferredVerb::ALL {
            let mut record = record_with_entries(vec![DeferredRunEntry::in_class(
                Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002),
                7,
            )]);
            record.verb = verb;
            let parsed = DeferredCallRecord::parse(&record.to_text().expect("encode"))
                .expect("the text form parses");
            assert_eq!(parsed.verb, verb);
        }
    }

    #[test]
    fn a_batch_is_keyed_when_any_item_is_and_a_single_call_when_its_key_is_set() {
        assert_eq!(Keying::of_once(&Some(1_u8)), Keying::Keyed);
        assert_eq!(Keying::of_once::<u8>(&None), Keying::Unkeyed);
        assert_eq!(
            Keying::of_any([Keying::Unkeyed, Keying::Keyed, Keying::Unkeyed].into_iter()),
            Keying::Keyed
        );
        assert_eq!(
            Keying::of_any([Keying::Unkeyed, Keying::Unkeyed].into_iter()),
            Keying::Unkeyed
        );
    }

    #[test]
    fn a_target_not_yet_found_has_its_own_entry_tag_and_holds_no_class() {
        let in_class = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002);
        let not_found = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0003);
        let record = record_with_entries(vec![
            DeferredRunEntry::in_class(in_class, 7),
            DeferredRunEntry::NotYetFound { call_id: not_found },
        ]);
        let mut expected = vec![DEFERRED_CALL_VERSION, 3];
        expected.push(DeferredVerb::Signal.to_byte());
        write_len_prefixed(&mut expected, b"billing").expect("a short name");
        expected.extend_from_slice(record.command_id.as_bytes());
        expected.push(0);
        expected.extend_from_slice(&2_u16.to_be_bytes());
        expected.push(1);
        expected.extend_from_slice(in_class.as_bytes());
        expected.extend_from_slice(&7_i16.to_be_bytes());
        expected.push(2);
        expected.extend_from_slice(not_found.as_bytes());
        expected.push(DEFINITION_TAG_SIGNAL_TARGET);
        assert_eq!(DEFERRED_CALL_VERSION, 5);
        assert_eq!(
            record.to_text().expect("encode"),
            DeferredCallText(expected).to_text().expect("frame"),
            "version 5: a caller transaction presence byte, tag 1 holds a run id and a class, tag 2 holds a call id, then the definition"
        );
        let parsed = DeferredCallRecord::parse(&record.to_text().expect("encode"))
            .expect("the text form parses");
        assert_eq!(parsed, record);
    }

    #[test]
    fn the_definition_of_each_kind_round_trips_through_the_text_form() {
        let definitions = [
            RunDefinition::Task {
                task_name: "billing.charge".to_owned(),
            },
            RunDefinition::Workflow {
                workflow_name: "orders.fulfil".to_owned(),
                version: 7,
                form: WorkflowForm::Graph,
            },
            RunDefinition::Workflow {
                workflow_name: "orders.fulfil".to_owned(),
                version: 8,
                form: WorkflowForm::DurableFunction,
            },
            RunDefinition::SignalTarget,
            RunDefinition::TaskById,
            RunDefinition::WorkflowById {
                form: WorkflowForm::Graph,
            },
            RunDefinition::WorkflowById {
                form: WorkflowForm::DurableFunction,
            },
        ];
        for definition in definitions {
            let mut record = record_with_entries(vec![DeferredRunEntry::in_class(
                Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002),
                7,
            )]);
            record.definition = definition.clone();
            let parsed = DeferredCallRecord::parse(&record.to_text().expect("encode"))
                .expect("the text form parses");
            assert_eq!(parsed.definition, definition);
        }
    }

    #[test]
    fn a_text_form_with_an_unknown_definition_tag_or_workflow_form_is_refused() {
        let mut record = record_with_entries(vec![DeferredRunEntry::in_class(
            Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0002),
            7,
        )]);
        record.definition = RunDefinition::Workflow {
            workflow_name: "w".to_owned(),
            version: 1,
            form: WorkflowForm::Graph,
        };
        let bytes = DeferredCallText::parse(&record.to_text().expect("encode"))
            .expect("framed")
            .0;
        let reframed = |edit: &dyn Fn(&mut Vec<u8>)| {
            let mut edited = bytes.clone();
            edit(&mut edited);
            DeferredCallRecord::parse(&DeferredCallText(edited).to_text().expect("frame"))
        };
        let form_at = bytes.len() - 1;
        let tag_at = bytes.len() - (1 + 4 + 1 + 2 + 1);
        assert_eq!(bytes[tag_at], DEFINITION_TAG_WORKFLOW);
        assert!(matches!(
            reframed(&|edited| edited[tag_at] = 9),
            Err(TextFormError::Malformed { .. })
        ));
        assert!(matches!(
            reframed(&|edited| edited[form_at] = 9),
            Err(TextFormError::Malformed { .. })
        ));
    }

    #[test]
    fn a_text_form_of_another_version_or_with_an_unknown_entry_tag_is_refused() {
        let record = record_with_entries(vec![DeferredRunEntry::NotYetFound {
            call_id: Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0003),
        }]);
        let bytes = DeferredCallText::parse(&record.to_text().expect("encode"))
            .expect("framed")
            .0;
        let reframed = |edit: &dyn Fn(&mut Vec<u8>)| {
            let mut edited = bytes.clone();
            edit(&mut edited);
            DeferredCallRecord::parse(&DeferredCallText(edited).to_text().expect("frame"))
        };
        assert!(matches!(
            reframed(&|edited| edited[0] = 1),
            Err(TextFormError::Malformed { .. })
        ));
        assert!(matches!(
            reframed(&|edited| edited[0] = 6),
            Err(TextFormError::NewerFormat { version: 6, .. })
        ));
        let tag_at = bytes.len() - 18;
        assert_eq!(bytes[tag_at], 2);
        assert!(matches!(
            reframed(&|edited| edited[tag_at] = 9),
            Err(TextFormError::Malformed { .. })
        ));
    }

    #[test]
    fn a_call_on_the_perennial_database_with_a_target_not_yet_found_is_a_corrupt_record() {
        let located = record_with_entries(vec![DeferredRunEntry::in_class(Uuid::from_u128(9), 4)]);
        assert_eq!(
            located.located_entries().expect("a class for each entry"),
            vec![(Uuid::from_u128(9), 4)]
        );
        let not_found = record_with_entries(vec![DeferredRunEntry::NotYetFound {
            call_id: Uuid::from_u128(9),
        }]);
        assert!(matches!(
            not_found.located_entries(),
            Err(OutboxError::CorruptCommandRecord { .. })
        ));
    }

    #[test]
    fn answer_detail_round_trips_and_stays_under_1024_bytes() {
        let run_id = mint_task_id().expect("mint id");
        let (code, detail) = encode_applied_answer(
            CallerCommandKind::TaskSend,
            &SendTaskBatchAnswer {
                items: vec![SendItemOutcome::Sent {
                    task_run_id: run_id,
                    due_at: Utc::now(),
                    deadline: None,
                    route_id: 1,
                    limit: SendLimitDisposition::Unlimited,
                }],
            },
        )
        .expect("encode single sent");
        assert_eq!(code, CallerCommandAnswerCode::Applied);
        assert!(detail.len() <= COMMAND_ANSWER_DETAIL_MAXIMUM);
        assert_eq!(
            decode_command_answer(
                CallerCommandKind::TaskSend,
                code.to_db_code(),
                Some(&detail)
            )
            .expect("decode single sent"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
                task_run_id: run_id
            })
        );

        // A 1,000-item batch answer is inline, whole.
        let large_items: Vec<SendItemOutcome> = (0..BATCH_ITEM_MAXIMUM)
            .map(|idx| {
                let id = mint_task_id().expect("mint id");
                if idx % 5 == 0 {
                    SendItemOutcome::Replayed {
                        task_run_id: id,
                        end_kind: ReplayedRunEnd::NotEnded,
                        kept_until: None,
                    }
                } else {
                    SendItemOutcome::Sent {
                        task_run_id: id,
                        due_at: Utc::now(),
                        deadline: None,
                        route_id: 1,
                        limit: SendLimitDisposition::Unlimited,
                    }
                }
            })
            .collect();
        let (batch_code, batch_detail) = encode_applied_answer(
            CallerCommandKind::TaskSendBatch,
            &SendTaskBatchAnswer { items: large_items },
        )
        .expect("encode 1000-item batch answer");
        assert_eq!(batch_code, CallerCommandAnswerCode::Applied);
        assert_eq!(batch_detail.len(), 14 + 1_000 * 17);
        assert!(batch_detail.len() <= COMMAND_ANSWER_DETAIL_MAXIMUM);
        let decoded = decode_command_answer(
            CallerCommandKind::TaskSendBatch,
            batch_code.to_db_code(),
            Some(&batch_detail),
        )
        .expect("decode 1000-item batch answer");
        let CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
            item_count,
            sent_count,
            replayed_count,
            items,
        }) = decoded
        else {
            panic!("a batch answer was expected");
        };
        assert_eq!((item_count, sent_count, replayed_count), (1_000, 800, 200));
        assert_eq!(items.len(), 1_000);
        assert_eq!(items.iter().filter(|item| item.replayed).count(), 200);

        // Refusal round-trips (RunLimitFull + KeyConflict + DeployCode + InvalidCallCode).
        for refusal in [
            CallRefusedAtApply::KeyConflict {
                item_index: 2,
                key_digest: Uuid::new_v4(),
                existing_task_run_id: run_id,
                existing_end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: None,
            },
            CallRefusedAtApply::WorkflowKeyConflict {
                item_index: 3,
                key_digest: Uuid::new_v4(),
                existing_workflow_run_id: run_id,
                existing_end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            },
            CallRefusedAtApply::RunLimitFull {
                item_index: 0,
                run_limit_id: 42,
                limit_key_digest: DeclaredRunLimitBinding::whole("refuse_whole").limit_key_digest,
            },
            CallRefusedAtApply::DeployRefused {
                item_index: 1,
                code: DeployCode::TaskNotRegistered,
            },
            CallRefusedAtApply::InvalidCallRefused {
                item_index: 0,
                code: InvalidCallCode::DeadlineNotAfterDueTime,
            },
            CallRefusedAtApply::PayloadMalformed,
        ] {
            let (rc, rd) = encode_refused_answer(&refusal).expect("encode refusal");
            assert_eq!(rc, CallerCommandAnswerCode::Refused);
            assert!(rd.len() <= COMMAND_ANSWER_DETAIL_MAXIMUM);
            assert_eq!(
                decode_command_answer(CallerCommandKind::TaskSend, rc.to_db_code(), Some(&rd))
                    .expect("decode refusal"),
                CallAnswerOutcome::RefusedAtApply(refusal)
            );
        }
    }

    #[test]
    fn key_conflict_refusals_reject_unknown_end_kind_codes_on_decode() {
        for tag in [REFUSAL_TAG_KEY_CONFLICT, REFUSAL_TAG_WORKFLOW_KEY_CONFLICT] {
            let mut buf = vec![ANSWER_DETAIL_VERSION, ANSWER_TAG_REFUSED, tag];
            buf.extend_from_slice(&0_u32.to_be_bytes());
            buf.extend_from_slice(Uuid::nil().as_bytes());
            buf.extend_from_slice(Uuid::nil().as_bytes());
            write_opt_i16(&mut buf, Some(99));
            write_opt_timestamp(&mut buf, None);
            let err = decode_command_answer(
                CallerCommandKind::TaskSend,
                CallerCommandAnswerCode::Refused.to_db_code(),
                Some(&buf),
            )
            .expect_err("unknown existing_end_kind code must be refused");
            assert!(
                matches!(
                    &err,
                    OutboxError::CorruptCommandRecord { reason }
                        if reason.contains("unknown replayed run end_kind 99")
                ),
                "expected CorruptCommandRecord for the end kind, got {err:?}"
            );
        }
    }

    #[test]
    fn caller_statements_render_both_positional_and_named_sql() {
        let cmd_id = mint_task_id().expect("mint cmd id");
        let polled = AppOutbox::in_public_schema_without_notice(
            AppDatabaseName::parse("orders").expect("name"),
        );
        let outbox_stmt = app_outbox_insert_statement(
            &polled,
            cmd_id,
            CallerCommandKind::TaskSend,
            vec![1, 2, 3],
        )
        .expect("build app_outbox_insert_statement");
        assert!(outbox_stmt.sql().contains("pg_advisory_xact_lock_shared"));
        assert!(outbox_stmt.sql().contains("($2::uuid)::text"));
        assert!(outbox_stmt
            .sql()
            .contains("\"public\".perennial_app_outbox"));
        assert!(outbox_stmt.named_sql().contains("CAST(:p2 AS uuid)"));
        assert_eq!(outbox_stmt.parameters().len(), 4);
        let listening = AppOutbox::new(
            AppDatabaseName::parse("orders").expect("name"),
            crate::core::config::app_databases::OutboxSchema::parse("app box").expect("schema"),
            OutboxNotice::NotifyAtCommit,
        );
        let notifying =
            app_outbox_insert_statement(&listening, cmd_id, CallerCommandKind::TaskSend, vec![1])
                .expect("build the notifying insert");
        assert!(notifying.sql().contains("\"app box\".perennial_app_outbox"));
        assert!(notifying.sql().contains("pg_notify($5::text, $6::text)"));
        assert_eq!(
            notifying.parameters()[4..],
            [
                StatementValue::Text(APP_OUTBOX_NOTICE_CHANNEL.to_owned()),
                StatementValue::Text("orders".to_owned()),
            ]
        );

        let held_stmt = held_caller_command_statement(
            cmd_id,
            CallerCommandKind::TaskSend,
            vec![1, 2, 3],
            &[12, 5, 12],
        )
        .expect("build held_caller_command_statement");
        assert!(held_stmt.sql().contains("perennial_id_range_admit"));
        assert!(held_stmt.sql().contains("perennial_owe_notice"));
        assert_eq!(
            held_stmt.parameters()[3],
            StatementValue::Text("5,12".to_owned())
        );
    }

    #[tokio::test]
    async fn same_db_inline_unkeyed_send_and_batch_commit_and_rollback_cleanly() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        let id_commit = fx.mint_id_at_db_now().await;
        let item_commit = prepare_one(&make_item(
            "plain_task",
            id_commit,
            fx.period_14d_class,
            b"{\"k\":1}",
            now,
        ));
        let id_rollback = fx.mint_id_at_db_now().await;
        let item_rollback = prepare_one(&make_item(
            "plain_task",
            id_rollback,
            fx.period_14d_class,
            b"{\"k\":2}",
            now,
        ));

        // Pre-insert route priorities outside the caller transaction.
        let pairs = ensure_route_priorities_for_items(
            &fx.core,
            StatementLog::Off,
            &[item_commit.clone(), item_rollback.clone()],
        )
        .await
        .expect("pre-insert route priorities");
        assert!(!pairs.is_empty());

        // 1. Committed inline send.
        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &READ_CLOCK_AND_SETTINGS, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let written = send_in_caller_tx(
            &mut tx,
            StatementLog::Off,
            db_name.clone(),
            &item_commit,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("inline send");
        let call_commit = match written {
            CallerSendOutcome::Written { call, .. } => call,
            CallerSendOutcome::Deferred { .. } => panic!("unkeyed send must run inline"),
        };

        // Before commit, another session sees NotCommittedYet (period range open).
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_commit)
                .await
                .expect("call_answer before commit"),
            CallAnswerOutcome::NotCommittedYet
        );

        tx.commit(deadline).await.expect("commit");
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_commit)
                .await
                .expect("call_answer after commit"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
                task_run_id: id_commit,
            })
        );

        // Zero rows in perennial_caller_commands for inline send.
        let cc_count: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_caller_commands WHERE command_id = $1",
        )
        .bind(id_commit)
        .fetch_one(&fx.pool)
        .await
        .expect("count caller commands");
        assert_eq!(cc_count, 0);

        // 2. Rolled-back inline batch leaves zero rows.
        let batch_items = vec![
            make_item(
                "plain_task",
                id_rollback,
                fx.period_14d_class,
                b"{\"b\":1}",
                now,
            ),
            make_item(
                "plain_task",
                fx.mint_id_at_db_now().await,
                fx.period_14d_class,
                b"{\"b\":2}",
                now,
            ),
        ];
        let prepared_batch = prepare_task_send_batch(
            &TaskSendBatch::new(batch_items),
            &PrepareSendConfig::default(),
        )
        .expect("prepare batch");

        let mut tx2 = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx2");
        let batch_out = send_batch_in_caller_tx(
            &mut tx2,
            StatementLog::Off,
            db_name.clone(),
            &prepared_batch,
            None,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("inline batch");
        assert!(matches!(batch_out, CallerBatchOutcome::Written { .. }));
        tx2.rollback(deadline).await;

        let leaked_runs: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
        )
        .bind(vec![
            prepared_batch.items[0].task_run_id,
            prepared_batch.items[1].task_run_id,
        ])
        .fetch_one(&fx.pool)
        .await
        .expect("count leaked task runs");
        assert_eq!(leaked_runs, 0);
    }

    #[tokio::test]
    async fn inline_limited_send_writes_state7_without_taking_limit_key_lock_and_refuse_ends_at_arrival(
    ) {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;
        let whole_limit = DeclaredRunLimitBinding::whole("refuse_whole");
        let whole_key = whole_limit.limit_key_digest;

        // Fill the single place of `refuse_whole` (max_open = 1) via a direct send.
        let mut holder_spec = make_item(
            "refuse_whole_task",
            fx.mint_id_at_db_now().await,
            fx.period_14d_class,
            b"{\"holder\":true}",
            now,
        );
        holder_spec.declared_run_limit = Some(whole_limit.clone());
        let holder = prepare_one(&holder_spec);
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &holder,
            SendMode::Fresh,
        )
        .await
        .expect("fill refuse_whole place");

        // Second session locks the perennial_run_limit_keys row AND the
        // LOCK_NS_LIMIT_KEY advisory lock exclusively, simulating an active
        // engine transaction on that limit key.
        let lock_holder = crate::test_support::connect(fx.pool.url()).await;
        lock_holder.batch_execute("BEGIN").await.expect("begin");
        let limit_id = fx.ids.run_limits["refuse_whole"];
        lock_holder
            .query_one(
                "SELECT pg_advisory_xact_lock(1213354828, perennial.perennial_run_limit_lock_key($1, $2))",
                &[&limit_id, &whole_key],
            )
            .await
            .expect("hold limit key advisory lock");
        let _ = lock_holder
            .query_one(
                "SELECT run_limit_id FROM perennial.perennial_run_limit_keys \
                 WHERE run_limit_id = $1 AND key_digest = $2 FOR UPDATE",
                &[&limit_id, &whole_key],
            )
            .await
            .expect("hold FOR UPDATE on perennial_run_limit_keys");

        // Now run an inline limited send inside a caller transaction on a
        // separate connection: it MUST succeed without blocking and write
        // state = 7, arrives_at = due_at!
        let inline_id = fx.mint_id_at_db_now().await;
        let mut inline_spec = make_item(
            "refuse_whole_task",
            inline_id,
            fx.period_14d_class,
            b"{\"inline_limited\":true}",
            now,
        );
        inline_spec.declared_run_limit = Some(whole_limit);
        let inline_item = prepare_one(&inline_spec);
        ensure_route_priorities_for_items(
            &fx.core,
            StatementLog::Off,
            std::slice::from_ref(&inline_item),
        )
        .await
        .expect("pre-insert route priority");

        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &READ_CLOCK_AND_SETTINGS, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin caller tx");
        let written = tokio::time::timeout(
            Duration::from_secs(3),
            send_in_caller_tx(
                &mut tx,
                StatementLog::Off,
                db_name,
                &inline_item,
                SendMode::Fresh,
                deadline,
            ),
        )
        .await
        .expect("inline limited caller send must NOT block on limit key lock")
        .expect("inline limited caller send");

        match written {
            CallerSendOutcome::Written {
                outcome:
                    SendItemOutcome::Sent {
                        limit: SendLimitDisposition::ArrivesWhenDue { .. },
                        ..
                    },
                ..
            } => {}
            other => panic!("expected ArrivesWhenDue disposition, got {other:?}"),
        }
        tx.commit(deadline).await.expect("commit inline caller tx");

        // Release the engine lock holder.
        lock_holder
            .batch_execute("ROLLBACK")
            .await
            .expect("release lock holder");

        // Verify queue row is in state = 7 with arrives_at = due_at.
        let row = sql::query(
            "SELECT state, due_at, arrives_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(inline_id)
        .fetch_one(&fx.pool)
        .await
        .expect("load state-7 entry");
        let state: i16 = row.get("state");
        let due_at: DateTime<Utc> = row.get("due_at");
        let arrives_at: Option<DateTime<Utc>> = row.get("arrives_at");
        assert_eq!(state, 7);
        assert_eq!(arrives_at, Some(due_at));

        // When arrival pass runs while the REFUSE limit is full, the state-7
        // entry is refused cleanly with ended_by = 8 (REFUSED_BY_RUN_LIMIT).
        let arrival = run_arrival_pass(&fx.core, StatementLog::Off, 64)
            .await
            .expect("arrive state 7");
        assert_eq!(arrival.refused_ended, 1);

        let ended_by: i16 = sql::query_scalar(
            "SELECT ended_by FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
        )
        .bind(inline_id)
        .fetch_one(&fx.pool)
        .await
        .expect("load refused end");
        assert_eq!(ended_by, 8);
    }

    #[tokio::test]
    async fn same_db_held_call_blocks_range_close_and_reports_not_committed_after_close_and_drop() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        let cmd_id = fx.mint_id_at_db_now().await;
        let mut spec = make_item(
            "plain_task",
            cmd_id,
            fx.period_14d_class,
            b"{\"held\":true}",
            now,
        );
        spec.once = Some(SendOnce::forever("held-range-test").expect("valid key"));
        let item = prepare_one(&spec);

        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &READ_CLOCK_AND_SETTINGS, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let deferred = send_in_caller_tx(
            &mut tx,
            StatementLog::Off,
            db_name.clone(),
            &item,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("held keyed send");
        let call = match deferred {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };

        // While caller tx is open, it holds the shared id-range lock ->
        // call_answer returns NotCommittedYet even if clock advances and close
        // pass runs (close uses pg_try_advisory_xact_lock and skips without waiting!).
        let _ = fx.advance_clock(Duration::from_secs(20 * 86_400)).await;
        let close_while_open =
            close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("close pass while caller tx holds range lock");
        assert!(
            close_while_open.busy_count() >= 1,
            "open caller tx holding shared id-range lock must prevent range close"
        );
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call)
                .await
                .expect("call_answer while open"),
            CallAnswerOutcome::NotCommittedYet
        );

        // Roll back caller tx -> the caller transaction aborted, so call_answer
        // reads NotCommitted at once, while the id range is still open.
        tx.rollback(deadline).await;
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call)
                .await
                .expect("call_answer after rollback"),
            CallAnswerOutcome::NotCommitted
        );
        let close_after_rollback =
            close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("close pass after rollback");
        assert!(close_after_rollback.closed_count() >= 1);
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call)
                .await
                .expect("call_answer after range closed"),
            CallAnswerOutcome::NotCommitted
        );

        // The caller transaction status is read first: after the rollback the
        // answer stays NotCommitted even after the range is dropped.
        let _ = fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let drop_report = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .expect("drop expired ranges");
        assert!(drop_report
            .fact_outcomes
            .iter()
            .any(|o| matches!(o, RangeDropOutcome::Dropped { .. })));
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call)
                .await
                .expect("call_answer after drop"),
            CallAnswerOutcome::NotCommitted
        );
    }

    #[tokio::test]
    async fn a_rolled_back_held_call_reads_not_committed_before_range_loss_and_an_old_xid_is_unknowable(
    ) {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        let cmd_id = fx.mint_id_at_db_now().await;
        let mut spec = make_item(
            "plain_task",
            cmd_id,
            fx.period_14d_class,
            b"{\"held\":true,\"loss\":1}",
            now,
        );
        spec.once = Some(SendOnce::forever("held-loss-test").expect("valid key"));
        let item = prepare_one(&spec);

        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &READ_CLOCK_AND_SETTINGS, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let deferred = send_in_caller_tx(
            &mut tx,
            StatementLog::Off,
            db_name.clone(),
            &item,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("held keyed send");
        let call = match deferred {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };
        tx.rollback(deadline).await;

        // Scenario A: a sweep mark past the command id and a dropped range
        // must not hide the aborted caller transaction.
        let future_mark = now + ChronoDuration::hours(2);
        let _ = sql::query(
            "UPDATE perennial.perennial_sweep_marks SET deleted_below = $1 WHERE record_kind = 1",
        )
        .bind(future_mark)
        .execute(&fx.pool)
        .await
        .expect("raise caller command sweep mark");
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call)
                .await
                .expect("call_answer of rolled back call past sweep mark"),
            CallAnswerOutcome::NotCommitted
        );

        // Scenario B: a caller transaction id older than the commit log that
        // pg_xact_status cannot know (NULL) answers OutcomeUnknowable.
        let old_id = fx.mint_id_at_db_now().await;
        let old_call = DeferredCallRecord {
            app_database: db_name.clone(),
            storage: DeferredCallStorage::SameDbHeld,
            verb: DeferredVerb::of(CallerCommandKind::TaskSend, Keying::Keyed),
            command_id: old_id,
            caller_transaction: Some(CallerTransactionId::for_test(3)),
            run_entries: vec![DeferredRunEntry::in_class(old_id, fx.period_14d_class)],
            definition: RunDefinition::Task {
                task_name: "plain_task".to_owned(),
            },
        };
        let answer = call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &old_call)
            .await
            .expect("call_answer of old transaction id");
        match answer {
            CallAnswerOutcome::OutcomeUnknowable(
                OutcomeUnknowableReason::CallerTransactionStatusUnknown { transaction },
            ) => assert_eq!(transaction.as_i64(), 3),
            other => panic!("expected CallerTransactionStatusUnknown, got {other:?}"),
        }
    }

    /// The app kept a held call of a transaction that committed, and the server
    /// that has the database after a failover did not receive the commit: the
    /// next transaction id of this server is below the id of the call.
    #[tokio::test]
    async fn a_held_call_whose_commit_a_failover_lost_reads_not_committed() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let command_id = fx.mint_id_at_db_now().await;
        let call = DeferredCallRecord {
            app_database: db_name.clone(),
            storage: DeferredCallStorage::SameDbHeld,
            verb: DeferredVerb::of(CallerCommandKind::TaskSend, Keying::Keyed),
            command_id,
            caller_transaction: Some(CallerTransactionId::for_test(i64::MAX / 2)),
            run_entries: vec![DeferredRunEntry::in_class(command_id, fx.period_14d_class)],
            definition: RunDefinition::Task {
                task_name: "plain_task".to_owned(),
            },
        };

        let answer = call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call).await;
        assert!(
            matches!(answer, Ok(CallAnswerOutcome::NotCommitted)),
            "got {answer:?}"
        );

        // A record that the retention may have deleted: the call can have applied before the
        // database came to this server.
        let _ = sql::query(
            "UPDATE perennial.perennial_sweep_marks \
             SET deleted_below = perennial.perennial_now() + interval '2 hours' WHERE record_kind = 1",
        )
        .execute(&fx.pool)
        .await
        .expect("raise the sweep mark of the caller commands");
        let answer = call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call).await;
        assert!(
            matches!(
                answer,
                Ok(CallAnswerOutcome::OutcomeUnknowable(
                    OutcomeUnknowableReason::SweptPastMark { .. }
                ))
            ),
            "got {answer:?}"
        );
    }

    #[tokio::test]
    async fn sweep_mark_applies_to_held_calls_only_and_not_inline_calls() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        // Mint an inline unkeyed call and a held keyed call that both roll back.
        let inline_id = fx.mint_id_at_db_now().await;
        let held_id = fx.mint_id_at_db_now().await;

        let inline_call = DeferredCallRecord {
            app_database: db_name.clone(),
            storage: DeferredCallStorage::SameDbInline,
            verb: DeferredVerb::of(CallerCommandKind::TaskSend, Keying::Unkeyed),
            command_id: inline_id,
            caller_transaction: None,
            run_entries: vec![DeferredRunEntry::in_class(inline_id, fx.period_14d_class)],
            definition: RunDefinition::Task {
                task_name: "billing_task".to_owned(),
            },
        };
        let held_call = DeferredCallRecord {
            app_database: db_name.clone(),
            storage: DeferredCallStorage::SameDbHeld,
            verb: DeferredVerb::of(CallerCommandKind::TaskSend, Keying::Unkeyed),
            command_id: held_id,
            caller_transaction: None,
            run_entries: vec![DeferredRunEntry::in_class(held_id, fx.period_14d_class)],
            definition: RunDefinition::Task {
                task_name: "billing_task".to_owned(),
            },
        };

        // Raise perennial_sweep_marks (record_kind = 1) past both IDs while the
        // period range is still open.
        let future_mark = now + ChronoDuration::hours(2);
        let _ = sql::query(
            "UPDATE perennial.perennial_sweep_marks SET deleted_below = $1 WHERE record_kind = 1",
        )
        .bind(future_mark)
        .execute(&fx.pool)
        .await
        .expect("raise caller command sweep mark");

        // Held call -> OutcomeUnknowable(SweptPastMark).
        assert!(matches!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &held_call)
                .await
                .expect("held call past sweep mark"),
            CallAnswerOutcome::OutcomeUnknowable(OutcomeUnknowableReason::SweptPastMark { .. })
        ));
        // Inline call ignores caller-command sweep mark -> still NotCommittedYet
        // because its period range is open!
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &inline_call)
                .await
                .expect("inline call ignores sweep mark"),
            CallAnswerOutcome::NotCommittedYet
        );
    }

    #[tokio::test]
    async fn separate_app_db_outbox_lock_three_step_call_answer_and_verification() {
        let fx = TaskSendFixture::new().await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 6);
        let db_name = AppDatabaseName::parse("billing_app").expect("valid db name");
        let outbox = AppOutbox::in_public_schema_without_notice(db_name.clone());

        // Perennial DB must NEVER contain perennial_app_outbox.
        let perennial_has_outbox: bool =
            sql::query_scalar("SELECT to_regclass('perennial.perennial_app_outbox') IS NOT NULL")
                .fetch_one(&fx.pool)
                .await
                .expect("check Perennial DB has no perennial_app_outbox");
        assert!(
            !perennial_has_outbox,
            "perennial_app_outbox must NEVER exist in the Perennial baseline schema"
        );

        // Verification refuses missing table on separate app DB and refuses
        // pointing separate config at the Perennial DB itself.
        let missing = verify_separate_app_database(&fx.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect_err("missing perennial_app_outbox must be refused");
        assert!(matches!(missing, OutboxError::AppOutboxTableMissing));

        let same_db_err =
            verify_separate_app_database(&fx.core, &fx.core, &outbox, StatementLog::Off)
                .await
                .expect_err("separate app DB pointing to Perennial DB must be refused");
        assert!(matches!(
            same_db_err,
            OutboxError::SeparateDatabaseIsEngineDatabase { .. }
        ));

        // Install perennial_app_outbox on the separate app DB and verify again.
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install perennial_app_outbox");
        // Idempotent re-install succeeds.
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("idempotent re-install");
        verify_separate_app_database(&fx.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect("separate app DB verified");

        let now = fx.db_now().await;
        let open_id = fx.mint_id_at_db_now().await;
        let item = prepare_one(&make_item(
            "plain_task",
            open_id,
            fx.period_14d_class,
            b"{\"outbox\":1}",
            now,
        ));

        let app_deadline = app_pool.caller_work_deadline();
        let mut app_conn = checkout_batch(&app_pool, &TRY_APP_OUTBOX_CALL_LOCK, app_deadline)
            .await
            .expect("checkout app conn");
        let mut app_tx = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin app tx");
        let call = outbox_send_in_tx(
            &mut app_tx,
            StatementLog::Off,
            &outbox,
            &item,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("insert app outbox row");

        // While app_tx is open, concurrent call_answer_outbox MUST return
        // NotCommittedYet immediately without blocking!
        let while_open = tokio::time::timeout(
            Duration::from_secs(2),
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call),
        )
        .await
        .expect("call_answer_outbox must not block on open app_tx")
        .expect("call_answer_outbox");
        assert_eq!(while_open, CallAnswerOutcome::NotCommittedYet);

        // Commit app_tx -> before relay, call_answer_outbox returns NotYetApplied.
        app_tx.commit(app_deadline).await.expect("commit app_tx");
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call)
                .await
                .expect("call_answer after commit"),
            CallAnswerOutcome::NotYetApplied
        );

        // Rolled-back app_tx -> call_answer_outbox returns NotCommitted immediately!
        let rb_id = fx.mint_id_at_db_now().await;
        let rb_item = prepare_one(&make_item(
            "plain_task",
            rb_id,
            fx.period_14d_class,
            b"{\"outbox\":2}",
            now,
        ));
        let mut rb_tx = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin rb_tx");
        let rb_call = outbox_send_in_tx(
            &mut rb_tx,
            StatementLog::Off,
            &outbox,
            &rb_item,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("insert rb outbox row");
        rb_tx.rollback(app_deadline).await;
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &rb_call)
                .await
                .expect("call_answer after rollback"),
            CallAnswerOutcome::NotCommitted
        );

        // Advance perennial_sweep_marks (record_kind = 1) past rb_id -> OutcomeUnknowable!
        let future_mark = now + ChronoDuration::hours(2);
        let _ = sql::query(
            "UPDATE perennial.perennial_sweep_marks SET deleted_below = $1 WHERE record_kind = 1",
        )
        .bind(future_mark)
        .execute(&fx.pool)
        .await
        .expect("raise caller command sweep mark");
        assert!(matches!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &rb_call)
                .await
                .expect("call_answer past sweep mark"),
            CallAnswerOutcome::OutcomeUnknowable(OutcomeUnknowableReason::SweptPastMark { .. })
        ));
    }

    #[tokio::test]
    async fn install_app_outbox_creates_once_reports_current_and_refuses_an_old_table_and_the_perennial_database(
    ) {
        let fx = TaskSendFixture::new().await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
        let db_name = AppDatabaseName::parse("storefront").expect("valid db name");
        let outbox = AppOutbox::in_public_schema_without_notice(db_name);

        let first = install_app_outbox(&fx.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect("the first install creates the outbox table");
        assert_eq!(first, OutboxInstallState::Installed);
        let second = install_app_outbox(&fx.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect("the second install finds the current outbox table");
        assert_eq!(second, OutboxInstallState::AlreadyCurrent);

        let same = install_app_outbox(&fx.core, &fx.core, &outbox, StatementLog::Off)
            .await
            .expect_err("the Perennial database has no separate outbox table");
        assert!(
            matches!(same, OutboxError::SeparateDatabaseIsEngineDatabase { .. }),
            "{same:?}"
        );

        app_db
            .client()
            .batch_execute(
                "DROP TABLE public.perennial_app_outbox; \
                 CREATE TABLE public.perennial_app_outbox \
                 (command_id uuid PRIMARY KEY, kind smallint NOT NULL)",
            )
            .await
            .expect("replace the table with an old one");
        let old = install_app_outbox(&fx.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect_err("an old table is refused");
        match old {
            OutboxError::AppOutboxSchemaOld { detail } => {
                assert!(detail.contains("pre-1.0"), "{detail}");
                assert!(detail.contains("drop the old table"), "{detail}");
                assert!(detail.contains("install_outbox"), "{detail}");
            }
            other => panic!("expected AppOutboxSchemaOld, got {other:?}"),
        }

        app_pool.close();
        app_db.drop().await;
    }
}
