//! Bounded worker relay for same-database held caller commands
//! (`perennial_caller_commands`, `state = 1`) and separate app-database outbox
//! rows (`perennial_app_outbox`, in the declared schema of each app database).
//! Each separate app database is relayed when its relay wake says (the
//! `wake` module): at a notice and at a safety pass, or at a poll interval.
//!
//! Operating invariants:
//! - One command per synchronous `READ COMMITTED` engine transaction, and for
//!   the outbox rows of an app database one group of neighbouring task sends (the
//!   `send_group` module). A pass tries at most `RELAY_BATCH` (64) commands, reads
//!   the stop of its relay before each transaction, and passes over the commands
//!   that stay queued. The next pass
//!   goes on behind the last tried command (the `walk` module).
//! - Lock order: the caller command row in `perennial_caller_commands` is locked
//!   FIRST (via `FOR UPDATE SKIP LOCKED` for same-DB held rows, or via the
//!   primary-key `INSERT ... ON CONFLICT (command_id) DO NOTHING` placeholder
//!   for separate app-DB outbox rows), before any apply advisory locks or
//!   in-flight rows.
//! - The commands of one caller's transaction are applied in the order of their
//!   calls: a command that stays queued holds back the later calls of its
//!   transaction, and a relay passes over a transaction while another relay
//!   holds its oldest queued command. Two relays apply the held commands of two
//!   transactions at the same time.
//! - A wait for one lock in the transaction of a command ends after
//!   `RELAY_LOCK_WAIT`, so a run that another session holds locked holds up its
//!   own commands and not those of the other callers.
//! - The relay lock of a separate app database (`LOCK_NS_APP_OUTBOX_RELAY`,
//!   second key `hashtext(<app database name>)`): the transaction that
//!   applies an outbox row tries it in the statement of its slot claim,
//!   before the claim's insert. A relay that does not get it writes nothing,
//!   waits for nothing, and ends its pass over that app database: another
//!   relay applies a row of the same outbox now. So one relay applies the
//!   rows of an outbox at a time, oldest first, and no relay waits for
//!   another's slot row. A tried lock never waits, so it stays outside the
//!   lock order. Two app databases whose names share a hash share one relay
//!   lock: more skipped passes, never a wrong result.
//! - Applies task sends (`kind = 3`), task reruns (`kind = 4`) and task send
//!   batches (`kind = 7`) using [`SendMode::Repeat`], held workflow starts
//!   (`kind = 1`) and start batches (`kind = 6`) in the root start's repeat
//!   mode, held workflow reruns (`kind = 8`, a root start with the rerun
//!   lineage in repeat mode), and held signals (`kind = 2`) and
//!   signal-or-start calls (`kind = 5`, its start in repeat mode), so commands
//!   that sat queued past
//!   `MAX_CLIENT_CLOCK_SKEW_SECS` still apply cleanly. Every kind comes from
//!   either source: a held row on the Perennial database or an outbox row of a
//!   separate app database.
//! - A held signal whose run does not exist stays queued while a queued
//!   command can still make that run (the `start_of_run` module). It is not a
//!   failure, and the pass goes on with the next command.
//! - The id of a run holds the time of its call, and that time can be days ago
//!   when the relay applies the call. A closed id range of a run opens again
//!   with the apply, and a missing one is made (the `run_ranges` module). A run
//!   whose time is ahead of the ranges waits for its range: its command stays
//!   queued, and the pass goes on with the next command.
//! - The values of a held signal are stored encoded with the call id as their
//!   codec root; the apply decodes them with the app's value codec (the
//!   relay's argument) and encodes them again for the receiving run's tree. A
//!   codec that fails leaves the command queued (the `value_failure` module).
//! - Durable apply-time refusals (`KeyConflict`, `RunLimitFull`, a partition
//!   range that retention took, duplicate `task_run_id`, deployment/validation
//!   errors, or malformed payloads) roll back only the inner savepoint and commit
//!   `state = 2, answer = 3, answer_detail = <refusal>, payload = NULL` so
//!   `call_answer` returns [`CallAnswerOutcome::RefusedAtApply`].
//! - Every other end of a command follows one rule for every kind (the
//!   `pass` module): the whole transaction rolls back, the command stays queued,
//!   and the pass reports it with its command id and cause. The pass goes on
//!   behind the caller's transaction of the command, also when the command ran
//!   out of its own time. Only a failure that the next command would meet too (a
//!   lost connection, a full server such as `53200`) ends the pass.
//! - Separate app-database outbox relay commits the `state = 2` row in
//!   `perennial_caller_commands` on the Perennial database FIRST, and only THEN
//!   deletes the row from `perennial_app_outbox` on the app database. If the
//!   worker crashes between the Perennial commit and the app-DB delete, the next
//!   relay sees the existing `state = 2` row on the Perennial database and
//!   deletes the app-DB row idempotently without re-applying.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_db::db::IsolationLevel;
use perennial_core_db::db::{
    CorePool, ParameterType, SqlScript, Transaction, TypedStatement, WorkDeadline,
};
#[cfg(any(test, feature = "test-support"))]
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::value_codec::{ValueCodec, ValueCodecError};
use perennial_core_model::events::{HeldCallRefusalNotice, HeldCallVerbNotice};
use perennial_core_operations::client_calls::refusal_of::stored_code::{
    stored_refusal_code_of, StoredRefusalCode,
};
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::claims::{is_undefined_table, retention_leaf_name};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, query_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::enqueue_task::{
    apply_rerun_item_on_tx, apply_send_items_with_lineage_on_tx, CallLock, RerunLineage, SendMode,
    SendTaskError,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::retention_family_of_task_run_id;
use perennial_core_store::broker::outbox::{
    decode_caller_command_payload, encode_applied_answer, encode_task_rerun_applied_answer,
    AppOutbox, CallRefusedAtApply, CallerCommandAnswerCode, CallerCommandKind,
    DecodedCallerCommand, HeldCallOrigin, HeldSignalKind, HeldWorkflowKind, OutboxError,
    TaskRerunCommandPayload,
};
use perennial_core_store::broker::range_absence::{absence_in, range_absence_columns, RangeSeen};
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::partitions::call_ranges::RunOfCall;
use perennial_core_store::history::partitions::range_of_id::range_of_id;
use perennial_core_store::history::reads::TaskAbsenceReason;

mod app_databases;
mod call_time;
#[cfg(test)]
mod caller_order_tests;
mod outbox_names;

mod pass;
#[cfg(test)]
mod pass_bound_tests;
mod refused_call;
#[cfg(test)]
mod refused_call_tests;
mod registered_names;
#[cfg(test)]
mod relay_lock_tests;
#[cfg(test)]
mod run_range_tests;
mod run_ranges;
mod send_group;
#[cfg(test)]
mod send_group_tests;
mod signal_apply;
mod start_of_run;
mod value_failure;
#[cfg(test)]
mod value_failure_tests;
mod wake;
#[cfg(test)]
mod wake_tests;
mod walk;
#[cfg(test)]
mod worker_pass_tests;
mod workflow_apply;

pub(crate) use app_databases::{log_relay_failures, RelayLoopInputs, RelaySource};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use app_databases::{AppDatabaseRelayOutcome, AppDatabaseRelayReport};
pub use app_databases::{AppOutboxListenStopped, AppOutboxRelayRefused, AppOutboxRelays};
#[cfg(any(test, feature = "test-support"))]
pub use pass::{
    apply_outbox_row_to_perennial, fetch_app_outbox_page, relay_app_outbox, relay_same_db_commands,
};
pub(crate) use pass::{relay_held_commands, relay_outbox, PassLimits, RelayInputs};
pub use pass::{
    CallOfNewerVersion, CallWithoutRange, RelayFailedStep, RelayFailure, WaitingSignal,
};
pub(crate) use wake::APP_DATABASE_START_WAIT;
pub use wake::{AppOutboxRelayRefusal, RELAY_LISTEN_SAFETY_PASS_EVERY};
pub use walk::NextRelayPass;
#[cfg(any(test, feature = "test-support"))]
pub use walk::PassPosition;
pub(crate) use walk::RelayWalk;

/// Locks the oldest queued held command that a relay can take: the first
/// command of a walk, with the database time of the read (the walk reads no
/// command queued after it). `$1` is the longest wait for a lock in the rest of
/// the transaction (`lock_timeout`).
///
/// The commands of one caller's transaction have one `queued_at`, the start
/// of that transaction, and ascending ids in the order of the calls. The
/// statement looks only at the oldest queued command of each transaction:
/// while another relay holds that command, the other commands of the
/// transaction are left to that relay, which reads the next one after its
/// commit. So the commands of one transaction are applied in the order of
/// their calls, and two relays apply the commands of two transactions at the
/// same time.
///
/// `state = 1` is the queued state, as `applied_at IS NULL` is. The outer
/// read tests it on the locked row, and it finds the row by its primary key.
static LOCK_FIRST_QUEUED_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_lock_first_queued_caller_command",
    "SELECT c.command_id, c.queued_at, c.kind, c.payload, perennial.perennial_now() AS read_at, \
            set_config('lock_timeout', $1, true) AS lock_wait \
     FROM ( \
         SELECT DISTINCT ON (q.queued_at) q.queued_at, q.command_id \
         FROM perennial.perennial_caller_commands q \
         WHERE q.applied_at IS NULL \
           AND q.kind IN (1, 2, 3, 4, 5, 6, 7, 8) \
         ORDER BY q.queued_at ASC, q.command_id ASC \
     ) AS oldest \
     JOIN perennial.perennial_caller_commands c ON c.command_id = oldest.command_id \
     WHERE c.state = 1 \
     ORDER BY oldest.queued_at ASC \
     LIMIT 1 \
     FOR UPDATE OF c SKIP LOCKED",
    &[ParameterType::Text],
);

/// Locks the next queued held command that a relay can take: after the key
/// that the walk read last (`$1`, `$2`), queued at or before the time of the
/// first read of the walk (`$3`). `$4` is the longest wait for a lock in the
/// rest of the transaction (`lock_timeout`). It looks at the transactions as
/// [`LOCK_FIRST_QUEUED_CALLER_COMMAND`] does, after that key.
static LOCK_NEXT_QUEUED_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_lock_next_queued_caller_command",
    "SELECT c.command_id, c.queued_at, c.kind, c.payload, \
            set_config('lock_timeout', $4, true) AS lock_wait \
     FROM ( \
         SELECT DISTINCT ON (q.queued_at) q.queued_at, q.command_id \
         FROM perennial.perennial_caller_commands q \
         WHERE q.applied_at IS NULL \
           AND q.kind IN (1, 2, 3, 4, 5, 6, 7, 8) \
           AND (q.queued_at, q.command_id) > ($1, $2) \
           AND q.queued_at <= $3 \
         ORDER BY q.queued_at ASC, q.command_id ASC \
     ) AS oldest \
     JOIN perennial.perennial_caller_commands c ON c.command_id = oldest.command_id \
     WHERE c.state = 1 \
     ORDER BY oldest.queued_at ASC \
     LIMIT 1 \
     FOR UPDATE OF c SKIP LOCKED",
    &[
        ParameterType::Timestamptz,
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Text,
    ],
);

static COMPLETE_CALLER_COMMAND: TypedStatement = TypedStatement::new(
    "relay_complete_caller_command",
    "UPDATE perennial.perennial_caller_commands \
     SET state = 2::smallint, \
         applied_at = perennial.perennial_now(), \
         answer = $2, \
         answer_detail = $3, \
         payload = NULL \
     WHERE command_id = $1",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Bytea,
    ],
);

/// Tries the relay lock of the app database `$4` (namespace `$3`), then, when
/// the lock is held by this transaction, inserts the placeholder command row
/// of an outbox row (`$1`, kind `$2`). One row: whether this transaction
/// holds the relay lock, and whether it inserted the placeholder (a
/// committed row with the id, or one of another transaction, keeps it from
/// the insert). The lock is evaluated once, before the insert. `$5` is the
/// longest wait for a lock in the rest of the transaction (`lock_timeout`).
static CLAIM_OUTBOX_COMMAND_SLOT: TypedStatement = TypedStatement::new(
    "relay_claim_outbox_command_slot",
    "WITH relay_lock AS ( \
         SELECT pg_try_advisory_xact_lock($3, hashtext($4)) AS held \
     ), claimed AS ( \
         INSERT INTO perennial.perennial_caller_commands ( \
             command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail \
         ) \
         SELECT $1, perennial.perennial_now(), NULL, $2, 1::smallint, NULL, '\\x00'::bytea, NULL \
         FROM relay_lock \
         WHERE relay_lock.held \
         ON CONFLICT (command_id) DO NOTHING \
         RETURNING command_id \
     ) \
     SELECT relay_lock.held AS relay_lock_held, \
            EXISTS (SELECT 1 FROM claimed) AS slot_claimed, \
            set_config('lock_timeout', $5, true) AS lock_wait \
     FROM relay_lock",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

static READ_EXISTING_COMMAND_STATE: TypedStatement = TypedStatement::new(
    "relay_read_existing_command_state",
    "SELECT state \
     FROM perennial.perennial_caller_commands \
     WHERE command_id = $1 \
     FOR SHARE",
    &[ParameterType::Uuid],
);

static SAVEPOINT_RELAY_APPLY: SqlScript =
    SqlScript::new("relay_savepoint_apply", "SAVEPOINT perennial_relay_apply");
static RELEASE_SAVEPOINT_RELAY_APPLY: SqlScript = SqlScript::new(
    "relay_release_savepoint_apply",
    "RELEASE SAVEPOINT perennial_relay_apply",
);
static ROLLBACK_SAVEPOINT_RELAY_APPLY: SqlScript = SqlScript::new(
    "relay_rollback_savepoint_apply",
    "ROLLBACK TO SAVEPOINT perennial_relay_apply",
);
static SAVEPOINT_RELAY_LEAF: SqlScript =
    SqlScript::new("relay_savepoint_leaf", "SAVEPOINT perennial_relay_leaf");
static RELEASE_SAVEPOINT_RELAY_LEAF: SqlScript = SqlScript::new(
    "relay_release_savepoint_leaf",
    "RELEASE SAVEPOINT perennial_relay_leaf",
);
static ROLLBACK_SAVEPOINT_RELAY_LEAF: SqlScript = SqlScript::new(
    "relay_rollback_savepoint_leaf",
    "ROLLBACK TO SAVEPOINT perennial_relay_leaf",
);

static RELAY_CHECK_RERUN_SOURCE_LIVE: TypedStatement = TypedStatement::new(
    "relay_check_rerun_source_live",
    "SELECT 1 AS live FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    &[ParameterType::Uuid],
);

static RELAY_LOAD_FAMILY_CLASSES: TypedStatement = TypedStatement::new(
    "relay_load_family_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = $1 \
       AND ($2::smallint IS NULL OR retention_class_id = $2) \
     ORDER BY retention_class_id ASC",
    &[ParameterType::Int2, ParameterType::Int2],
);

static RELAY_PROBE_COVERING_RANGES: TypedStatement = TypedStatement::new(
    "relay_probe_covering_ranges",
    concat!(
        "SELECT ",
        range_absence_columns!(),
        " \
     FROM perennial.perennial_retention_classes rc JOIN ",
        range_of_id!("rc.retention_class_id", "$3"),
        " \
     WHERE rc.family = $1 \
       AND rc.kind = 1 \
       AND ($2::smallint IS NULL OR rc.retention_class_id = $2)"
    ),
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
    ],
);

/// One queued row fetched from `perennial_app_outbox` on a separate app database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppOutboxRow {
    pub command_id: Uuid,
    pub queued_at: DateTime<Utc>,
    pub kind: i16,
    pub payload: Vec<u8>,
}

/// A held call that its apply refused, as its feed event tells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedCall {
    pub verb: HeldCallVerbNotice,
    pub refusal: HeldCallRefusalNotice,
}

/// Outcome of applying one [`AppOutboxRow`] to the Perennial database before
/// deleting the app-database outbox row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxApplyOutcome {
    /// Applied and committed in `perennial_caller_commands` (`state = 2`).
    Applied,
    /// Single keyed send replayed an existing task run (`state = 2, answer = 2`).
    KeyReplayed,
    /// Durably refused at apply time (`state = 2, answer = 3`).
    Refused(RefusedCall),
    /// Row was already committed in `perennial_caller_commands` (`state = 2`) by
    /// a prior relay run before a crash or by a concurrent worker. Nothing was
    /// re-applied; the app-database outbox row may now be deleted safely.
    AlreadyApplied,
    /// Nothing committed and no failure: a key moved in every try, or the
    /// command row exists in another state. Keep the app-database outbox row
    /// for the next pass.
    TransientDeferred,
    /// Nothing committed and no failure: no id range holds the id of the run
    /// `run_id` of the command. Its time is ahead of the ranges, or another
    /// worker makes the range now. Keep the app-database outbox row; the pass
    /// goes on.
    WaitsForRange {
        retention_class_id: i16,
        run_id: Uuid,
    },
    /// Nothing committed and no failure: the row is a signal to
    /// `workflow_run_id`, which does not exist while a queued command can
    /// still make it. Keep the app-database outbox row; the pass goes on.
    WaitsForStart { workflow_run_id: Uuid },
    /// Nothing committed and no failure: a newer client wrote the row, in the
    /// payload version `payload_version`. Keep the app-database outbox row for a
    /// worker that knows the version; the pass goes on.
    WaitsForNewerWorker { payload_version: u8 },
    /// Another relay holds the relay lock of the app database: it applies a
    /// row of the same outbox now. Nothing was written and nothing waited;
    /// the outbox row stays, and the pass over that app database ends.
    RelayLockHeldByAnotherRelay,
}

/// Whether a relay pass over the outbox of a separate app database met the
/// relay lock of that app database held by another relay.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RelayLockMeeting {
    /// The pass took the relay lock at every row it reached (always so for
    /// the held commands of the Perennial database, which take no relay lock).
    #[default]
    NotMet,
    /// Another relay held the lock at the outbox row `command_id`: the pass
    /// ended there without waiting, and the row stays for that relay.
    HeldByAnotherRelay { command_id: Uuid },
}

/// Counters and failures of one bounded relay pass over one source.
#[derive(Debug, Default)]
pub struct RelayPassReport {
    /// Commands applied with `answer = 1` (single send created or batch committed).
    pub applied: usize,
    /// Single keyed sends that replayed an existing run (`answer = 2`).
    pub replayed: usize,
    /// The commands recorded with a durable apply-time refusal (`answer = 3`),
    /// in pass order.
    pub refused: Vec<RefusedCall>,
    /// Separate app-DB outbox rows whose `state = 2` record already existed on
    /// the Perennial database (crash-replay cleanup without re-applying).
    pub already_applied_cleaned: usize,
    /// Commands that stay queued for a reason that passes by itself: a key that
    /// moved in every try, and the command of
    /// [`Self::stopped_by_retryable_failure`].
    pub transient_deferred: usize,
    /// The signals whose receiving run does not exist while a queued command
    /// can still make it, in pass order. Each stays queued; the pass went on
    /// after each.
    pub waiting_for_start: Vec<WaitingSignal>,
    /// The commands with a run whose id no id range holds, in pass order. Each
    /// stays queued; the pass went on after each.
    pub waiting_for_range: Vec<CallWithoutRange>,
    /// The commands in a payload version that is newer than this build, in pass
    /// order. Each stays queued for a newer worker; the pass went on after each.
    pub waiting_for_newer_worker: Vec<CallOfNewerVersion>,
    /// The commands that ran out of their own time, in pass order: the deadline
    /// of the transaction of the command passed, or a lock was held for longer
    /// than `RELAY_LOCK_WAIT`. Each stays queued; the pass went on after each.
    pub ran_out_of_time: Vec<RelayFailure>,
    /// The commands that failed with another error than a retryable database
    /// failure, in pass order. Each stays queued; the pass went on after each.
    pub failed: Vec<RelayFailure>,
    /// The retryable failure that stopped the pass, when one did: the next
    /// command would meet it too. Its command stays queued and is counted in
    /// `transient_deferred`.
    pub stopped_by_retryable_failure: Option<RelayFailure>,
    /// Whether the pass ended at the relay lock of its app database, held by
    /// another relay.
    pub relay_lock: RelayLockMeeting,
    /// When the relay passes again.
    pub next_pass: NextRelayPass,
}

impl RelayPassReport {
    /// Total commands finalized (applied, replayed, refused, or crash-cleaned).
    pub const fn total_processed(&self) -> usize {
        self.applied + self.replayed + self.refused.len() + self.already_applied_cleaned
    }

    /// Whether the relay passes again at once, with no wait for its next wake
    /// ([`Self::next_pass`]). Pure.
    pub const fn asks_for_another_pass(&self) -> bool {
        match self.next_pass {
            NextRelayPass::AtOnce => true,
            NextRelayPass::AtTheNextWake => false,
        }
    }
}

/// Errors produced by relay operations.
#[derive(Debug, thiserror::Error)]
pub enum RelayError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Outbox(#[from] OutboxError),
    /// The app's value codec did not read or write a value of the command: it
    /// raised, the worker has no codec for the value, or the value has no
    /// codec header that this build knows. None of these is a property of the
    /// call.
    #[error("the value codec failed: {0}")]
    ValueCodec(ValueCodecError),
    /// The rerun of an outbox row could not be prepared, and the cause is no
    /// answer of the call.
    #[error("the rerun could not be prepared: {cause}")]
    RerunNotPrepared { cause: String },
    /// The id range of a run of the command could not be opened again or made.
    #[error("the id range of a run of the command could not be opened or made: {0}")]
    IdRange(HistoryError),
}

impl RelayError {
    /// Whether the pass failed because its pool is closed. Pure.
    pub fn pool_is_closed(&self) -> bool {
        match self {
            Self::Broker(error) | Self::Outbox(OutboxError::Broker(error)) => {
                error.pool_is_closed()
            }
            Self::IdRange(error) => error.pool_is_closed(),
            Self::Outbox(_) | Self::ValueCodec(_) | Self::RerunNotPrepared { .. } => false,
        }
    }
}

/// How the relay treats a task command (send, rerun, send batch) that did
/// not apply.
enum RelayApplyDisposition {
    /// A refusal that the command row stores.
    TerminalRefusal(CallRefusedAtApply),
    /// The id range of a run of the command does not take the run: the
    /// `run_ranges` module gets the range back.
    RangeNotOpen(run_ranges::RangeNotOpen),
    /// The database failed the apply: the relay pass applies its one rule.
    Database(BrokerError),
}

enum InnerTxApplyResult {
    Applied {
        answer_code: CallerCommandAnswerCode,
        answer_detail: Vec<u8>,
        poke_notices: bool,
    },
    /// Nothing of the call was written. The refusal is its final answer.
    Refused(CallRefusedAtApply),
    /// Nothing to commit and no failure: the command stays queued for a later
    /// pass (a key moved in every try).
    Transient,
    /// Nothing to commit and no failure: the command is a signal whose run
    /// does not exist, and a queued command can still make it.
    WaitsForStart { workflow_run_id: Uuid },
    /// Nothing to commit and no failure: the payload has a version that is newer
    /// than this build. A worker of the build that wrote it applies it.
    OfNewerVersion { payload_version: u8 },
    /// Nothing is written: an id range of `runs`, the runs that the command
    /// makes, is closed. `refusal` is the answer of the command when the range
    /// does not open again.
    RangeClosed {
        runs: Vec<RunOfCall>,
        refusal: CallRefusedAtApply,
    },
    /// Nothing is written: no id range holds the id of a run of the command.
    NoRange(run_ranges::RunsWithoutRange),
}

/// Deletes one already-committed outbox row from the table of `outbox` on
/// the separate app database. Must only be called AFTER
/// [`apply_outbox_row_to_perennial`] committed on the Perennial database.
pub(crate) async fn delete_app_outbox_row(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    command_id: Uuid,
) -> Result<bool, RelayError> {
    let delete = &outbox.statements().delete_row;
    let deadline = app_pool.worker_parent_work_deadline();
    let mut app_conn = checkout_batch(app_pool, delete, deadline).await?;
    let bound = delete.bind().value(&command_id).finish();
    log.log(delete);
    let deleted = app_conn
        .execute(&bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(deleted > 0)
}

/// Deletes the outbox rows of the commands `command_ids` of one group. Must only be
/// called after their command rows are committed in state 2.
///
/// Errors: the checkout or the statement failed. The rows are all deleted or all
/// left.
pub(crate) async fn delete_app_outbox_rows(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
    command_ids: &[Uuid],
) -> Result<(), BrokerError> {
    let delete = &outbox.statements().delete_rows;
    let deadline = app_pool.worker_parent_work_deadline();
    let mut app_conn = checkout_batch(app_pool, delete, deadline).await?;
    let bound = delete.bind().value(&command_ids).finish();
    log.log(delete);
    // Fewer rows than commands: another relay deleted them first.
    let _deleted: u64 = app_conn.execute(&bound, deadline).await?;
    Ok(())
}

/// The apply path of a caller command kind.
enum ApplyPath {
    HeldWorkflow(HeldWorkflowKind),
    HeldWorkflowRerun,
    HeldSignal(HeldSignalKind),
    /// Task sends, reruns and send batches.
    TaskCommand,
}

const fn apply_path_of(kind: CallerCommandKind) -> ApplyPath {
    match kind {
        CallerCommandKind::WorkflowStart => ApplyPath::HeldWorkflow(HeldWorkflowKind::Start),
        CallerCommandKind::WorkflowStartBatch => {
            ApplyPath::HeldWorkflow(HeldWorkflowKind::StartBatch)
        }
        CallerCommandKind::Signal => ApplyPath::HeldSignal(HeldSignalKind::Signal),
        CallerCommandKind::SignalOrStart => ApplyPath::HeldSignal(HeldSignalKind::SignalOrStart),
        CallerCommandKind::WorkflowRerun => ApplyPath::HeldWorkflowRerun,
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::TaskSendBatch => ApplyPath::TaskCommand,
    }
}

async fn apply_outbox_names_command(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    start_queues: start_of_run::StartQueues<'_>,
    command_id: Uuid,
    kind: CallerCommandKind,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    let resolved = match outbox_names::resolve_outbox_call(tx, log, codec, kind, payload, deadline)
        .await
    {
        Ok(resolved) => resolved,
        Err(outbox_names::ResolveError::Refused(refusal)) => {
            return Ok(InnerTxApplyResult::Refused(refusal))
        }
        Err(outbox_names::ResolveError::Database(error)) => return Err(RelayError::Broker(error)),
        Err(outbox_names::ResolveError::StaysQueued(failure)) => return Err(failure),
    };
    match resolved {
        outbox_names::ResolvedOutbox::TaskSend(item) => {
            apply_task_command_decoded(
                tx,
                log,
                kind,
                DecodedCallerCommand::TaskSend(item),
                HeldCallOrigin::Caller,
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::TaskSendBatch(batch) => {
            apply_task_command_decoded(
                tx,
                log,
                kind,
                DecodedCallerCommand::TaskSendBatch(batch),
                HeldCallOrigin::Caller,
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::TaskRerun(rerun) => {
            apply_task_command_decoded(
                tx,
                log,
                kind,
                DecodedCallerCommand::TaskRerun(Box::new(rerun)),
                HeldCallOrigin::Caller,
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::Start(mut item) => {
            workflow_apply::apply_held_workflow_items(
                tx,
                log,
                HeldWorkflowKind::Start,
                std::slice::from_mut(&mut *item),
                HeldCallOrigin::Caller,
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::StartBatch(mut batch) => {
            workflow_apply::apply_held_workflow_items(
                tx,
                log,
                HeldWorkflowKind::StartBatch,
                &mut batch.items,
                HeldCallOrigin::Caller,
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::WorkflowRerun(mut command, form) => {
            workflow_apply::apply_workflow_rerun_command(
                tx,
                log,
                &mut command,
                HeldCallOrigin::Caller,
                Some(form),
                deadline,
            )
            .await
        }
        outbox_names::ResolvedOutbox::Signal(command) => {
            let apply = signal_apply::HeldSignalApply {
                log,
                codec,
                command_id,
                kind: HeldSignalKind::Signal,
                start_queues,
                deadline,
            };
            signal_apply::apply_signal_command(tx, &apply, command, HeldCallOrigin::Caller).await
        }
        outbox_names::ResolvedOutbox::SignalOrStart { start, values } => {
            let apply = signal_apply::HeldSignalApply {
                log,
                codec,
                command_id,
                kind: HeldSignalKind::SignalOrStart,
                start_queues,
                deadline,
            };
            let command = perennial_core_store::broker::outbox::HeldSignalCommand::SignalOrStart {
                start,
                values,
            };
            signal_apply::apply_signal_command(tx, &apply, command, HeldCallOrigin::Caller).await
        }
    }
}

/// A payload version that this build applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KnownPayload {
    /// The names of a call, which the relay resolves: an outbox row.
    Names,
    /// The prepared call: a held row of the Perennial database.
    Prepared,
}

/// What the version byte of a command payload says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PayloadForm {
    Known(KnownPayload),
    /// Above each version of this build: a newer client wrote the payload, as in a
    /// rolling deploy.
    OfNewerVersion {
        payload_version: u8,
    },
    /// No byte, or a version that no released client writes.
    Malformed,
}

/// Pure.
const fn payload_form_of(payload: &[u8]) -> PayloadForm {
    use perennial_core_store::broker::outbox::call_names::OUTBOX_PAYLOAD_VERSION;
    use perennial_core_store::broker::outbox::COMMAND_PAYLOAD_VERSION;
    const NEWEST_KNOWN_VERSION: u8 = if OUTBOX_PAYLOAD_VERSION > COMMAND_PAYLOAD_VERSION {
        OUTBOX_PAYLOAD_VERSION
    } else {
        COMMAND_PAYLOAD_VERSION
    };
    match payload.first() {
        Some(&OUTBOX_PAYLOAD_VERSION) => PayloadForm::Known(KnownPayload::Names),
        Some(&COMMAND_PAYLOAD_VERSION) => PayloadForm::Known(KnownPayload::Prepared),
        Some(&version) if version > NEWEST_KNOWN_VERSION => PayloadForm::OfNewerVersion {
            payload_version: version,
        },
        Some(_) | None => PayloadForm::Malformed,
    }
}

async fn apply_command_inside_locked_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    start_queues: start_of_run::StartQueues<'_>,
    command_id: Uuid,
    kind_raw: i16,
    payload: Option<&[u8]>,
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    let Some(payload_bytes) = payload else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    let form = match payload_form_of(payload_bytes) {
        PayloadForm::Known(form) => form,
        // Before the kind: a newer client can write a kind of its own.
        PayloadForm::OfNewerVersion { payload_version } => {
            return Ok(InnerTxApplyResult::OfNewerVersion { payload_version })
        }
        PayloadForm::Malformed => {
            return Ok(InnerTxApplyResult::Refused(
                CallRefusedAtApply::PayloadMalformed,
            ))
        }
    };
    let Some(kind) = CallerCommandKind::from_db_code(kind_raw) else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    if form == KnownPayload::Names {
        return apply_outbox_names_command(
            tx,
            log,
            codec,
            start_queues,
            command_id,
            kind,
            payload_bytes,
            deadline,
        )
        .await;
    }
    match apply_path_of(kind) {
        ApplyPath::HeldSignal(signal_kind) => {
            let apply = signal_apply::HeldSignalApply {
                log,
                codec,
                command_id,
                kind: signal_kind,
                start_queues,
                deadline,
            };
            return signal_apply::apply_held_signal_command(tx, &apply, payload_bytes).await;
        }
        ApplyPath::HeldWorkflow(workflow_kind) => {
            return workflow_apply::apply_held_workflow_command(
                tx,
                log,
                workflow_kind,
                payload_bytes,
                deadline,
            )
            .await;
        }
        ApplyPath::HeldWorkflowRerun => {
            return workflow_apply::apply_held_workflow_rerun(tx, log, payload_bytes, deadline)
                .await;
        }
        ApplyPath::TaskCommand => {}
    }

    let Ok((decoded, origin)) = decode_caller_command_payload(kind, payload_bytes) else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    apply_task_command_decoded(tx, log, kind, decoded, origin, deadline).await
}

async fn apply_task_command_decoded(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    kind: CallerCommandKind,
    mut decoded: DecodedCallerCommand,
    origin: HeldCallOrigin,
    deadline: WorkDeadline,
) -> Result<InnerTxApplyResult, RelayError> {
    call_time::fix_task_command(&mut decoded);
    log.log_script(&SAVEPOINT_RELAY_APPLY);
    tx.run_script(&SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;

    let apply_res = match &decoded {
        DecodedCallerCommand::TaskSend(item) => {
            let lineages = [origin.send_lineage()];
            apply_send_items_with_lineage_on_tx(
                tx,
                log,
                std::slice::from_ref(item.as_ref()),
                Some(&lineages),
                SendMode::Repeat,
                CallLock::NotAsked,
                deadline,
            )
            .await
        }
        DecodedCallerCommand::TaskRerun(rerun_cmd) => {
            if let Some(refusal) = verify_rerun_source_in_tx(tx, log, rerun_cmd, deadline).await? {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                return Ok(InnerTxApplyResult::Refused(refusal));
            }
            let lineage = RerunLineage {
                rerun_of_task_run_id: rerun_cmd.source_task_run_id,
                rerun_root_task_run_id: rerun_cmd.rerun_root_task_run_id,
            };
            apply_rerun_item_on_tx(
                tx,
                log,
                &rerun_cmd.send,
                lineage,
                origin,
                SendMode::Repeat,
                deadline,
            )
            .await
        }
        DecodedCallerCommand::TaskSendBatch(batch) => {
            let lineages = vec![origin.send_lineage(); batch.items.len()];
            apply_send_items_with_lineage_on_tx(
                tx,
                log,
                &batch.items,
                Some(&lineages),
                SendMode::Repeat,
                CallLock::NotAsked,
                deadline,
            )
            .await
        }
    };

    match apply_res {
        Ok(applied) => {
            log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
            tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                .await
                .map_err(BrokerError::from)?;
            let (answer_code, answer_detail) = match &decoded {
                DecodedCallerCommand::TaskRerun(rerun_cmd) => {
                    let Some(first_item) = applied.answer.items.first() else {
                        return Err(RelayError::Outbox(OutboxError::CorruptCommandRecord {
                            reason: "task rerun apply produced no outcome".to_owned(),
                        }));
                    };
                    encode_task_rerun_applied_answer(
                        rerun_cmd.source_task_run_id,
                        rerun_cmd.rerun_root_task_run_id,
                        first_item,
                    )?
                }
                DecodedCallerCommand::TaskSend(_) | DecodedCallerCommand::TaskSendBatch(_) => {
                    encode_applied_answer(kind, &applied.answer)?
                }
            };
            let poke_notices = applied.owes_notices();
            Ok(InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices,
            })
        }
        Err(send_err) => match classify_relay_apply_error(send_err) {
            RelayApplyDisposition::TerminalRefusal(refusal) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                Ok(InnerTxApplyResult::Refused(refusal))
            }
            RelayApplyDisposition::RangeNotOpen(refused) => {
                take_back_apply(tx, log, deadline).await?;
                Ok(refused.into_result(runs_of_task_command(&decoded)))
            }
            RelayApplyDisposition::Database(error) => Err(RelayError::Broker(error)),
        },
    }
}

/// The runs that a task command makes, in the order of its items. Pure.
fn runs_of_task_command(command: &DecodedCallerCommand) -> Vec<RunOfCall> {
    match command {
        DecodedCallerCommand::TaskSend(item) => vec![run_ranges::run_of_send(item)],
        DecodedCallerCommand::TaskRerun(rerun) => vec![run_ranges::run_of_send(&rerun.send)],
        DecodedCallerCommand::TaskSendBatch(batch) => {
            batch.items.iter().map(run_ranges::run_of_send).collect()
        }
    }
}

/// Rolls `tx` back to the savepoint of the apply and releases it: nothing of
/// the apply is left, and the locks that it took are released.
async fn take_back_apply(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), RelayError> {
    log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;
    log.log_script(&RELEASE_SAVEPOINT_RELAY_APPLY);
    tx.run_script(&RELEASE_SAVEPOINT_RELAY_APPLY, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// The retention meta of the class `class_id` from its stored `kind` and
/// `leaf_days`. Pure.
///
/// Errors: the text of the shape error for a kind that is not 1 (period) or
/// 2 (forever), and for a period class whose period is missing or outside
/// `u16`.
fn retention_class_meta_of(
    class_id: i16,
    kind: i16,
    leaf_days: Option<i16>,
) -> Result<RetentionClassMeta, String> {
    match (kind, leaf_days) {
        (1, Some(days)) => u16::try_from(days)
            .map(|leaf_days| RetentionClassMeta::Period { leaf_days })
            .map_err(|_| {
                format!("retention class {class_id} has the period of {days} days, outside its bound")
            }),
        (1, None) => Err(format!(
            "retention class {class_id} is a period class and has no period"
        )),
        (2, _) => Ok(RetentionClassMeta::Forever),
        (other, _) => Err(format!(
            "retention class {class_id} has the kind {other}, which is not 1 (period) or 2 (forever)"
        )),
    }
}

async fn verify_rerun_source_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rerun_cmd: &TaskRerunCommandPayload,
    deadline: WorkDeadline,
) -> Result<Option<CallRefusedAtApply>, RelayError> {
    let source_id = rerun_cmd.source_task_run_id;
    let Some(family) = retention_family_of_task_run_id(source_id) else {
        return Ok(Some(CallRefusedAtApply::RunNotFound {
            target_id: source_id,
        }));
    };

    let live_rows = query_in(
        tx,
        log,
        &RELAY_CHECK_RERUN_SOURCE_LIVE
            .bind()
            .value(&source_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    if !live_rows.is_empty() {
        return Ok(Some(CallRefusedAtApply::RerunSourceNotEnded {
            source_task_run_id: source_id,
        }));
    }

    let family_code = family.as_i16();
    let class_rows = query_in(
        tx,
        log,
        &RELAY_LOAD_FAMILY_CLASSES
            .bind()
            .value(&family_code)
            .value(&rerun_cmd.source_retention_class_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    for row in &class_rows {
        let class_id: i16 = column(row, &RELAY_LOAD_FAMILY_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &RELAY_LOAD_FAMILY_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> =
            column(row, &RELAY_LOAD_FAMILY_CLASSES, "leaf_days").map_err(BrokerError::from)?;
        let meta = retention_class_meta_of(class_id, kind, leaf_days).map_err(|reason| {
            BrokerError::from(RowDecodeError::Shape {
                statement: RELAY_LOAD_FAMILY_CLASSES.name(),
                reason,
            })
        })?;

        let ends_leaf = retention_leaf_name("perennial_task_run_ends", source_id, class_id, meta)?;
        let sql = format!(
            "SELECT outcome FROM perennial.{ends_leaf} WHERE task_run_id = $1 AND retention_class_id = $2"
        );
        log.log_script(&SAVEPOINT_RELAY_LEAF);
        tx.run_script(&SAVEPOINT_RELAY_LEAF, deadline)
            .await
            .map_err(BrokerError::from)?;
        match query_unnamed_in(
            tx,
            log,
            "relay_probe_rerun_source_end",
            &sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[&source_id, &class_id],
            deadline,
        )
        .await
        {
            Ok(rows) => {
                log.log_script(&RELEASE_SAVEPOINT_RELAY_LEAF);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                if let Some(end_row) = rows.first() {
                    let outcome: i16 = end_row.try_get("outcome").map_err(|cause| {
                        BrokerError::RowDecode(RowDecodeError::Column {
                            statement: "relay_probe_rerun_source_end",
                            column: "outcome",
                            cause,
                        })
                    })?;
                    if outcome == 1 {
                        return Ok(Some(CallRefusedAtApply::RerunSourceCompleted {
                            source_task_run_id: source_id,
                        }));
                    }
                    return Ok(None);
                }
            }
            Err(failure) if is_undefined_table(&failure) => {
                log.log_script(&ROLLBACK_SAVEPOINT_RELAY_LEAF);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_RELAY_LEAF);
                tx.run_script(&RELEASE_SAVEPOINT_RELAY_LEAF, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                missing_leaf_classes.insert(class_id);
            }
            Err(failure) => return Err(BrokerError::from(failure).into()),
        }
    }

    let range_rows = query_in(
        tx,
        log,
        &RELAY_PROBE_COVERING_RANGES
            .bind()
            .value(&family_code)
            .value(&rerun_cmd.source_retention_class_id)
            .value(&source_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut ranges = Vec::with_capacity(range_rows.len());
    for row in &range_rows {
        ranges.push(RangeSeen::of_row(
            row,
            &RELAY_PROBE_COVERING_RANGES,
            source_id,
            |class_id| missing_leaf_classes.contains(&class_id),
        )?);
    }

    match absence_in(tx, log, &ranges, deadline).await? {
        TaskAbsenceReason::RunDroppedByRetention => {
            Ok(Some(CallRefusedAtApply::RunDroppedByRetention {
                target_id: source_id,
            }))
        }
        TaskAbsenceReason::RunDroppedOutsideRetention => {
            Ok(Some(CallRefusedAtApply::RunDroppedOutsideRetention {
                target_id: source_id,
            }))
        }
        TaskAbsenceReason::RunNotFound | TaskAbsenceReason::RunNotFoundMayStillCommit => {
            Ok(Some(CallRefusedAtApply::RunNotFound {
                target_id: source_id,
            }))
        }
    }
}

/// How the relay treats a task command that did not apply: a refusal that the
/// command row stores, an id range that is not open, or a database failure for
/// the pass's one rule. Pure.
///
/// Panics on `OutcomeUnknown`: the apply runs in the relay's own uncommitted
/// transaction, so the send path never commits and never meets a lost commit
/// reply.
fn classify_relay_apply_error(err: SendTaskError) -> RelayApplyDisposition {
    match err {
        SendTaskError::KeyConflict {
            item_index,
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
        } => RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::KeyConflict {
            item_index: u32::try_from(item_index).unwrap_or(0),
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
        }),
        SendTaskError::RunLimitFull {
            item_index,
            run_limit_id,
            limit_key_digest,
            ..
        } => RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::RunLimitFull {
            item_index: u32::try_from(item_index).unwrap_or(0),
            run_limit_id,
            limit_key_digest,
        }),
        SendTaskError::IdRangeNotOpen {
            item_index,
            retention_class_id,
            range_id,
        } => RelayApplyDisposition::RangeNotOpen(run_ranges::RangeNotOpen::of(
            item_index,
            retention_class_id,
            range_id,
        )),
        SendTaskError::TaskRunIdConflict { task_run_id } => {
            RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::TaskRunIdConflict {
                task_run_id,
            })
        }
        SendTaskError::Broker(error) => RelayApplyDisposition::Database(error),
        SendTaskError::OutcomeUnknown { statement, source } => panic!(
            "the relay's apply of a task command reported a lost commit reply of `{statement}` \
             although it runs in the relay's uncommitted transaction: {source}"
        ),
        other @ (SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ValueOverRegisteredLimit { .. }
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::DeadlineOverMaximum { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::QueueNotServedForTaskMode { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }) => send_refusal_by_code(other),
    }
}

/// The stored refusal of a deployment or invalid-call failure, by its closed
/// code. Pure.
///
/// Panics when the failure has neither code: each of these variants has one,
/// so a variant without one is a defect of the code tables.
fn send_refusal_by_code(err: SendTaskError) -> RelayApplyDisposition {
    let item_index = item_index_of(&err);
    let text = err.to_string();
    match stored_refusal_code_of(err, CallName::Send) {
        Ok(StoredRefusalCode::Deploy(code)) => {
            RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::DeployRefused {
                item_index,
                code,
            })
        }
        Ok(StoredRefusalCode::InvalidCall(code)) => {
            RelayApplyDisposition::TerminalRefusal(CallRefusedAtApply::InvalidCallRefused {
                item_index,
                code,
            })
        }
        Err(failure) => panic!(
            "the task send refusal `{text}` has neither a deployment code nor an invalid-call \
             code, so the relay cannot store it: {failure:?}"
        ),
    }
}

fn item_index_of(err: &SendTaskError) -> u32 {
    let idx = match err {
        SendTaskError::ValueOverRegisteredLimit { item_index, .. }
        | SendTaskError::ClientClockSkewTooLarge { item_index, .. }
        | SendTaskError::DueTimeOverMaximum { item_index, .. }
        | SendTaskError::DeadlineNotAfterDueTime { item_index, .. }
        | SendTaskError::DeadlineOverMaximum { item_index, .. }
        | SendTaskError::RetentionClassNotRegistered { item_index, .. }
        | SendTaskError::IdRangeNotOpen { item_index, .. }
        | SendTaskError::TaskNotRegistered { item_index, .. }
        | SendTaskError::TaskNotQueued { item_index, .. }
        | SendTaskError::QueueNotRegistered { item_index, .. }
        | SendTaskError::QueueNotServedForTaskMode { item_index, .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { item_index, .. }
        | SendTaskError::KeyConflict { item_index, .. }
        | SendTaskError::RunLimitFull { item_index, .. } => *item_index,
        SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }
        | SendTaskError::TaskRunIdConflict { .. }
        | SendTaskError::OutcomeUnknown { .. }
        | SendTaskError::Broker(_) => 0,
    };
    u32::try_from(idx).unwrap_or(0)
}

// Keep RowDecodeError cleanly imported if callers match on RelayError::Broker.
#[allow(dead_code)]
fn _shape_err(statement: &'static str, reason: String) -> RowDecodeError {
    RowDecodeError::Shape { statement, reason }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_model::core::config::app_databases::AppDatabaseName;
    use perennial_core_model::core::task::SendOnce;
    use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, ReplayedRunEnd};
    use perennial_core_store::broker::outbox::{
        call_answer_outbox, call_answer_perennial, ensure_app_outbox_schema,
        outbox_send_batch_in_tx, outbox_send_in_tx, send_batch_in_caller_tx, send_in_caller_tx,
        AppOutbox, AppliedCommandOutcome, BatchAppliedItem, CallAnswerOutcome, CallerBatchOutcome,
        CallerSendOutcome, FIXTURE_RETENTION,
    };
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig,
        TaskSendBatch, TaskSendDue, TaskSendItem,
    };
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_store::test_support::{sql, TestDatabase};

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

    fn prepare_one(
        item: &TaskSendItem,
    ) -> perennial_core_store::history::enqueue::PreparedTaskSend {
        prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare task send")
    }

    #[tokio::test]
    async fn same_db_held_keyed_send_once_forever_and_batch_relay_end_to_end() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;

        // 1. Keyed send with Once.forever (keep = None).
        let run_id = fx.mint_id_at_db_now().await;
        let mut spec = make_item(
            "plain_task",
            run_id,
            fx.period_14d_class,
            b"{\"order\":1}",
            now,
        );
        spec.once = Some(SendOnce::forever("order-forever-1").expect("valid key"));
        let item = prepare_one(&spec);

        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline)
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
        .expect("hold keyed send");
        let call1 = match deferred {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };
        tx.commit(deadline).await.expect("commit held send");

        // Verify relay notice was owed.
        let owed_count: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel = 'perennial_relay' AND payload = 'command'",
        )
        .fetch_one(&fx.pool)
        .await
        .expect("count relay notices");
        assert!(owed_count >= 1);

        // Before relay: CallAnswerOutcome::NotYetApplied.
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer before relay"),
            CallAnswerOutcome::NotYetApplied
        );

        // Advance clock by 20 minutes (> MAX_CLIENT_CLOCK_SKEW_SECS = 300s) to
        // prove the relay applies with SendMode::Repeat (no skew rejection!).
        let _ = fx.advance_clock(Duration::from_secs(20 * 60)).await;

        let report = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("relay same-db command");
        assert_eq!(report.applied, 1);
        assert_eq!(report.refused.len(), 0);

        // After relay: Applied(TaskSent) and idempotency key has keep = NULL (Once.forever).
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call1)
                .await
                .expect("call_answer after relay"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
                task_run_id: run_id,
            })
        );
        let key_keep_is_null: bool = sql::query_scalar(
            "SELECT keep IS NULL FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
        )
        .bind(run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("verify Once.forever keep IS NULL");
        assert!(key_keep_is_null);

        // 2. Identical held keyed send replays cleanly via relay (KeyReplayed).
        let now2 = fx.db_now().await;
        let dup_id = fx.mint_id_at_db_now().await;
        let mut dup_spec = make_item(
            "plain_task",
            dup_id,
            fx.period_14d_class,
            b"{\"order\":1}",
            now2,
        );
        dup_spec.once = Some(SendOnce::forever("order-forever-1").expect("valid key"));
        let dup_item = prepare_one(&dup_spec);
        let mut tx_dup = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin dup");
        let call_dup = match send_in_caller_tx(
            &mut tx_dup,
            StatementLog::Off,
            db_name.clone(),
            &dup_item,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold dup send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("keyed send must be held"),
        };
        tx_dup.commit(deadline).await.expect("commit dup");

        let dup_report =
            relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
                .await
                .expect("relay dup");
        assert_eq!(dup_report.replayed, 1);
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_dup)
                .await
                .expect("call_answer dup"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed {
                task_run_id: run_id,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            })
        );

        // 3. Held keyed batch (kind = 7) with one fresh keyed item and one unkeyed item.
        let b_id1 = fx.mint_id_at_db_now().await;
        let b_id2 = fx.mint_id_at_db_now().await;
        let mut b_spec1 = make_item(
            "plain_task",
            b_id1,
            fx.period_14d_class,
            b"{\"batch\":1}",
            now2,
        );
        b_spec1.once = Some(SendOnce::new("batch-key-1", 3_600).expect("valid key"));
        let b_spec2 = make_item(
            "plain_task",
            b_id2,
            fx.period_14d_class,
            b"{\"batch\":2}",
            now2,
        );
        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(vec![b_spec1, b_spec2]),
            &PrepareSendConfig::default(),
        )
        .expect("prepare batch");

        let mut tx_b = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin batch");
        let call_batch = match send_batch_in_caller_tx(
            &mut tx_b,
            StatementLog::Off,
            db_name.clone(),
            &batch,
            None,
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold keyed batch")
        {
            CallerBatchOutcome::Deferred { call, .. } => call,
            CallerBatchOutcome::Written { .. } => panic!("keyed batch must be held"),
        };
        tx_b.commit(deadline).await.expect("commit batch");

        let batch_report =
            relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
                .await
                .expect("relay batch");
        assert_eq!(batch_report.applied, 1);
        assert_eq!(
            call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_batch)
                .await
                .expect("call_answer batch"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
                item_count: 2,
                sent_count: 2,
                replayed_count: 0,
                items: vec![
                    BatchAppliedItem {
                        task_run_id: b_id1,
                        replayed: false,
                    },
                    BatchAppliedItem {
                        task_run_id: b_id2,
                        replayed: false,
                    },
                ],
            })
        );
    }

    #[tokio::test]
    async fn same_db_relay_records_key_conflict_and_run_limit_full_as_call_refused_at_apply() {
        let fx = TaskSendFixture::new().await;
        let db_name = AppDatabaseName::parse("main").expect("valid db name");
        let now = fx.db_now().await;
        let whole_limit = DeclaredRunLimitBinding::whole("refuse_whole");
        let whole_key = whole_limit.limit_key_digest;

        // Seed an existing keyed run so a conflicting held send hits KeyConflict.
        let holder_key_run = fx.mint_id_at_db_now().await;
        let mut seed_key_spec = make_item(
            "plain_task",
            holder_key_run,
            fx.period_14d_class,
            b"{\"payload\":\"original\"}",
            now,
        );
        seed_key_spec.once = Some(SendOnce::new("conflict-key", 3_600).expect("valid key"));
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_one(&seed_key_spec),
            SendMode::Fresh,
        )
        .await
        .expect("seed key holder");

        // Seed refuse_whole (max_open = 1) so a held keyed send on refuse_whole_task
        // hits RunLimitFull at relay apply time.
        let mut seed_limit_spec = make_item(
            "refuse_whole_task",
            fx.mint_id_at_db_now().await,
            fx.period_14d_class,
            b"{\"holder\":1}",
            now,
        );
        seed_limit_spec.declared_run_limit = Some(whole_limit.clone());
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_one(&seed_limit_spec),
            SendMode::Fresh,
        )
        .await
        .expect("fill refuse_whole limit");

        // Hold both conflicting commands in caller transactions.
        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &LOCK_NEXT_QUEUED_CALLER_COMMAND, deadline)
            .await
            .expect("checkout");

        let conflict_id = fx.mint_id_at_db_now().await;
        let mut conflict_spec = make_item(
            "plain_task",
            conflict_id,
            fx.period_14d_class,
            b"{\"payload\":\"different\"}",
            now,
        );
        conflict_spec.once = Some(SendOnce::new("conflict-key", 3_600).expect("valid key"));
        let mut tx1 = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx1");
        let call_conflict = match send_in_caller_tx(
            &mut tx1,
            StatementLog::Off,
            db_name.clone(),
            &prepare_one(&conflict_spec),
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold conflict send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("expected held"),
        };
        tx1.commit(deadline).await.expect("commit tx1");

        let full_id = fx.mint_id_at_db_now().await;
        let mut full_spec = make_item(
            "refuse_whole_task",
            full_id,
            fx.period_14d_class,
            b"{\"wants_place\":true}",
            now,
        );
        full_spec.once = Some(SendOnce::new("limit-full-key", 3_600).expect("valid key"));
        full_spec.declared_run_limit = Some(whole_limit);
        let mut tx2 = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx2");
        let call_full = match send_in_caller_tx(
            &mut tx2,
            StatementLog::Off,
            db_name.clone(),
            &prepare_one(&full_spec),
            SendMode::Fresh,
            deadline,
        )
        .await
        .expect("hold full send")
        {
            CallerSendOutcome::Deferred { call, .. } => call,
            CallerSendOutcome::Written { .. } => panic!("expected held"),
        };
        tx2.commit(deadline).await.expect("commit tx2");

        // Relay both in a bounded pass -> both recorded as Refused (answer = 3).
        let report = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("relay refusals");
        assert_eq!(report.refused.len(), 2);
        assert_eq!(report.applied, 0);

        match call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_conflict)
            .await
            .expect("call_answer conflict")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict {
                existing_task_run_id,
                ..
            }) => assert_eq!(existing_task_run_id, holder_key_run),
            other => panic!("expected KeyConflict refusal, got {other:?}"),
        }

        match call_answer_perennial(&fx.core, StatementLog::Off, &db_name, &call_full)
            .await
            .expect("call_answer full")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RunLimitFull {
                run_limit_id,
                limit_key_digest,
                ..
            }) => {
                assert_eq!(run_limit_id, fx.ids.run_limits["refuse_whole"]);
                assert_eq!(limit_key_digest, whole_key);
            }
            other => panic!("expected RunLimitFull refusal, got {other:?}"),
        }

        // Neither refused command created a task run.
        let leaked: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
        )
        .bind(vec![conflict_id, full_id])
        .fetch_one(&fx.pool)
        .await
        .expect("count leaked runs");
        assert_eq!(leaked, 0);
    }

    #[tokio::test]
    async fn separate_app_db_relay_bounded_batch_and_crash_replay_idempotency() {
        let fx = TaskSendFixture::new().await;
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 6);
        let db_name = AppDatabaseName::parse("orders_app").expect("valid db name");
        let outbox = AppOutbox::in_public_schema_without_notice(db_name.clone());
        ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
            .await
            .expect("install perennial_app_outbox");
        let now = fx.db_now().await;

        // Insert 3 commands with strictly increasing UUIDv7 timestamps so
        // `(queued_at, command_id)` ordering is deterministic (1 < 2 < 3):
        //   1. Single task send (we will simulate crash after Perennial commit, before app-DB delete!)
        //   2. Single keyed send with Once.forever
        //   3. 2-item batch send
        let base_ms = now.timestamp_millis();
        let id1 = perennial_core_store::history::identity::uuid7::mint_task_id_at(base_ms)
            .expect("mint id1");
        let item1 = prepare_one(&make_item(
            "plain_task",
            id1,
            fx.period_14d_class,
            b"{\"step\":1}",
            now,
        ));

        let id2 = perennial_core_store::history::identity::uuid7::mint_task_id_at(base_ms + 1_000)
            .expect("mint id2");
        let mut spec2 = make_item("plain_task", id2, fx.period_14d_class, b"{\"step\":2}", now);
        spec2.once = Some(SendOnce::forever("outbox-forever-key").expect("valid key"));
        let item2 = prepare_one(&spec2);

        let id3a = perennial_core_store::history::identity::uuid7::mint_task_id_at(base_ms + 2_000)
            .expect("mint id3a");
        let id3b = perennial_core_store::history::identity::uuid7::mint_task_id_at(base_ms + 2_001)
            .expect("mint id3b");
        let batch3 = prepare_task_send_batch(
            &TaskSendBatch::new(vec![
                make_item(
                    "plain_task",
                    id3a,
                    fx.period_14d_class,
                    b"{\"step\":\"3a\"}",
                    now,
                ),
                make_item(
                    "plain_task",
                    id3b,
                    fx.period_14d_class,
                    b"{\"step\":\"3b\"}",
                    now,
                ),
            ]),
            &PrepareSendConfig::default(),
        )
        .expect("prepare outbox batch");

        let app_deadline = app_pool.caller_work_deadline();
        let mut app_conn = checkout_batch(
            &app_pool,
            &outbox.statements().fetch_first_page,
            app_deadline,
        )
        .await
        .expect("checkout app conn");
        let mut app_tx = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin app tx");
        let call1 = outbox_send_in_tx(
            &mut app_tx,
            StatementLog::Off,
            &outbox,
            &item1,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("outbox send 1");
        let call2 = outbox_send_in_tx(
            &mut app_tx,
            StatementLog::Off,
            &outbox,
            &item2,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("outbox send 2");
        let call3 = outbox_send_batch_in_tx(
            &mut app_tx,
            StatementLog::Off,
            &outbox,
            &batch3,
            None,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("outbox batch 3");
        app_tx.commit(app_deadline).await.expect("commit app tx");

        // Advance Perennial clock past skew bound (15 minutes) to prove relay uses Repeat mode.
        let _ = fx.advance_clock(Duration::from_secs(15 * 60)).await;

        // Deterministic crash-replay test on command 1:
        // Step A: fetch row 1 and apply it to Perennial DB (commits state = 2 + task run).
        // Step B: SIMULATE WORKER CRASH — DO NOT delete from perennial_app_outbox!
        let fetched = fetch_app_outbox_page(
            &app_pool,
            &outbox,
            StatementLog::Off,
            PassPosition::Start,
            1,
        )
        .await
        .expect("fetch first outbox row")
        .into_rows();
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].command_id, id1);
        let first_apply = apply_outbox_row_to_perennial(
            &fx.core,
            (&app_pool, &outbox),
            StatementLog::Off,
            None,
            None,
            &fetched[0],
        )
        .await
        .expect("apply row 1 before simulated crash");
        assert_eq!(first_apply, OutboxApplyOutcome::Applied);

        // Verify perennial_app_outbox STILL has row 1 (crash before delete), and
        // call_answer_outbox sees NotYetApplied while outbox row remains.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call1)
                .await
                .expect("call_answer during crash window"),
            CallAnswerOutcome::NotYetApplied
        );

        // Step C: bounded pass of limit = 2 runs after restart:
        // - Row 1 sees existing state = 2 on Perennial DB -> AlreadyApplied (no duplicate!), deletes outbox row 1.
        // - Row 2 applies normally (Once.forever) and deletes outbox row 2.
        // - Row 3 stays queued for the next pass (bounded batch!).
        let pass1 = relay_app_outbox(
            &fx.core,
            &app_pool,
            &outbox,
            StatementLog::Off,
            None,
            None,
            2,
        )
        .await
        .expect("relay pass 1 after crash");
        assert_eq!(pass1.already_applied_cleaned, 1);
        assert_eq!(pass1.applied, 1);
        assert_eq!(pass1.refused.len(), 0);

        // Row 3 is still pending before pass 2.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call3)
                .await
                .expect("call_answer batch 3 before pass 2"),
            CallAnswerOutcome::NotYetApplied
        );

        // Pass 2 drains row 3.
        let pass2 = relay_app_outbox(
            &fx.core,
            &app_pool,
            &outbox,
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("relay pass 2");
        assert_eq!(pass2.applied, 1);
        assert_eq!(pass2.already_applied_cleaned, 0);

        // App-DB outbox is now completely empty.
        let remaining = fetch_app_outbox_page(
            &app_pool,
            &outbox,
            StatementLog::Off,
            PassPosition::Start,
            RELAY_BATCH,
        )
        .await
        .expect("verify outbox drained")
        .into_rows();
        assert!(remaining.is_empty());

        // Exact single copy of every task run in Perennial DB (zero duplicates!).
        let total_runs: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = ANY($1::uuid[])",
        )
        .bind(vec![id1, id2, id3a, id3b])
        .fetch_one(&fx.pool)
        .await
        .expect("count applied runs");
        assert_eq!(total_runs, 4);

        // call_answer_outbox returns exact applied outcomes for all 3 calls.
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call1)
                .await
                .expect("call_answer 1"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id1 })
        );
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call2)
                .await
                .expect("call_answer 2"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent { task_run_id: id2 })
        );
        assert_eq!(
            call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &call3)
                .await
                .expect("call_answer 3"),
            CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskBatchApplied {
                item_count: 2,
                sent_count: 2,
                replayed_count: 0,
                items: vec![
                    BatchAppliedItem {
                        task_run_id: id3a,
                        replayed: false,
                    },
                    BatchAppliedItem {
                        task_run_id: id3b,
                        replayed: false,
                    },
                ],
            })
        );

        // 4. Separate app-DB outbox refusal (KeyConflict) commits state = 2,
        //    answer = 3 on Perennial DB, deletes app-DB outbox row, and returns
        //    CallAnswerOutcome::RefusedAtApply(KeyConflict).
        let now_conflict = fx.db_now().await;
        let conflict_id = fx.mint_id_at_db_now().await;
        let mut conflict_spec = make_item(
            "plain_task",
            conflict_id,
            fx.period_14d_class,
            b"{\"step\":\"conflicting-payload\"}",
            now_conflict,
        );
        conflict_spec.once = Some(SendOnce::forever("outbox-forever-key").expect("valid key"));
        let conflict_item = prepare_one(&conflict_spec);

        let mut tx_conflict = app_conn
            .begin(IsolationLevel::ReadCommitted, app_deadline)
            .await
            .expect("begin app conflict tx");
        let call_conflict = outbox_send_in_tx(
            &mut tx_conflict,
            StatementLog::Off,
            &outbox,
            &conflict_item,
            FIXTURE_RETENTION,
            app_deadline,
        )
        .await
        .expect("insert conflicting outbox send");
        tx_conflict
            .commit(app_deadline)
            .await
            .expect("commit app conflict tx");

        let conflict_report = relay_app_outbox(
            &fx.core,
            &app_pool,
            &outbox,
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("relay app conflict");
        assert_eq!(conflict_report.refused.len(), 1);
        assert!(fetch_app_outbox_page(
            &app_pool,
            &outbox,
            StatementLog::Off,
            PassPosition::Start,
            RELAY_BATCH
        )
        .await
        .expect("check outbox empty after refusal")
        .into_rows()
        .is_empty());

        match call_answer_outbox(
            &fx.core,
            &app_pool,
            StatementLog::Off,
            &outbox,
            &call_conflict,
        )
        .await
        .expect("call_answer outbox conflict")
        {
            CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict {
                existing_task_run_id,
                ..
            }) => assert_eq!(existing_task_run_id, id2),
            other => panic!("expected outbox KeyConflict refusal, got {other:?}"),
        }
    }

    /// A period class with a period, and a forever class, read as their
    /// metas. A kind outside the two, and a period class with no period or a
    /// period outside `u16`, are shape error texts that name the class; none
    /// is skipped.
    #[test]
    fn a_retention_class_of_another_kind_or_with_no_period_is_refused_and_never_skipped() {
        assert_eq!(
            retention_class_meta_of(3, 1, Some(30)),
            Ok(RetentionClassMeta::Period { leaf_days: 30 })
        );
        assert_eq!(
            retention_class_meta_of(4, 2, None),
            Ok(RetentionClassMeta::Forever)
        );
        for (kind, days) in [(3, None), (1, None), (1, Some(-1))] {
            let refused = retention_class_meta_of(9, kind, days).expect_err("refused");
            assert!(refused.contains("retention class 9"), "{refused}");
        }
    }
}
