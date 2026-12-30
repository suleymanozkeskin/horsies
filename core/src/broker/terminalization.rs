//! Unified task-run end batch persistence via `perennial_end_task_run_batch`.
//!
//! Every terminal task-run end and every retried attempt transition flows
//! through `perennial_end_task_run_batch(...)` in
//! `core/baseline/0004_task_functions.sql` (the sole SQL writer to
//! `perennial_task_run_ends` and `perennial_task_run_superseded_attempts`).
//!
//! Up to [`END_BATCH_MAXIMUM`] (64) items execute in one synchronous
//! `READ COMMITTED` transaction with:
//! - pre-transaction validation, the stored form of each `error_message`
//!   ([`stored_error_message`]), and [`ValueCodec`] framing
//!   (`CodecRole::Output` and `CodecRole::ErrorData`), automatically
//!   ending an attempt with an oversized result or oversized `error_data` with
//!   `RESULT_TOO_LARGE`, so neither fails the batch;
//! - one statement for the batch: the function takes the shared locks of the
//!   workflow runs before the locks of the run limit keys, each ascending, and
//!   writes the `(route_id, priority)` pairs of the retries before it locks a
//!   queue row;
//! - an item whose retention leaf is missing answers
//!   `EndTaskRunItemOutcome::LeafNotMade` (maintenance covers its window) or
//!   `EndTaskRunItemOutcome::LeafGone` (maintenance does not cover its window),
//!   and the other items are written;
//! - the items in ascending `task_run_id` order;
//! - a commit that waits for the standbys when an item is `AlreadyApplied`;
//! - post-commit [`NoticePump`] wake when notices were owed.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

mod batch_statement;
#[cfg(test)]
mod batch_statement_tests;
#[cfg(test)]
mod encode_count_tests;
#[cfg(test)]
mod end_row_tests;
#[cfg(test)]
mod large_value_tests;
#[cfg(test)]
mod step_end_read_tests;

use self::batch_statement::{
    answer_of_rows, broken_answer, BatchAnswer, BatchArguments, EndColumns, CALL_END_TASK_RUN_BATCH,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, query_in, query_leaf_in, query_on, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::workflow_engine::engine_clock::stored_value_limit_bytes;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    BoundStatement, CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType,
    PooledConnection, SizedValue, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, DeadlineCause, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::cut_text::truncate_utf8_to_bytes;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, END_BATCH_MAXIMUM, ERROR_MESSAGE_MAXIMUM,
};
use perennial_core_model::core::lifecycle::{
    AttemptEndDecodeError, AttemptEndOutcome, AttemptFence, ExitFacts, ExitFactsError,
    MAX_SUSPECT_COUNT,
};
use perennial_core_model::core::value_codec::{
    encode_plain_stored, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, PlainStoredValue,
    ValueCodec, ValueCodecError, STORED_WRAPPER_MAXIMUM,
};

static CALL_END_DIRECT_STEP_TASK_BATCH: TypedStatement = TypedStatement::new(
    "terminalization_call_end_direct_step_task_batch",
    "SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at \
     FROM perennial.perennial_end_task_run_batch( \
         p_task_run_ids => $1, \
         p_retention_class_ids => $2, \
         p_ended_bys => $3, \
         p_outcomes => $4, \
         p_worker_ids => $5, \
         p_claim_generations => $6, \
         p_attempts => $7, \
         p_ended_hows => $8, \
         p_exit_kinds => $9, \
         p_exit_values => $10, \
         p_error_codes => $11, \
         p_error_messages => $12, \
         p_results => $13, \
         p_error_datas => $14, \
         p_retries => $15, \
         p_retry_delay_us => $16, \
         p_retry_route_ids => $17, \
         p_next_suspect_counts => $18, \
         p_key_digests => $19, \
         p_lookup_key_digests => $20, \
         p_direct_invocations => $21, \
         p_direct_claimed_ats => $22, \
         p_direct_began_ats => $23, \
         p_direct_task_name_ids => $24, \
         p_direct_workflow_run_ids => $25, \
         p_run_locked_at => $26 \
     )",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Int8Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::ByteaArray,
        ParameterType::ByteaArray,
        ParameterType::BoolArray,
        ParameterType::Int8Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::BoolArray,
        ParameterType::Int2Array,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::Timestamptz,
    ],
);

/// The stored value limit that the last worker start registered.
static READ_REGISTERED_LIMIT: TypedStatement = TypedStatement::new(
    "terminalization_read_registered_limit",
    "SELECT stored_value_limit FROM perennial.perennial_cluster_settings LIMIT 1",
    &[],
);

/// Locks the entries of ends that need more than one batch, in the ascending
/// id order in which every writer of several entries locks them.
static LOCK_ENTRIES_OF_SEVERAL_BATCHES: TypedStatement = TypedStatement::new(
    "terminalization_lock_entries_of_several_batches",
    "SELECT task_run_id \
     FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[]) \
     ORDER BY task_run_id \
     FOR UPDATE",
    &[ParameterType::UuidArray],
);

/// The SQLSTATE that `perennial_end_task_run_batch` raises for an item whose
/// error code has no row in `perennial_error_codes`: no registered definition
/// declares the code. Nothing of the call is written.
pub(crate) const ERROR_CODE_NOT_REGISTERED_SQLSTATE: &str = "22H02";

/// Retry scheduling fields passed to `perennial_end_task_run` when an attempt
/// requests a retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndTaskRunRetry {
    /// Delay before the next attempt becomes claimable (`due_at = ended_at + delay`).
    pub delay: Duration,
    /// Optional replacement route (e.g. `ISOLATED` route under solo probation).
    pub retry_route_id: Option<i32>,
    /// Optional updated `suspect_count` (`0..=2`).
    pub next_suspect_count: Option<i16>,
}

/// Logical outcome payload for one item in a unified end batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndTaskRunKind {
    /// Attempt completed with an optional output, not yet encoded by the `ValueCodec`.
    Completed { result: Option<PlainStoredValue> },
    /// Attempt failed with a registered error code, optional message/data, and optional retry.
    Failed {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retry: Option<EndTaskRunRetry>,
    },
    /// Task run cancelled with a registered cancel error code (e.g. `TASK_CANCELLED`).
    Cancelled {
        error_code: String,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
    },
    /// Task run expired past its deadline with a registered deadline error code.
    DeadlinePassed {
        error_code: String,
        error_message: Option<String>,
    },
}

/// The idempotency key of a task run, as far as the caller knows it. The end of a run
/// ends its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKey {
    /// The caller did not read it: the end reads the row of the task run for it.
    NotRead,
    /// The task run has no key.
    NoKey,
    /// The digest of the key.
    Digest(Uuid),
}

impl RunKey {
    /// The key of a task run whose stored column `key_digest` is `stored`. Pure.
    pub fn of_stored(stored: Option<Uuid>) -> Self {
        stored.map_or(Self::NoKey, Self::Digest)
    }

    fn digest(self) -> Option<Uuid> {
        match self {
            Self::NotRead | Self::NoKey => None,
            Self::Digest(digest) => Some(digest),
        }
    }
}

/// Why recovery ends a begun attempt, or a begun wake-up, as lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LostWorkCause {
    /// The worker was declared dead, or it lost sight of the attempt. A step of a
    /// test runtime that left its work ends it so too: it plays a worker that died.
    WorkerDied,
    /// The worker lives and does not hold the attempt or the wake-up.
    NotHeldByWorker,
}

impl LostWorkCause {
    /// The error code of the end. Pure.
    pub(crate) const fn code(self) -> BuiltInCode {
        match self {
            Self::WorkerDied => BuiltInCode::AttemptLostWithWorker,
            Self::NotHeldByWorker => BuiltInCode::AttemptLostNotHeldByWorker,
        }
    }

    /// The seat end of the attempt or the wake-up. Pure.
    pub(crate) const fn seat_end(self) -> SeatEndCode {
        match self {
            Self::WorkerDied => SeatEndCode::WorkerLost,
            Self::NotHeldByWorker => SeatEndCode::NotHeldByWorker,
        }
    }

    /// The error message of the end. Pure.
    const fn message(self) -> &'static str {
        match self {
            Self::WorkerDied => "worker died while running attempt",
            Self::NotHeldByWorker => {
                "the database shows this attempt begun, and its living worker does not hold it: the \
                 record of its end is lost, and its body may have run to its end"
            }
        }
    }
}

/// One item submitted to [`end_task_run_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndTaskRunItem {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub ended_by: AttemptEndedBy,
    pub fence: Option<AttemptFence>,
    pub seat_end: Option<SeatEndCode>,
    pub exit_facts: Option<ExitFacts>,
    pub key: RunKey,
    /// The codec root of the task run's tree
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]) that the producer knows.
    /// `None` is for an item that writes no stored value, or for a task run
    /// that is its own root.
    pub codec_root: Option<CodecRoot>,
    pub kind: EndTaskRunKind,
}

impl EndTaskRunItem {
    /// The worker completion of the plain output `result`. Copies it once; a
    /// worker that has the plain stored form calls
    /// [`Self::worker_completed_with_value`].
    pub fn worker_completed(
        fence: AttemptFence,
        retention_class_id: i16,
        result: Option<Vec<u8>>,
    ) -> Self {
        let value = result.map(|plain| PlainStoredValue::of_plain(&plain));
        Self::worker_completed_with_value(fence, retention_class_id, value)
    }

    /// Constructs a worker completion item (`ended_by = Worker`, `ended_how = BodyEnded`).
    pub fn worker_completed_with_value(
        fence: AttemptFence,
        retention_class_id: i16,
        result: Option<PlainStoredValue>,
    ) -> Self {
        Self {
            task_run_id: fence.task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(fence),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key: RunKey::NotRead,
            codec_root: None,
            kind: EndTaskRunKind::Completed { result },
        }
    }

    /// Constructs a worker failure or retry item (`ended_by = Worker`).
    #[allow(clippy::too_many_arguments)]
    pub fn worker_failed(
        fence: AttemptFence,
        retention_class_id: i16,
        seat_end: SeatEndCode,
        exit_facts: Option<ExitFacts>,
        error_code: impl Into<String>,
        error_message: Option<String>,
        error_data: Option<Vec<u8>>,
        retry: Option<EndTaskRunRetry>,
    ) -> Self {
        Self {
            task_run_id: fence.task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(fence),
            seat_end: Some(seat_end),
            exit_facts,
            key: RunKey::NotRead,
            codec_root: None,
            kind: EndTaskRunKind::Failed {
                error_code: error_code.into(),
                error_message,
                error_data,
                retry,
            },
        }
    }

    /// Constructs a dead-worker recovery end/retry item: [`Self::lost_attempt`]
    /// for [`LostWorkCause::WorkerDied`].
    pub fn recovery_worker_lost(
        fence: AttemptFence,
        retention_class_id: i16,
        retry: Option<EndTaskRunRetry>,
    ) -> Self {
        Self::lost_attempt(fence, retention_class_id, retry, LostWorkCause::WorkerDied)
    }

    /// Constructs the end/retry item of an attempt that was lost for `cause`
    /// (`ended_by = Recovery`, the seat end, the code and the message of
    /// `cause`).
    pub(crate) fn lost_attempt(
        fence: AttemptFence,
        retention_class_id: i16,
        retry: Option<EndTaskRunRetry>,
        cause: LostWorkCause,
    ) -> Self {
        Self {
            task_run_id: fence.task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::Recovery,
            fence: Some(fence),
            seat_end: Some(cause.seat_end()),
            exit_facts: None,
            key: RunKey::NotRead,
            codec_root: None,
            kind: EndTaskRunKind::Failed {
                error_code: cause.code().as_str().to_owned(),
                error_message: Some(cause.message().to_owned()),
                error_data: None,
                retry,
            },
        }
    }

    /// Constructs a non-fenced cancellation item (e.g. `TaskRunCancel`, `TaskRunCancelByRun`,
    /// `WorkflowRunEnding`, `StoppedByWorkflowCode`, `RefusedByRunLimit`).
    pub fn cancelled(
        task_run_id: Uuid,
        retention_class_id: i16,
        ended_by: AttemptEndedBy,
        error_code: impl Into<String>,
    ) -> Self {
        Self {
            task_run_id,
            retention_class_id,
            ended_by,
            fence: None,
            seat_end: None,
            exit_facts: None,
            key: RunKey::NotRead,
            codec_root: None,
            kind: EndTaskRunKind::Cancelled {
                error_code: error_code.into(),
                error_message: None,
                error_data: None,
            },
        }
    }

    /// Constructs a deadline expiration item (`ended_by = DeadlineExpiry`,
    /// `outcome = DeadlinePassed`), whose end code is the deadline cause:
    /// where the run waited when its deadline passed.
    pub fn deadline_passed(
        task_run_id: Uuid,
        retention_class_id: i16,
        fence: Option<AttemptFence>,
        error_code: DeadlineCause,
    ) -> Self {
        Self {
            task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::DeadlineExpiry,
            fence,
            seat_end: None,
            exit_facts: None,
            key: RunKey::NotRead,
            codec_root: None,
            kind: EndTaskRunKind::DeadlinePassed {
                error_code: error_code.as_str().to_owned(),
                error_message: None,
            },
        }
    }

    /// Gives the end the key of the task run that the caller read, so that the end does
    /// not read the row of the task run.
    pub fn with_key(mut self, key: RunKey) -> Self {
        self.key = key;
        self
    }

    /// Sets an explicit run-tree codec root for [`ValueCodec`] framing.
    pub fn with_codec_root(mut self, root: Option<CodecRoot>) -> Self {
        self.codec_root = root;
        self
    }
}

/// Where an end batch takes its time from: the end time of every item, and the
/// time of the rows that follow an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndBatchTime {
    /// The end function reads it: the wall clock under the run lock for a batch
    /// with a workflow step, the start of the transaction for any other batch.
    ReadByTheEnd,
    /// The caller holds lock X of the workflow run that owns every item, read
    /// `at` under it, and writes rows of its own with it: one operation has
    /// one time.
    OfTheCallersRunLock { at: DateTime<Utc> },
}

impl EndBatchTime {
    /// The argument `p_run_locked_at` of the end function. Pure.
    const fn run_locked_at(self) -> Option<DateTime<Utc>> {
        match self {
            Self::ReadByTheEnd => None,
            Self::OfTheCallersRunLock { at } => Some(at),
        }
    }
}

/// Whether a value above [`EndBatchOptions::stored_value_limit`] is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueAboveLimit {
    /// The end is recorded with `RESULT_TOO_LARGE`.
    Refused,
    /// The write reads the limit that the cluster registered, and refuses the
    /// value only above that one. A worker that declares a lower limit than a
    /// newer registration so refuses no value that the cluster takes. A write
    /// with no value above its limit reads nothing: a worker that declares a
    /// higher limit than a newer registration keeps its own limit until it
    /// stops, because a read for each end costs more than that window.
    JudgedByTheRegisteredLimit,
}

/// What a batch does at the lock of a workflow run or of a limit key that another transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldLocks {
    /// The batch waits until each lock is free: every item is answered with its outcome.
    WaitUntilFree,
    /// The batch waits for all its held locks together at most this long, in whole milliseconds. An
    /// item whose lock is still held is not written ([`EndTaskRunBatchOutcome::held`]); the other
    /// items are.
    AnswerAfter(Duration),
}

impl HeldLocks {
    /// The argument `p_held_lock_wait_ms` of the end function. Pure.
    fn wait_milliseconds(self) -> Option<i32> {
        match self {
            Self::WaitUntilFree => None,
            Self::AnswerAfter(wait) => Some(i32::try_from(wait.as_millis()).unwrap_or(i32::MAX)),
        }
    }
}

/// Execution options for [`end_task_run_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndBatchOptions {
    /// Stored byte limit enforced on `result` and `error_data` after codec framing.
    /// Defaults to [`STORED_VALUE_MAXIMUM`] (256 MiB).
    pub stored_value_limit: usize,
    /// What a value above `stored_value_limit` gives (defaults to
    /// [`ValueAboveLimit::Refused`]).
    pub above_limit: ValueAboveLimit,
    /// Pool checkout class (defaults to [`CheckoutClass::Reserved`] so end writes
    /// never wait behind the reserve gate).
    pub checkout_class: CheckoutClass,
    /// The time of the batch (defaults to [`EndBatchTime::ReadByTheEnd`]).
    pub time: EndBatchTime,
    /// The locks that other transactions hold (defaults to [`HeldLocks::WaitUntilFree`]).
    pub held_locks: HeldLocks,
}

impl Default for EndBatchOptions {
    fn default() -> Self {
        Self {
            stored_value_limit: STORED_VALUE_MAXIMUM,
            above_limit: ValueAboveLimit::Refused,
            checkout_class: CheckoutClass::Reserved,
            time: EndBatchTime::ReadByTheEnd,
            held_locks: HeldLocks::WaitUntilFree,
        }
    }
}

impl EndBatchOptions {
    /// The default options for a wake-up that ends open steps of its run: it
    /// holds the run's lock X and read `at` under it.
    pub(crate) fn of_run_locked_at(at: DateTime<Utc>) -> Self {
        Self {
            time: EndBatchTime::OfTheCallersRunLock { at },
            ..Self::default()
        }
    }

    /// The options of a worker whose definitions declare the stored value
    /// limit `limit_bytes` (registration keeps it from
    /// `STORED_VALUE_MIN_BYTES` to [`STORED_VALUE_MAXIMUM`]). The limit that the
    /// cluster registered last judges a value above it
    /// ([`ValueAboveLimit::JudgedByTheRegisteredLimit`]).
    ///
    /// Defect: a `limit_bytes` that does not fit `usize`; registration
    /// never lets one through.
    pub fn of_declared_limit(limit_bytes: u64) -> Self {
        Self {
            stored_value_limit: usize::try_from(limit_bytes)
                .expect("a registered stored value limit fits usize"),
            above_limit: ValueAboveLimit::JudgedByTheRegisteredLimit,
            ..Self::default()
        }
    }

    /// Returns the effective stored-value byte cap clamped to `1..=STORED_VALUE_MAXIMUM`.
    pub fn effective_stored_value_limit(self) -> usize {
        self.stored_value_limit.clamp(1, STORED_VALUE_MAXIMUM)
    }
}

/// Per-item outcome returned by [`end_task_run_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndTaskRunItemOutcome {
    /// The transition committed in this transaction.
    Applied {
        ended_at: DateTime<Utc>,
        next_attempt: Option<i16>,
        retry_due_at: Option<DateTime<Utc>>,
        /// True when the result or the error data of the attempt exceeded
        /// `stored_value_limit`: the end is recorded with `RESULT_TOO_LARGE` and
        /// no retry instead.
        converted_to_result_too_large: bool,
    },
    /// This caller's own fenced end or retry had already committed in an earlier
    /// transaction (lost-reply reconciliation).
    AlreadyApplied {
        ended_at: DateTime<Utc>,
        next_attempt: Option<i16>,
        retry_due_at: Option<DateTime<Utc>>,
    },
    /// The caller no longer holds the claim generation for this attempt.
    LostClaim { ended_at: Option<DateTime<Utc>> },
    /// The row exists in a state that forbids this transition.
    SourceStateConflict { ended_at: Option<DateTime<Utc>> },
    /// No attempt entry, superseded attempt, end row, or task run exists.
    TaskAbsent,
    /// Required retention partition leaf does not exist yet, and partition
    /// maintenance covers its window: the caller can try again after
    /// maintenance creates the leaf. Sibling items in the batch were
    /// unaffected.
    LeafNotMade { leaf_name: String },
    /// Required retention partition leaf is gone from a window that partition
    /// maintenance does not cover (its upper date is at or before today, or its
    /// range is closed-purged, detaching, or dropped). Sibling items in the
    /// batch were unaffected.
    LeafGone { leaf_name: String },
}

impl EndTaskRunItemOutcome {
    /// Whether this write applied (or reconciled) a retry transition rather than a terminal end.
    pub const fn is_retry(&self) -> bool {
        matches!(
            self,
            Self::Applied {
                next_attempt: Some(_),
                ..
            } | Self::AlreadyApplied {
                next_attempt: Some(_),
                ..
            }
        )
    }

    /// Whether the caller's write succeeded or was already durably applied.
    pub const fn is_applied_or_already(&self) -> bool {
        matches!(self, Self::Applied { .. } | Self::AlreadyApplied { .. })
    }
}

/// Batch outcome returned by [`end_task_run_batch`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EndTaskRunBatchOutcome {
    /// Outcomes in exact caller input order, without the items of `held`.
    pub results: Vec<(Uuid, EndTaskRunItemOutcome)>,
    /// The items that are not written, because another transaction still held the lock of their
    /// workflow run or of their limit key. Empty for [`HeldLocks::WaitUntilFree`].
    pub held: Vec<Uuid>,
    /// True if at least one item applied a write that may have owed notices.
    pub emitted_notices: bool,
    /// True if at least one item returned `AlreadyApplied`, triggering
    /// `perennial_commit_waits_for_replication()` before `COMMIT`.
    pub waited_for_replication: bool,
}

/// Errors validating or executing an end batch.
#[derive(Debug, thiserror::Error)]
pub enum TerminalizationError {
    #[error("end batch has {actual} items, exceeding maximum of {maximum}")]
    BatchTooLarge { actual: usize, maximum: usize },
    #[error("end batch contains duplicate task_run_id {task_run_id}")]
    DuplicateTaskRunId { task_run_id: Uuid },
    #[error("task_run_id {task_run_id} with ended_by {ended_by} requires an attempt fence")]
    MissingFence {
        task_run_id: Uuid,
        ended_by: AttemptEndedBy,
    },
    #[error("fence task_run_id {fence_task_run_id} does not match item task_run_id {expected}")]
    FenceTaskRunIdMismatch {
        expected: Uuid,
        fence_task_run_id: Uuid,
    },
    #[error("task_run_id {task_run_id} with ended_by {ended_by} requires a seat end code")]
    MissingSeatEnd {
        task_run_id: Uuid,
        ended_by: AttemptEndedBy,
    },
    #[error("invalid exit facts for task_run_id {task_run_id}: {source}")]
    ExitFacts {
        task_run_id: Uuid,
        #[source]
        source: ExitFactsError,
    },
    #[error("invalid error_code {code:?} for task_run_id {task_run_id}")]
    InvalidErrorCode { task_run_id: Uuid, code: String },
    #[error("retry delay for task_run_id {task_run_id} exceeds i64 microsecond range")]
    RetryDelayOverflow { task_run_id: Uuid },
    #[error(
        "next_suspect_count {got} for task_run_id {task_run_id} must be in 0..={MAX_SUSPECT_COUNT}"
    )]
    SuspectCountOutOfRange { task_run_id: Uuid, got: i16 },
    #[error("value codec failed for task_run_id {task_run_id}: {source}")]
    ValueCodec {
        task_run_id: Uuid,
        #[source]
        source: ValueCodecError,
    },
    #[error("end row decode failed for task_run_id {task_run_id}: {source}")]
    Decode {
        task_run_id: Uuid,
        #[source]
        source: AttemptEndDecodeError,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for TerminalizationError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::Statement(failure))
    }
}

impl From<RowDecodeError> for TerminalizationError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::RowDecode(error))
    }
}

impl From<ContractBreach> for TerminalizationError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::ReadContract(breach))
    }
}

impl From<TerminalizationError> for BrokerError {
    /// A broker error keeps its own cause, so a caller still sees whether a
    /// failed statement may clear. Every other variant is a call that broke
    /// the contract of the end batch: the same call meets it again.
    fn from(error: TerminalizationError) -> Self {
        match error {
            TerminalizationError::Broker(broker) => broker,
            other @ (TerminalizationError::BatchTooLarge { .. }
            | TerminalizationError::DuplicateTaskRunId { .. }
            | TerminalizationError::MissingFence { .. }
            | TerminalizationError::FenceTaskRunIdMismatch { .. }
            | TerminalizationError::MissingSeatEnd { .. }
            | TerminalizationError::ExitFacts { .. }
            | TerminalizationError::InvalidErrorCode { .. }
            | TerminalizationError::RetryDelayOverflow { .. }
            | TerminalizationError::SuspectCountOutOfRange { .. }
            | TerminalizationError::ValueCodec { .. }
            | TerminalizationError::Decode { .. }) => BrokerError::TerminalizationContract(
                ContractBreach::impossible("the end batch of task runs", other),
            ),
        }
    }
}

/// The text `message` as the error message column holds it: U+FFFD in place
/// of each U+0000, which no PostgreSQL text holds, and at most
/// [`ERROR_MESSAGE_MAXIMUM`] bytes, cut on a character boundary. Pure.
pub(crate) fn stored_error_message(message: &str) -> String {
    let storable = message.replace('\0', "\u{FFFD}");
    truncate_utf8_to_bytes(&storable, ERROR_MESSAGE_MAXIMUM)
}

struct PreparedEndItem<'item> {
    input_index: usize,
    task_run_id: Uuid,
    retention_class_id: i16,
    ended_by: i16,
    outcome: i16,
    worker_id: Option<i32>,
    claim_generation: Option<i64>,
    attempt: Option<i16>,
    ended_how: Option<i16>,
    exit_kind: Option<i16>,
    exit_value: Option<i32>,
    error_code: Option<String>,
    error_message: Option<String>,
    result: Option<Cow<'item, [u8]>>,
    error_data: Option<Vec<u8>>,
    retry: bool,
    retry_delay_us: Option<i64>,
    retry_route_id: Option<i32>,
    next_suspect_count: Option<i16>,
    key_digest: Option<Uuid>,
    lookup_key_digest: bool,
    converted_to_result_too_large: bool,
}

fn prepare_items<'item>(
    codec: Option<&dyn ValueCodec>,
    items: &'item [EndTaskRunItem],
    options: EndBatchOptions,
) -> Result<Vec<PreparedEndItem<'item>>, TerminalizationError> {
    prepare_items_iter(codec, items.len(), items.iter(), options)
}

fn prepare_items_iter<'item>(
    codec: Option<&dyn ValueCodec>,
    len: usize,
    items: impl Iterator<Item = &'item EndTaskRunItem>,
    options: EndBatchOptions,
) -> Result<Vec<PreparedEndItem<'item>>, TerminalizationError> {
    if len > END_BATCH_MAXIMUM {
        return Err(TerminalizationError::BatchTooLarge {
            actual: len,
            maximum: END_BATCH_MAXIMUM,
        });
    }

    let effective_limit = options.effective_stored_value_limit();
    let error_data_limit = effective_limit.min(STORED_WRAPPER_MAXIMUM);
    let mut seen_ids = HashSet::with_capacity(len);
    let mut prepared = Vec::with_capacity(len);

    for (input_index, item) in items.enumerate() {
        if !seen_ids.insert(item.task_run_id) {
            return Err(TerminalizationError::DuplicateTaskRunId {
                task_run_id: item.task_run_id,
            });
        }
        prepared.push(prepare_one_item(
            codec,
            input_index,
            item,
            effective_limit,
            error_data_limit,
        )?);
    }

    Ok(prepared)
}

fn prepare_one_item<'item>(
    codec: Option<&dyn ValueCodec>,
    input_index: usize,
    item: &'item EndTaskRunItem,
    effective_limit: usize,
    error_data_limit: usize,
) -> Result<PreparedEndItem<'item>, TerminalizationError> {
    if let Some(fence) = item.fence {
        if fence.task_run_id != item.task_run_id {
            return Err(TerminalizationError::FenceTaskRunIdMismatch {
                expected: item.task_run_id,
                fence_task_run_id: fence.task_run_id,
            });
        }
    }

    let requires_fence = match item.ended_by {
        AttemptEndedBy::Worker | AttemptEndedBy::Recovery => true,
        AttemptEndedBy::TaskRunCancel
        | AttemptEndedBy::WorkflowRunEnding
        | AttemptEndedBy::DeadlineExpiry
        | AttemptEndedBy::StoppedByWorkflowCode
        | AttemptEndedBy::TaskRunCancelByRun
        | AttemptEndedBy::RefusedByRunLimit
        | AttemptEndedBy::TaskRunRecordUnreadable
        | AttemptEndedBy::TaskRunBeginRefused => false,
    };
    if requires_fence && item.fence.is_none() {
        return Err(TerminalizationError::MissingFence {
            task_run_id: item.task_run_id,
            ended_by: item.ended_by,
        });
    }
    if requires_fence && item.seat_end.is_none() {
        return Err(TerminalizationError::MissingSeatEnd {
            task_run_id: item.task_run_id,
            ended_by: item.ended_by,
        });
    }

    if let Some(seat_end) = item.seat_end {
        ExitFacts::validate_for_seat_end(item.exit_facts, seat_end).map_err(|source| {
            TerminalizationError::ExitFacts {
                task_run_id: item.task_run_id,
                source,
            }
        })?;
    } else if let Some(facts) = item.exit_facts {
        facts
            .validate()
            .map_err(|source| TerminalizationError::ExitFacts {
                task_run_id: item.task_run_id,
                source,
            })?;
    }

    let (worker_id, claim_generation, attempt) = match item.fence {
        Some(f) => (Some(f.worker_id), Some(f.claim_generation), Some(f.attempt)),
        None => (None, None, None),
    };
    let (exit_kind, exit_value) = match item.exit_facts {
        Some(f) => (Some(f.kind.to_db_code()), f.value),
        None => (None, None),
    };
    let codec_root = item
        .codec_root
        .unwrap_or_else(|| CodecRoot::task_run(item.task_run_id));

    let mut converted_to_result_too_large = false;

    let (
        outcome,
        error_code,
        error_message,
        result,
        error_data,
        retry,
        retry_delay_us,
        retry_route_id,
        next_suspect_count,
    ) = match &item.kind {
        EndTaskRunKind::Completed { result } => match result {
            Some(value) => {
                let ctx = CodecContext::new(CodecRole::Output, codec_root);
                match encode_plain_stored(codec, value, &ctx, Some(effective_limit)) {
                    Ok(encoded) => (
                        RunEndKind::Completed.to_db_code(),
                        None,
                        None,
                        Some(encoded),
                        None,
                        false,
                        None,
                        None,
                        None,
                    ),
                    Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
                        converted_to_result_too_large = true;
                        (
                                RunEndKind::Failed.to_db_code(),
                                Some(BuiltInCode::ResultTooLarge.as_str().to_owned()),
                                Some(format!(
                                    "task output ({actual} bytes) exceeded stored value limit of {limit} bytes"
                                )),
                                None,
                                None,
                                false,
                                None,
                                None,
                                None,
                            )
                    }
                    Err(source) => {
                        return Err(TerminalizationError::ValueCodec {
                            task_run_id: item.task_run_id,
                            source,
                        });
                    }
                }
            }
            None => (
                RunEndKind::Completed.to_db_code(),
                None,
                None,
                None,
                None,
                false,
                None,
                None,
                None,
            ),
        },
        EndTaskRunKind::Failed {
            error_code,
            error_message,
            error_data,
            retry,
        } => {
            validate_error_code(item.task_run_id, error_code)?;
            let encoded_err_data = encode_error_data(
                codec,
                item.task_run_id,
                codec_root,
                error_data.as_deref(),
                error_data_limit,
            )?;
            let (error_code, stored_message, encoded_err_data, retry) = match encoded_err_data {
                EncodedErrorData::NotGiven => (
                    error_code.clone(),
                    error_message.as_deref().map(stored_error_message),
                    None,
                    retry.as_ref(),
                ),
                EncodedErrorData::Stored(encoded) => (
                    error_code.clone(),
                    error_message.as_deref().map(stored_error_message),
                    Some(encoded),
                    retry.as_ref(),
                ),
                EncodedErrorData::OverLimit(size) => {
                    converted_to_result_too_large = true;
                    (
                        BuiltInCode::ResultTooLarge.as_str().to_owned(),
                        Some(size.message_of(error_code)),
                        None,
                        None,
                    )
                }
            };
            let (do_retry, delay_us, route_id, suspect) = match retry {
                Some(r) => {
                    if let Some(s) = r.next_suspect_count {
                        if s < 0 || s > i16::from(MAX_SUSPECT_COUNT) {
                            return Err(TerminalizationError::SuspectCountOutOfRange {
                                task_run_id: item.task_run_id,
                                got: s,
                            });
                        }
                    }
                    let us = i64::try_from(r.delay.as_micros()).map_err(|_| {
                        TerminalizationError::RetryDelayOverflow {
                            task_run_id: item.task_run_id,
                        }
                    })?;
                    (true, Some(us), r.retry_route_id, r.next_suspect_count)
                }
                None => (false, None, None, None),
            };
            (
                RunEndKind::Failed.to_db_code(),
                Some(error_code),
                stored_message,
                None,
                encoded_err_data,
                do_retry,
                delay_us,
                route_id,
                suspect,
            )
        }
        EndTaskRunKind::Cancelled {
            error_code,
            error_message,
            error_data,
        } => {
            validate_error_code(item.task_run_id, error_code)?;
            let encoded_err_data = encode_error_data(
                codec,
                item.task_run_id,
                codec_root,
                error_data.as_deref(),
                error_data_limit,
            )?;
            let (error_code, stored_message, encoded_err_data) = match encoded_err_data {
                EncodedErrorData::NotGiven => (
                    error_code.clone(),
                    error_message.as_deref().map(stored_error_message),
                    None,
                ),
                EncodedErrorData::Stored(encoded) => (
                    error_code.clone(),
                    error_message.as_deref().map(stored_error_message),
                    Some(encoded),
                ),
                EncodedErrorData::OverLimit(size) => {
                    converted_to_result_too_large = true;
                    (
                        BuiltInCode::ResultTooLarge.as_str().to_owned(),
                        Some(size.message_of(error_code)),
                        None,
                    )
                }
            };
            (
                RunEndKind::Cancelled.to_db_code(),
                Some(error_code),
                stored_message,
                None,
                encoded_err_data,
                false,
                None,
                None,
                None,
            )
        }
        EndTaskRunKind::DeadlinePassed {
            error_code,
            error_message,
        } => {
            validate_error_code(item.task_run_id, error_code)?;
            let stored_message = error_message.as_deref().map(stored_error_message);
            (
                RunEndKind::DeadlinePassed.to_db_code(),
                Some(error_code.clone()),
                stored_message,
                None,
                None,
                false,
                None,
                None,
                None,
            )
        }
    };

    Ok(PreparedEndItem {
        input_index,
        task_run_id: item.task_run_id,
        retention_class_id: item.retention_class_id,
        ended_by: item.ended_by.to_db_code(),
        outcome,
        worker_id,
        claim_generation,
        attempt,
        ended_how: item.seat_end.map(SeatEndCode::to_db_code),
        exit_kind,
        exit_value,
        error_code,
        error_message,
        result,
        error_data,
        retry,
        retry_delay_us,
        retry_route_id,
        next_suspect_count,
        key_digest: item.key.digest(),
        lookup_key_digest: item.key == RunKey::NotRead,
        converted_to_result_too_large,
    })
}

fn validate_error_code(task_run_id: Uuid, code: &str) -> Result<(), TerminalizationError> {
    if code.is_empty() || code.len() > DECLARED_ERROR_CODE_MAX_BYTES {
        return Err(TerminalizationError::InvalidErrorCode {
            task_run_id,
            code: code.to_owned(),
        });
    }
    Ok(())
}

/// The size of error data whose stored form is over the limit of a stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ErrorDataOverLimit {
    pub(crate) actual_bytes: usize,
    pub(crate) limit_bytes: usize,
}

impl ErrorDataOverLimit {
    /// The message of the end `RESULT_TOO_LARGE` that replaces the error
    /// `error_code`: it names that error, whose data is not stored. Pure.
    pub(crate) fn message_of(self, error_code: &str) -> String {
        let Self {
            actual_bytes,
            limit_bytes,
        } = self;
        format!(
            "the data of the error {error_code} ({actual_bytes} bytes) exceeded the stored value \
             limit of {limit_bytes} bytes"
        )
    }
}

/// The error data of an end, for its row.
enum EncodedErrorData {
    NotGiven,
    Stored(Vec<u8>),
    OverLimit(ErrorDataOverLimit),
}

/// The stored form of the error data `plain`. Calls the codec.
///
/// Errors: the refusal of the codec for another cause than the size.
fn encode_error_data(
    codec: Option<&dyn ValueCodec>,
    task_run_id: Uuid,
    codec_root: CodecRoot,
    plain: Option<&[u8]>,
    effective_limit: usize,
) -> Result<EncodedErrorData, TerminalizationError> {
    let Some(bytes) = plain else {
        return Ok(EncodedErrorData::NotGiven);
    };
    let ctx = CodecContext::new(CodecRole::ErrorData, codec_root);
    match encode_stored_bytes(codec, bytes, &ctx, Some(effective_limit)) {
        Ok(encoded) => Ok(EncodedErrorData::Stored(encoded)),
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            Ok(EncodedErrorData::OverLimit(ErrorDataOverLimit {
                actual_bytes: actual,
                limit_bytes: limit,
            }))
        }
        Err(source) => Err(TerminalizationError::ValueCodec {
            task_run_id,
            source,
        }),
    }
}

/// Whether the registered limit must be read before `prepared` is written: a
/// value of it is above the limit of `options`, and that limit is not the last
/// word. Pure.
fn needs_the_registered_limit(options: EndBatchOptions, prepared: &[PreparedEndItem<'_>]) -> bool {
    match options.above_limit {
        ValueAboveLimit::Refused => false,
        ValueAboveLimit::JudgedByTheRegisteredLimit => prepared
            .iter()
            .any(|item| item.converted_to_result_too_large),
    }
}

/// `prepared` under the registered limit in `rows`, the answer of
/// [`READ_REGISTERED_LIMIT`]. A registered limit that is not higher than the one
/// of `options`, or a cluster with no settings row, changes nothing. Pure but for
/// the codec.
///
/// Errors: as [`prepare_items`], and a row that does not decode.
fn prepared_under_registered_limit<'item>(
    rows: &[tokio_postgres::Row],
    codec: Option<&dyn ValueCodec>,
    item_at: impl Fn(usize) -> &'item EndTaskRunItem,
    options: EndBatchOptions,
    mut prepared: Vec<PreparedEndItem<'item>>,
) -> Result<Vec<PreparedEndItem<'item>>, TerminalizationError> {
    let Some(row) = rows.first() else {
        return Ok(prepared);
    };
    let stored: i64 =
        column(row, &READ_REGISTERED_LIMIT, "stored_value_limit").map_err(BrokerError::from)?;
    let registered = stored_value_limit_bytes(READ_REGISTERED_LIMIT.name(), stored)
        .map_err(BrokerError::from)?;
    if registered <= options.effective_stored_value_limit() {
        return Ok(prepared);
    }
    let error_data_limit = registered.min(STORED_WRAPPER_MAXIMUM);
    for slot in &mut prepared {
        if slot.converted_to_result_too_large {
            *slot = prepare_one_item(
                codec,
                slot.input_index,
                item_at(slot.input_index),
                registered,
                error_data_limit,
            )?;
        }
    }
    Ok(prepared)
}

/// Executes a unified end batch (up to [`END_BATCH_MAXIMUM`] items) inside an
/// existing `READ COMMITTED` transaction without committing it.
///
/// The caller is responsible for committing the transaction and poking
/// [`NoticePump`] when `outcome.emitted_notices` is true.
pub async fn end_task_run_batch_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[EndTaskRunItem],
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if items.is_empty() {
        return Ok(EndTaskRunBatchOutcome::default());
    }

    let mut prepared = prepare_items(codec, items, options)?;
    if needs_the_registered_limit(options, &prepared) {
        let read = READ_REGISTERED_LIMIT.bind().finish();
        let rows = query_in(tx, log, &read, deadline).await?;
        prepared = prepared_under_registered_limit(&rows, codec, |i| &items[i], options, prepared)?;
    }

    prepared.sort_by_key(|item| item.task_run_id);
    end_prepared_in_tx(tx, log, &prepared, options, deadline).await
}

async fn end_task_run_batch_refs_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[&EndTaskRunItem],
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if items.is_empty() {
        return Ok(EndTaskRunBatchOutcome::default());
    }

    let mut prepared = prepare_items_iter(codec, items.len(), items.iter().copied(), options)?;
    if needs_the_registered_limit(options, &prepared) {
        let read = READ_REGISTERED_LIMIT.bind().finish();
        let rows = query_in(tx, log, &read, deadline).await?;
        prepared = prepared_under_registered_limit(&rows, codec, |i| items[i], options, prepared)?;
    }

    prepared.sort_by_key(|item| item.task_run_id);
    end_prepared_in_tx(tx, log, &prepared, options, deadline).await
}

/// The end of `prepared`, which is in ascending task run id order, in `tx`.
async fn end_prepared_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    prepared: &[PreparedEndItem<'_>],
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    let columns = EndColumns::of(prepared);
    let arguments = BatchArguments::of(&options);
    let rows = query_in(tx, log, &columns.statement(&arguments), deadline).await?;
    match answer_of_rows(&rows, prepared)? {
        BatchAnswer::Ended(outcome) => Ok(outcome),
        BatchAnswer::NeedsTransaction => Err(broken_answer(
            "it asked for a READ COMMITTED transaction inside one".to_owned(),
        )),
    }
}

/// Ends a batch (up to [`END_BATCH_MAXIMUM`] items) on `connection` and commits
/// it: one statement in autocommit. Two cases take a `READ COMMITTED`
/// transaction: a `COMMIT` with a duty ([`CorePool::commit_has_a_duty`]), and
/// a session at another isolation level, where the statement writes nothing.
///
/// It pokes no [`NoticePump`]: the caller does when `emitted_notices` is true.
///
/// Errors: a refused item or a refused statement, and nothing is written; a
/// statement or a `COMMIT` with an unknown outcome, and then the whole batch
/// is written or nothing of it. A repeat of the batch is safe: an item that was
/// written answers [`EndTaskRunItemOutcome::AlreadyApplied`].
pub(crate) async fn end_task_run_batch_on(
    pool: &CorePool,
    connection: &mut PooledConnection,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[EndTaskRunItem],
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if items.is_empty() {
        return Ok(EndTaskRunBatchOutcome::default());
    }
    let prepared = prepare_items(codec, items, options)?;
    end_prepared_on(
        pool, connection, log, codec, items, prepared, options, deadline,
    )
    .await
}

/// Writes an already-validated and encoded batch on `connection` and commits
/// it. Re-encodes only when the cluster's registered stored-value limit is
/// higher than `options.effective_stored_value_limit()` and an item was
/// converted to `RESULT_TOO_LARGE`.
async fn end_prepared_on<'item>(
    pool: &CorePool,
    connection: &mut PooledConnection,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &'item [EndTaskRunItem],
    mut prepared: Vec<PreparedEndItem<'item>>,
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if needs_the_registered_limit(options, &prepared) {
        let read = READ_REGISTERED_LIMIT.bind().finish();
        let rows = read_on(connection, log, &read, deadline).await?;
        prepared = prepared_under_registered_limit(&rows, codec, |i| &items[i], options, prepared)?;
    }
    prepared.sort_by_key(|item| item.task_run_id);
    if !pool.commit_has_a_duty() {
        let columns = EndColumns::of(&prepared);
        let arguments = BatchArguments::of(&options);
        let statement = columns.statement(&arguments);
        let rows = query_on(connection, log, &statement, deadline).await?;
        match answer_of_rows(&rows, &prepared)? {
            BatchAnswer::Ended(outcome) => return Ok(outcome),
            BatchAnswer::NeedsTransaction => {}
        }
    }
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    match end_prepared_in_tx(&mut tx, log, &prepared, options, deadline).await {
        Ok(outcome) => {
            tx.commit(deadline).await?;
            Ok(outcome)
        }
        Err(refused) => {
            // The refusal is the answer; a failed ROLLBACK discards the connection.
            let _rolled_back = tx.rollback(deadline).await;
            Err(refused)
        }
    }
}

/// Ends any number of task runs in the caller's transaction: at most
/// [`END_BATCH_MAXIMUM`] of them as one batch ([`end_task_run_batch_in_tx`]),
/// more of them as several batches in ascending task run id order. The
/// answer holds every item in the order of `items`.
///
/// The caller holds the limit key locks of every item before the call, so no
/// batch takes a key lock below one of an earlier batch. Several batches
/// lock every entry before the first one: the entry locks of a later batch
/// would else come after the key rows and the waiter entries of an earlier
/// one, against the order of every other writer. The permits of all batches
/// are owed: the commit command of the transaction returns them
/// ([`PooledConnection::begin_owing_permit_returns`]).
///
/// Errors: as [`end_task_run_batch_in_tx`]. The writes of the batches before
/// the failed one are in the transaction, so the caller rolls it back.
pub(crate) async fn end_task_runs_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[EndTaskRunItem],
    options: EndBatchOptions,
    deadline: WorkDeadline,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if items.len() <= END_BATCH_MAXIMUM {
        return end_task_run_batch_in_tx(tx, log, codec, items, options, deadline).await;
    }
    let mut ascending: Vec<&EndTaskRunItem> = items.iter().collect();
    ascending.sort_by_key(|item| item.task_run_id);
    let ids: Vec<Uuid> = ascending.iter().map(|item| item.task_run_id).collect();
    let lock = LOCK_ENTRIES_OF_SEVERAL_BATCHES.bind().value(&ids).finish();
    let _locked_rows = query_in(tx, log, &lock, deadline).await?;

    let mut ended = EndTaskRunBatchOutcome::default();
    for batch in ascending.chunks(END_BATCH_MAXIMUM) {
        let answered =
            end_task_run_batch_refs_in_tx(tx, log, codec, batch, options, deadline).await?;
        ended.results.extend(answered.results);
        ended.emitted_notices |= answered.emitted_notices;
        ended.waited_for_replication |= answered.waited_for_replication;
    }
    let place_of: HashMap<Uuid, usize> = items
        .iter()
        .enumerate()
        .map(|(place, item)| (item.task_run_id, place))
        .collect();
    ended
        .results
        .sort_by_key(|(task_run_id, _)| place_of.get(task_run_id).copied());
    Ok(ended)
}

/// Ends a batch of up to [`END_BATCH_MAXIMUM`] items on a connection of `pool`
/// ([`end_task_run_batch_on`]).
///
/// The answer holds the items in the order of the caller. `notice_pump` is
/// poked after the commit when an item applied.
pub async fn end_task_run_batch(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[EndTaskRunItem],
    options: EndBatchOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<EndTaskRunBatchOutcome, TerminalizationError> {
    if items.is_empty() {
        return Ok(EndTaskRunBatchOutcome::default());
    }

    // Validate & encode once before checking out a connection so validation
    // errors never touch the database.
    let prepared = prepare_items(codec, items, options)?;

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = pool
        .checkout_before(options.checkout_class, deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: CALL_END_TASK_RUN_BATCH.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    let outcome = end_prepared_on(
        pool, &mut conn, log, codec, items, prepared, options, deadline,
    )
    .await?;

    if outcome.emitted_notices {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    Ok(outcome)
}

/// Single-item convenience wrapper over [`end_task_run_batch`].
pub async fn end_task_run(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    item: &EndTaskRunItem,
    options: EndBatchOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let mut batch = end_task_run_batch(
        pool,
        log,
        codec,
        std::slice::from_ref(item),
        options,
        notice_pump,
    )
    .await?;
    let (_, outcome) = batch.results.pop().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the end of task run {}", item.task_run_id),
            "its batch of one item answered no outcome",
        )
    })?;
    Ok(outcome)
}

/// Direct (inline or database) step attempt end descriptor persisted through
/// `perennial_end_task_run_batch` inside the owning wake-up transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirectStepTaskEnd {
    pub task_run_id: Uuid,
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    /// `2` = inline step, `3` = database step.
    pub invocation: i16,
    pub task_name_id: i32,
    pub worker_id: i32,
    pub claim_generation: i64,
    pub claimed_at: DateTime<Utc>,
    pub began_at: DateTime<Utc>,
    pub attempt: i16,
    pub ended_by: AttemptEndedBy,
    pub outcome: RunEndKind,
    pub ended_how: SeatEndCode,
    pub exit_facts: Option<ExitFacts>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
    pub retry: Option<EndTaskRunRetry>,
    pub time: EndBatchTime,
}

/// The columns of the end batch of one direct step attempt, stored inline in
/// 1-element stack arrays (zero `Vec` allocations).
struct DirectEndColumns<'a> {
    task_run_ids: [Uuid; 1],
    retention_class_ids: [i16; 1],
    ended_bys: [i16; 1],
    outcomes: [i16; 1],
    worker_ids: [Option<i32>; 1],
    claim_generations: [Option<i64>; 1],
    attempts: [Option<i16>; 1],
    ended_hows: [Option<i16>; 1],
    exit_kinds: [Option<i16>; 1],
    exit_values: [Option<i32>; 1],
    error_codes: [Option<&'a str>; 1],
    error_messages: [Option<String>; 1],
    results: [Option<&'a [u8]>; 1],
    error_datas: [Option<&'a [u8]>; 1],
    retries: [bool; 1],
    retry_delay_us: [Option<i64>; 1],
    retry_route_ids: [Option<i32>; 1],
    next_suspect_counts: [Option<i16>; 1],
    key_digests: [Option<Uuid>; 1],
    lookup_key_digests: [bool; 1],
    direct_invocations: [Option<i16>; 1],
    direct_claimed_ats: [Option<DateTime<Utc>>; 1],
    direct_began_ats: [Option<DateTime<Utc>>; 1],
    direct_task_name_ids: [Option<i32>; 1],
    direct_workflow_run_ids: [Option<Uuid>; 1],
    run_locked_at: Option<DateTime<Utc>>,
}

impl<'a> DirectEndColumns<'a> {
    /// The columns of the end `item`. Pure.
    ///
    /// Errors: a contract breach for an invocation that is not the one of a
    /// direct step.
    fn of(item: &'a DirectStepTaskEnd) -> Result<Self, TerminalizationError> {
        if !matches!(item.invocation, 2 | 3) {
            return Err(ContractBreach::impossible(
                format!("the end of the direct step task run {}", item.task_run_id),
                format!(
                    "it names the invocation {}, which is neither inline (2) nor database (3)",
                    item.invocation
                ),
            )
            .into());
        }
        let retry_delay_us = item
            .retry
            .map(|r| i64::try_from(r.delay.as_micros()).unwrap_or(i64::MAX));
        let (exit_kind, exit_value) = match item.exit_facts {
            Some(f) => (Some(f.kind.to_db_code()), f.value),
            None => (None, None),
        };
        Ok(Self {
            task_run_ids: [item.task_run_id],
            retention_class_ids: [item.retention_class_id],
            ended_bys: [item.ended_by.to_db_code()],
            outcomes: [item.outcome.to_db_code()],
            worker_ids: [Some(item.worker_id)],
            claim_generations: [Some(item.claim_generation)],
            attempts: [Some(item.attempt)],
            ended_hows: [Some(item.ended_how.to_db_code())],
            exit_kinds: [exit_kind],
            exit_values: [exit_value],
            error_codes: [item.error_code.as_deref()],
            error_messages: [item.error_message.as_deref().map(stored_error_message)],
            results: [None],
            error_datas: [item.error_data.as_deref()],
            retries: [item.retry.is_some()],
            retry_delay_us: [retry_delay_us],
            retry_route_ids: [None],
            next_suspect_counts: [None],
            key_digests: [None],
            lookup_key_digests: [false],
            direct_invocations: [Some(item.invocation)],
            direct_claimed_ats: [Some(item.claimed_at)],
            direct_began_ats: [Some(item.began_at)],
            direct_task_name_ids: [Some(item.task_name_id)],
            direct_workflow_run_ids: [Some(item.workflow_run_id)],
            run_locked_at: item.time.run_locked_at(),
        })
    }

    /// Borrows each 1-element stack array as a slice so [`BoundStatement`] binds
    /// `SizedValue` without any `Vec` heap allocation. Pure.
    fn slices(&self) -> DirectEndSlices<'_, 'a> {
        DirectEndSlices {
            task_run_ids: &self.task_run_ids,
            retention_class_ids: &self.retention_class_ids,
            ended_bys: &self.ended_bys,
            outcomes: &self.outcomes,
            worker_ids: &self.worker_ids,
            claim_generations: &self.claim_generations,
            attempts: &self.attempts,
            ended_hows: &self.ended_hows,
            exit_kinds: &self.exit_kinds,
            exit_values: &self.exit_values,
            error_codes: &self.error_codes,
            error_messages: &self.error_messages,
            results: &self.results,
            error_datas: &self.error_datas,
            retries: &self.retries,
            retry_delay_us: &self.retry_delay_us,
            retry_route_ids: &self.retry_route_ids,
            next_suspect_counts: &self.next_suspect_counts,
            key_digests: &self.key_digests,
            lookup_key_digests: &self.lookup_key_digests,
            direct_invocations: &self.direct_invocations,
            direct_claimed_ats: &self.direct_claimed_ats,
            direct_began_ats: &self.direct_began_ats,
            direct_task_name_ids: &self.direct_task_name_ids,
            direct_workflow_run_ids: &self.direct_workflow_run_ids,
            run_locked_at: &self.run_locked_at,
        }
    }
}

/// Borrowed slice view of [`DirectEndColumns`] for zero-allocation binding.
struct DirectEndSlices<'c, 'a> {
    task_run_ids: &'c [Uuid],
    retention_class_ids: &'c [i16],
    ended_bys: &'c [i16],
    outcomes: &'c [i16],
    worker_ids: &'c [Option<i32>],
    claim_generations: &'c [Option<i64>],
    attempts: &'c [Option<i16>],
    ended_hows: &'c [Option<i16>],
    exit_kinds: &'c [Option<i16>],
    exit_values: &'c [Option<i32>],
    error_codes: &'c [Option<&'a str>],
    error_messages: &'c [Option<String>],
    results: &'c [Option<&'a [u8]>],
    error_datas: &'c [Option<&'a [u8]>],
    retries: &'c [bool],
    retry_delay_us: &'c [Option<i64>],
    retry_route_ids: &'c [Option<i32>],
    next_suspect_counts: &'c [Option<i16>],
    key_digests: &'c [Option<Uuid>],
    lookup_key_digests: &'c [bool],
    direct_invocations: &'c [Option<i16>],
    direct_claimed_ats: &'c [Option<DateTime<Utc>>],
    direct_began_ats: &'c [Option<DateTime<Utc>>],
    direct_task_name_ids: &'c [Option<i32>],
    direct_workflow_run_ids: &'c [Option<Uuid>],
    run_locked_at: &'c Option<DateTime<Utc>>,
}

impl DirectEndSlices<'_, '_> {
    /// The call of the end function with these columns. Pure.
    fn statement(&self) -> BoundStatement<'_> {
        CALL_END_DIRECT_STEP_TASK_BATCH
            .bind()
            .value(&self.task_run_ids)
            .value(&self.retention_class_ids)
            .value(&self.ended_bys)
            .value(&self.outcomes)
            .value(&self.worker_ids)
            .value(&self.claim_generations)
            .value(&self.attempts)
            .value(&self.ended_hows)
            .value(&self.exit_kinds)
            .value(&self.exit_values)
            .value(&self.error_codes)
            .value(&self.error_messages)
            .value(&self.results)
            .value(&self.error_datas)
            .value(&self.retries)
            .value(&self.retry_delay_us)
            .value(&self.retry_route_ids)
            .value(&self.next_suspect_counts)
            .value(&self.key_digests)
            .value(&self.lookup_key_digests)
            .value(&self.direct_invocations)
            .value(&self.direct_claimed_ats)
            .value(&self.direct_began_ats)
            .value(&self.direct_task_name_ids)
            .value(&self.direct_workflow_run_ids)
            .value(self.run_locked_at)
            .finish()
    }
}

/// Records an inline (`invocation = 2`) or database (`invocation = 3`) step
/// attempt end or superseded attempt via `perennial_end_task_run_batch` inside
/// an existing caller/wake-up transaction.
pub(crate) async fn end_direct_step_task_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &DirectStepTaskEnd,
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let columns = DirectEndColumns::of(item)?;
    let slices = columns.slices();
    let rows = query_in(tx, log, &slices.statement(), deadline).await?;
    direct_end_outcome(item.task_run_id, &rows)
}

/// The writes that one statement does together with the end of a direct step
/// attempt ([`end_direct_step_task_with_writes_in_tx`]).
pub(crate) struct WritesWithTheEnd<'a> {
    /// The name of the whole statement in errors and logs.
    pub(crate) statement: &'static str,
    /// The writes as common table expressions, with a comma between two of
    /// them. Each write runs whatever the end function answered, so each one
    /// reads the row of `ended` and compares its `write_status`. `ended` has the
    /// columns `task_run_id`, `write_status`, `ended_at`, `next_attempt` and
    /// `retry_due_at`. The writes change no row that the end function writes.
    pub(crate) sql: &'a str,
    /// The types of the parameters of the writes, from `$27` on: the call of
    /// the end function has the 26 parameters before them.
    pub(crate) parameter_types: &'a [ParameterType],
    /// One value for each of `parameter_types`.
    pub(crate) values: &'a [&'a dyn SizedValue],
}

/// As [`end_direct_step_task_in_tx`], with the writes `writes` in the same
/// statement. The text of the writes names a leaf, so the connection holds the
/// statement prepared.
///
/// The end function runs once: its answer is a materialized part of the
/// statement, and the writes and the answer to the caller read that part.
///
/// Errors: as [`end_direct_step_task_in_tx`]; a failed write. Nothing of the
/// statement is written then.
pub(crate) async fn end_direct_step_task_with_writes_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &DirectStepTaskEnd,
    writes: &WritesWithTheEnd<'_>,
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let columns = DirectEndColumns::of(item)?;
    let slices = columns.slices();
    let end = slices.statement();
    let sql = format!(
        "WITH ended AS MATERIALIZED ( {call} ), {writes} \
         SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at FROM ended",
        call = end.statement().sql(),
        writes = writes.sql,
    );
    let parameter_types = [end.statement().parameter_types(), writes.parameter_types].concat();
    let values = [end.values(), writes.values].concat();
    let rows = query_leaf_in(
        tx,
        log,
        writes.statement,
        &sql,
        &parameter_types,
        &values,
        deadline,
    )
    .await?;
    direct_end_outcome(item.task_run_id, &rows)
}

/// As [`end_direct_step_task_with_writes_in_tx`], sent as an unnamed statement
/// so a rare fallback path (such as lost-reply classification) does not hold a
/// second prepared leaf plan on the connection.
pub(crate) async fn end_direct_step_task_with_writes_unnamed_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &DirectStepTaskEnd,
    statement: &'static str,
    (writes_sql, write_types, write_values): (&str, &[ParameterType], &[&dyn SizedValue]),
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let columns = DirectEndColumns::of(item)?;
    let slices = columns.slices();
    let end = slices.statement();
    let sql = format!(
        "WITH ended AS MATERIALIZED ( {call} ), {writes_sql} \
         SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at FROM ended",
        call = end.statement().sql(),
    );
    let parameter_types = [end.statement().parameter_types(), write_types].concat();
    let values = [end.values(), write_values].concat();
    let rows = crate::broker::core_rows::query_unnamed_in(
        tx,
        log,
        statement,
        &sql,
        &parameter_types,
        &values,
        deadline,
    )
    .await?;
    direct_end_outcome(item.task_run_id, &rows)
}

/// Decodes a row returned directly by `SELECT * FROM perennial_end_task_run(...)`.
pub(crate) fn attempt_end_of_row(
    row: &tokio_postgres::Row,
) -> Result<AttemptEndOutcome, AttemptEndDecodeError> {
    let write_status: String = row
        .try_get("write_status")
        .map_err(|e| AttemptEndDecodeError(format!("column write_status: {e}")))?;
    let ended_at: Option<DateTime<Utc>> = row
        .try_get("ended_at")
        .map_err(|e| AttemptEndDecodeError(format!("column ended_at: {e}")))?;
    let next_attempt: Option<i16> = row
        .try_get("next_attempt")
        .map_err(|e| AttemptEndDecodeError(format!("column next_attempt: {e}")))?;
    let retry_due_at: Option<DateTime<Utc>> = row
        .try_get("retry_due_at")
        .map_err(|e| AttemptEndDecodeError(format!("column retry_due_at: {e}")))?;
    AttemptEndOutcome::from_raw(&write_status, ended_at, next_attempt, retry_due_at)
}

/// The outcome of the end of the direct step task run `task_run_id` from the
/// rows that the end function answered. Pure.
///
/// Errors: no row, or a row that does not decode.
fn direct_end_outcome(
    task_run_id: Uuid,
    rows: &[tokio_postgres::Row],
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
    let row = rows.first().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the end of the direct step task run {task_run_id}"),
            "perennial_end_task_run_batch answered no row",
        )
    })?;
    let decoded = attempt_end_of_row(row).map_err(|source| TerminalizationError::Decode {
        task_run_id,
        source,
    })?;

    Ok(match decoded {
        AttemptEndOutcome::Applied {
            ended_at,
            next_attempt,
            retry_due_at,
        } => EndTaskRunItemOutcome::Applied {
            ended_at,
            next_attempt,
            retry_due_at,
            converted_to_result_too_large: false,
        },
        AttemptEndOutcome::AlreadyApplied {
            ended_at,
            next_attempt,
            retry_due_at,
        } => EndTaskRunItemOutcome::AlreadyApplied {
            ended_at,
            next_attempt,
            retry_due_at,
        },
        AttemptEndOutcome::LostClaim { ended_at } => EndTaskRunItemOutcome::LostClaim { ended_at },
        AttemptEndOutcome::SourceStateConflict { ended_at } => {
            EndTaskRunItemOutcome::SourceStateConflict { ended_at }
        }
        AttemptEndOutcome::TaskAbsent => EndTaskRunItemOutcome::TaskAbsent,
    })
}

#[cfg(test)]
mod tests {
    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendItem,
    };
    use crate::history::identity::uuid7::mint_task_id;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_db::db::IsolationLevel;
    use perennial_core_model::catalog::ChildProcessExitKind;
    use perennial_core_model::core::task::{DeadlineScope, SendOnce};
    use perennial_core_model::core::value_codec::decode_stored_bytes;

    /// Rounds of a free race between two ends of one attempt.
    const RACE_ROUNDS: u32 = 10;

    struct XorCodec(u8);

    impl ValueCodec for XorCodec {
        fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.0).collect()
        }

        fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            Some(data.iter().map(|b| b ^ self.0).collect())
        }
    }

    pub(super) async fn seed_error_codes(fx: &TaskSendFixture) {
        let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
        codes.push("TASK_CANCELLED");
        codes.push("CANCELLED_BY_RUN");
        codes.push("CUSTOM_TRANSIENT");
        for (idx, code) in codes.iter().enumerate() {
            let id = 2000 + idx as i32;
            sql::query(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(id)
            .bind(*code)
            .execute(&fx.pool)
            .await
            .unwrap();
        }
    }

    pub(super) async fn send_and_begin(
        fx: &TaskSendFixture,
        tag: &str,
        max_attempts: i16,
        deadline: Option<DateTime<Utc>>,
        once: Option<SendOnce>,
    ) -> AttemptFence {
        send_and_begin_in_class(fx, fx.period_14d_class, tag, max_attempts, deadline, once).await
    }

    pub(super) async fn send_and_begin_in_class(
        fx: &TaskSendFixture,
        retention_class_id: i16,
        tag: &str,
        max_attempts: i16,
        deadline: Option<DateTime<Utc>>,
        once: Option<SendOnce>,
    ) -> AttemptFence {
        let cfg = PrepareSendConfig::default();
        let mut item = TaskSendItem::new("plain_task", retention_class_id, tag.as_bytes().to_vec());
        item.max_attempts = max_attempts;
        item.deadline = deadline.map(|instant| TaskSendDeadline::At {
            instant,
            scope: DeadlineScope::BeforeEveryAttempt,
        });
        item.once = once;
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let task_run_id = match ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        begin_sent(fx, task_run_id).await
    }

    /// Begins the first attempt of a task run that no worker claimed.
    pub(super) async fn begin_sent(fx: &TaskSendFixture, task_run_id: Uuid) -> AttemptFence {
        let gen: i64 = sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 AND state = 1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        AttemptFence::new(task_run_id, gen, fx.ids.worker_id, 1).unwrap()
    }

    #[tokio::test]
    async fn mixed_64_item_end_batch_commits_and_reconciles_lost_reply() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let codec = XorCodec(0x5A);

        let queue_id = fx.ids.queues["default"];
        let isolated_route_id: i32 = sql::query_scalar(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE queue_id = $1 AND execution_mode = 1",
        )
        .bind(queue_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        // 60 regular runs + 2 Once.forever + 2 Once(timed 60s) = 64 items.
        let mut fences = Vec::with_capacity(END_BATCH_MAXIMUM);
        for i in 0..60 {
            fences.push(send_and_begin(&fx, &format!("run-{i}"), 3, None, None).await);
        }
        for i in 0..2 {
            let once =
                SendOnce::forever(format!("once-forever-{i}-{}", mint_task_id().unwrap())).unwrap();
            fences.push(send_and_begin(&fx, "once-forever", 1, None, Some(once)).await);
        }
        for i in 0..2 {
            let once =
                SendOnce::new(format!("once-timed-{i}-{}", mint_task_id().unwrap()), 60).unwrap();
            fences.push(send_and_begin(&fx, "once-timed", 1, None, Some(once)).await);
        }
        assert_eq!(fences.len(), END_BATCH_MAXIMUM);

        // Mark item 30 as stop-requested (state = 5) so state-5 cancel override triggers.
        let state5_id = fences[30].task_run_id;
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 5, stop_cause = 3, \
                 stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
             WHERE task_run_id = $1",
        )
        .bind(state5_id)
        .execute(&fx.pool)
        .await
        .unwrap();

        let mut items = Vec::with_capacity(END_BATCH_MAXIMUM);
        for (i, fence) in fences.iter().copied().enumerate() {
            let item = if i < 20 {
                EndTaskRunItem::worker_completed(
                    fence,
                    fx.period_14d_class,
                    Some(format!("ok-{i}").into_bytes()),
                )
            } else if i < 30 {
                EndTaskRunItem::worker_failed(
                    fence,
                    fx.period_14d_class,
                    SeatEndCode::LostWithSharedChildProcess,
                    Some(ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap()),
                    BuiltInCode::AttemptLostWithSharedChildProcess.as_str(),
                    Some(format!("retry-{i}")),
                    Some(b"{\"detail\":1}".to_vec()),
                    Some(EndTaskRunRetry {
                        delay: Duration::from_secs(2),
                        retry_route_id: Some(isolated_route_id),
                        next_suspect_count: Some(1),
                    }),
                )
            } else if i == 30 {
                // Worker reports Completed, but state = 5 overrides to Cancelled!
                EndTaskRunItem::worker_completed(
                    fence,
                    fx.period_14d_class,
                    Some(b"ignored-result".to_vec()),
                )
            } else if i < 60 {
                EndTaskRunItem::worker_failed(
                    fence,
                    fx.period_14d_class,
                    SeatEndCode::BodyEnded,
                    None,
                    "CUSTOM_TRANSIENT",
                    Some(format!("terminal-fail-{i}")),
                    Some(b"{\"k\":\"v\"}".to_vec()),
                    None,
                )
            } else {
                EndTaskRunItem::worker_completed(
                    fence,
                    fx.period_14d_class,
                    Some(b"once-done".to_vec()),
                )
            };
            items.push(item);
        }

        let batch = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            Some(&codec),
            &items,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("64-item end batch commits");

        assert_eq!(batch.results.len(), 64);
        assert!(batch.emitted_notices);
        assert!(!batch.waited_for_replication);

        for (i, (id, outcome)) in batch.results.iter().enumerate() {
            assert_eq!(*id, fences[i].task_run_id);
            if (20..30).contains(&i) {
                assert!(
                    matches!(
                        outcome,
                        EndTaskRunItemOutcome::Applied {
                            next_attempt: Some(2),
                            retry_due_at: Some(_),
                            ..
                        }
                    ),
                    "item {i} should retry to attempt 2, got {outcome:?}"
                );
            } else {
                assert!(
                    matches!(
                        outcome,
                        EndTaskRunItemOutcome::Applied {
                            next_attempt: None,
                            retry_due_at: None,
                            ..
                        }
                    ),
                    "item {i} should end terminally, got {outcome:?}"
                );
            }
        }

        // Verify item 0 result decoded through XorCodec matches plaintext.
        let stored_res: Vec<u8> = sql::query_scalar(
            "SELECT result FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1 AND retention_class_id = $2",
        )
        .bind(fences[0].task_run_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let decoded = decode_stored_bytes(
            Some(&codec),
            &stored_res,
            &CodecContext::new(
                CodecRole::Output,
                CodecRoot::task_run(fences[0].task_run_id),
            ),
        )
        .unwrap();
        assert_eq!(decoded, b"ok-0".to_vec());

        // Verify item 20 moved onto ISOLATED route with suspect_count = 1.
        let (state, attempt, route_id, suspect_count): (i16, i16, i32, i16) = sql::query_as(
            "SELECT state, attempt, route_id, suspect_count \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(fences[20].task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(
            (state, attempt, route_id, suspect_count),
            (1, 2, isolated_route_id, 1)
        );

        // Verify item 30 (state = 5) was overridden to Cancelled with NULL result.
        let (outcome_code, ended_by_code, err_code, res_opt): (i16, i16, String, Option<Vec<u8>>) =
            sql::query_as(
                "SELECT e.outcome, e.ended_by, c.code, e.result \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
            )
            .bind(state5_id)
            .bind(fx.period_14d_class)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        assert_eq!(outcome_code, RunEndKind::Cancelled.to_db_code());
        assert_eq!(ended_by_code, AttemptEndedBy::TaskRunCancel.to_db_code());
        assert_eq!(err_code, "TASK_CANCELLED");
        assert!(res_opt.is_none());

        // Verify Once.forever keys have expires_at = 'infinity' and Once(timed) have finite expires_at.
        let forever_inf: bool = sql::query_scalar(
            "SELECT expires_at = 'infinity'::timestamptz AND state = 2 AND end_kind = 1 \
             FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
        )
        .bind(fences[60].task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(forever_inf, "Once.forever must set expires_at = 'infinity'");

        let timed_finite: bool = sql::query_scalar(
            "SELECT expires_at < 'infinity'::timestamptz AND state = 2 AND end_kind = 1 \
             FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
        )
        .bind(fences[62].task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(timed_finite, "Once(60s) must set finite expires_at");

        // Re-submit exact same 64-item batch (lost-reply reconciliation):
        let replay = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            Some(&codec),
            &items,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("lost-reply replay succeeds");
        assert!(replay.waited_for_replication);
        assert!(!replay.emitted_notices);
        for (i, (_, outcome)) in replay.results.iter().enumerate() {
            assert!(
                matches!(outcome, EndTaskRunItemOutcome::AlreadyApplied { .. }),
                "replay item {i} must be AlreadyApplied, got {outcome:?}"
            );
        }
    }

    /// The options of a declared limit carry that limit, and keep the
    /// pool class of the default.
    #[test]
    fn options_of_a_declared_limit_carry_the_limit() {
        let options = EndBatchOptions::of_declared_limit(65_536);
        assert_eq!(options.stored_value_limit, 65_536);
        assert_eq!(options.effective_stored_value_limit(), 65_536);
        assert_eq!(
            options.checkout_class,
            EndBatchOptions::default().checkout_class
        );
    }

    /// A worker that declares 1 KiB ends a run in a cluster that registered
    /// `registered` bytes. The JSON text of the result has `text` bytes, and the
    /// stored value has one byte more. The answer: whether the result is stored.
    async fn result_is_stored(
        fx: &TaskSendFixture,
        name: &str,
        registered: i64,
        text: usize,
    ) -> bool {
        sql::query("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = $1")
            .bind(registered)
            .execute(&fx.pool)
            .await
            .expect("the settings row is written");
        let fence = send_and_begin(fx, name, 1, None, None).await;
        let result = Some(vec![b'1'; text]);
        let items = [EndTaskRunItem::worker_completed(
            fence,
            fx.period_14d_class,
            result,
        )];
        let options = EndBatchOptions::of_declared_limit(1_024);
        let ended = end_task_run_batch(&fx.core, StatementLog::Off, None, &items, options, None)
            .await
            .expect("the batch ends");
        match ended.results.as_slice() {
            [(
                _,
                EndTaskRunItemOutcome::Applied {
                    converted_to_result_too_large,
                    ..
                },
            )] => !converted_to_result_too_large,
            other => panic!("the end is applied: {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_registered_limit_judges_a_result_above_the_limit_that_the_worker_declares() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        assert!(result_is_stored(&fx, "raised", 4_096, 4_095).await);
        assert!(!result_is_stored(&fx, "over-raised", 4_096, 4_096).await);
        assert!(result_is_stored(&fx, "same", 1_024, 1_023).await);
        assert!(!result_is_stored(&fx, "over-same", 1_024, 1_024).await);
    }

    #[tokio::test]
    async fn an_oversized_result_and_oversized_error_data_end_result_too_large_and_are_not_retried()
    {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let f0 = send_and_begin(&fx, "big-res", 1, None, None).await;
        let f1 = send_and_begin(&fx, "big-err", 3, None, None).await;

        let items = vec![
            EndTaskRunItem::worker_completed(f0, fx.period_14d_class, Some(vec![b'A'; 512])),
            EndTaskRunItem::worker_failed(
                f1,
                fx.period_14d_class,
                SeatEndCode::BodyEnded,
                None,
                "CUSTOM_TRANSIENT",
                Some("the import failed".to_owned()),
                Some(vec![b'B'; 512]),
                Some(EndTaskRunRetry {
                    delay: Duration::ZERO,
                    retry_route_id: None,
                    next_suspect_count: None,
                }),
            ),
        ];

        let opts = EndBatchOptions {
            stored_value_limit: 128,
            ..EndBatchOptions::default()
        };
        let batch = end_task_run_batch(&fx.core, StatementLog::Off, None, &items, opts, None)
            .await
            .expect("batch succeeds despite oversized payloads");

        for (_, outcome) in &batch.results {
            assert!(
                matches!(
                    outcome,
                    EndTaskRunItemOutcome::Applied {
                        converted_to_result_too_large: true,
                        next_attempt: None,
                        ..
                    }
                ),
                "{outcome:?}"
            );
        }
        for (fence, words) in [
            (f0, "task output (513 bytes)"),
            (f1, "the data of the error CUSTOM_TRANSIENT (513 bytes)"),
        ] {
            let (outcome, code, message, has_value): (i16, String, String, bool) = sql::query_as(
                "SELECT e.outcome, c.code, e.error_message, \
                        e.result IS NOT NULL OR e.error_data IS NOT NULL \
                 FROM perennial.perennial_task_run_ends e \
                 JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
                 WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
            )
            .bind(fence.task_run_id)
            .bind(fx.period_14d_class)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
            assert_eq!(
                (outcome, code.as_str(), has_value),
                (RunEndKind::Failed.to_db_code(), "RESULT_TOO_LARGE", false)
            );
            assert!(message.contains(words), "{message}");
        }
    }

    #[tokio::test]
    async fn a_message_above_its_bound_is_stored_cut_to_the_bound() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "long-message", 1, None, None).await;
        let item = EndTaskRunItem::worker_failed(
            fence,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "CUSTOM_TRANSIENT",
            Some("x".repeat(ERROR_MESSAGE_MAXIMUM + 50)),
            None,
            None,
        );
        let _ended = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the end");
        let bytes: i32 = sql::query_scalar(
            "SELECT octet_length(error_message) FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1",
        )
        .bind(fence.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(bytes, ERROR_MESSAGE_MAXIMUM as i32);
    }

    /// Every code that a task end can carry is registered by a worker
    /// registration, so an attempt that ends failed with any of them is ended,
    /// not refused with "error code is not registered". The codes come from
    /// the code enums themselves, not from `engine_written_error_codes`, so a
    /// family that the registration leaves out fails here.
    #[tokio::test]
    async fn a_failed_end_with_each_engine_written_code_ends_the_attempt() {
        use perennial_core_model::catalog::CodeEnum;
        use perennial_core_model::core::task::error::{ContractCode, OperationalCode, OutcomeCode};
        let fx = TaskSendFixture::new().await;
        let codes: Vec<&'static str> = BuiltInCode::ALL
            .iter()
            .map(|code| code.as_str())
            .chain(OperationalCode::ALL.iter().map(|code| code.wire_value()))
            .chain(ContractCode::ALL.iter().map(|code| code.wire_value()))
            .chain(OutcomeCode::ALL.iter().map(|code| code.wire_value()))
            .collect();
        for (index, code) in codes.iter().enumerate() {
            let fence = send_and_begin(&fx, &format!("engine-code-{index}"), 1, None, None).await;
            let item = EndTaskRunItem::worker_failed(
                fence,
                fx.period_14d_class,
                SeatEndCode::BodyEnded,
                None,
                *code,
                Some(format!("end with {code}")),
                None,
                None,
            );
            let outcome = end_task_run(
                &fx.core,
                StatementLog::Off,
                None,
                &item,
                EndBatchOptions::default(),
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("the end with {code} is refused: {error}"));
            assert!(
                matches!(outcome, EndTaskRunItemOutcome::Applied { .. }),
                "{code}: {outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn retry_past_deadline_ends_terminally_instead_of_requeuing() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let soon_deadline = Utc::now() + ChronoDuration::seconds(5);
        let fence = send_and_begin(&fx, "retry-dl", 3, Some(soon_deadline), None).await;

        let item = EndTaskRunItem::worker_failed(
            fence,
            fx.period_14d_class,
            SeatEndCode::BodyEnded,
            None,
            "CUSTOM_TRANSIENT",
            Some("retry would miss deadline".to_owned()),
            None,
            Some(EndTaskRunRetry {
                delay: Duration::from_secs(60),
                retry_route_id: None,
                next_suspect_count: None,
            }),
        );

        let outcome = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end task run");

        assert!(matches!(
            outcome,
            EndTaskRunItemOutcome::Applied {
                next_attempt: None,
                retry_due_at: None,
                ..
            }
        ));
    }

    /// Drops every leaf of the end table that belongs to retention class
    /// `retention_class_id`, so an end of that class finds no leaf.
    pub(super) async fn drop_end_leaves_of_class(fx: &TaskSendFixture, retention_class_id: i16) {
        let exact = format!("perennial_task_run_ends_c{retention_class_id}");
        let pattern = format!("perennial\\_task\\_run\\_ends\\_c{retention_class_id}\\_%");
        let leaves: Vec<String> = sql::query_scalar(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'perennial' AND c.relkind = 'r' \
               AND (c.relname = $1 OR c.relname LIKE $2)",
        )
        .bind(exact)
        .bind(pattern)
        .fetch_all(&fx.pool)
        .await
        .unwrap();
        assert!(!leaves.is_empty(), "class {retention_class_id} has leaves");
        for leaf in leaves {
            sql::raw_sql(&format!("DROP TABLE perennial.{leaf}"))
                .execute(&fx.pool)
                .await
                .unwrap();
        }
    }

    async fn live_state_of(fx: &TaskSendFixture, task_run_id: Uuid) -> Option<i16> {
        sql::query_scalar(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_optional(&fx.pool)
        .await
        .unwrap()
    }

    async fn end_rows_of(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
        sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    }

    /// An item whose retention leaf is missing in a window covered by
    /// maintenance answers `LeafNotMade` alone: the siblings of its batch
    /// commit, and its own live entry stays untouched (still begun, no end
    /// row, no attempt moved), so the end can be sent again once maintenance
    /// creates the leaf.
    #[tokio::test]
    async fn an_item_with_a_missing_retention_leaf_answers_missing_leaf_while_its_siblings_commit()
    {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let good_a = send_and_begin(&fx, "good-a", 1, None, None).await;
        let bad = send_and_begin_in_class(&fx, fx.period_30d_class, "bad", 1, None, None).await;
        let good_b = send_and_begin(&fx, "good-b", 1, None, None).await;
        drop_end_leaves_of_class(&fx, fx.period_30d_class).await;
        let items = [
            EndTaskRunItem::worker_completed(good_a, fx.period_14d_class, None),
            EndTaskRunItem::worker_completed(bad, fx.period_30d_class, None),
            EndTaskRunItem::worker_completed(good_b, fx.period_14d_class, None),
        ];

        let batch = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            None,
            &items,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the batch commits what it can");

        let outcomes: Vec<&EndTaskRunItemOutcome> =
            batch.results.iter().map(|(_, outcome)| outcome).collect();
        assert!(
            matches!(outcomes[0], EndTaskRunItemOutcome::Applied { .. }),
            "{:?}",
            outcomes[0]
        );
        assert!(
            matches!(
                outcomes[1],
                EndTaskRunItemOutcome::LeafNotMade { leaf_name }
                    if leaf_name.starts_with("perennial_task_run_ends_c")
            ),
            "{:?}",
            outcomes[1]
        );
        assert!(
            matches!(outcomes[2], EndTaskRunItemOutcome::Applied { .. }),
            "{:?}",
            outcomes[2]
        );
        assert_eq!(live_state_of(&fx, bad.task_run_id).await, Some(3));
        assert_eq!(end_rows_of(&fx, bad.task_run_id).await, 0);
        assert_eq!(live_state_of(&fx, good_a.task_run_id).await, None);
        assert_eq!(live_state_of(&fx, good_b.task_run_id).await, None);
        assert_eq!(end_rows_of(&fx, good_a.task_run_id).await, 1);
        assert_eq!(end_rows_of(&fx, good_b.task_run_id).await, 1);
    }

    /// An item whose retention leaf is gone from an uncovered window answers
    /// `LeafGone` alone while its siblings commit and its live entry stays
    /// untouched. Covers every range state and window boundary that
    /// maintenance distinguishes: covered (`Open`, `Pinned`, `Closed` without
    /// purge, no range row in today's window, and `Forever` class) answers
    /// `LeafNotMade`; uncovered (`Closed` with purge, `Detaching`, `Dropped`,
    /// and any window with `upper_date <= today`) answers `LeafGone`.
    #[tokio::test]
    async fn an_item_with_an_uncovered_missing_leaf_answers_leaf_gone_while_its_siblings_commit() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let good = send_and_begin(&fx, "good-sibling", 1, None, None).await;
        let gone = send_and_begin_in_class(&fx, fx.period_30d_class, "gone", 1, None, None).await;
        let forever =
            send_and_begin_in_class(&fx, fx.forever_class, "forever-missing", 1, None, None).await;
        drop_end_leaves_of_class(&fx, fx.period_30d_class).await;
        drop_end_leaves_of_class(&fx, fx.forever_class).await;

        let range_id: i32 = sql::query_scalar(
            "SELECT range_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
        )
        .bind(fx.period_30d_class)
        .bind(gone.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("range row exists");

        // Forever class missing leaf is always covered -> LeafNotMade.
        let forever_out = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &EndTaskRunItem::worker_completed(forever, fx.forever_class, None),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("forever batch");
        assert!(
            matches!(forever_out, EndTaskRunItemOutcome::LeafNotMade { .. }),
            "{forever_out:?}"
        );

        let end_gone = || EndTaskRunItem::worker_completed(gone, fx.period_30d_class, None);
        // Today's window across every range state.
        for (sql_update, expect_gone) in [
            (
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 5, closed_at = NULL, purged_at = perennial.perennial_now(), dropped_at = NULL \
                 WHERE range_id = $1",
                false,
            ),
            (
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 2, closed_at = perennial.perennial_now(), purged_at = NULL, dropped_at = NULL \
                 WHERE range_id = $1",
                false,
            ),
            (
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 2, closed_at = perennial.perennial_now(), purged_at = perennial.perennial_now(), dropped_at = NULL \
                 WHERE range_id = $1",
                true,
            ),
            (
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 3, closed_at = perennial.perennial_now(), purged_at = NULL, dropped_at = NULL \
                 WHERE range_id = $1",
                true,
            ),
            (
                "UPDATE perennial.perennial_partition_ranges \
                 SET state = 4, closed_at = perennial.perennial_now(), purged_at = NULL, dropped_at = perennial.perennial_now() \
                 WHERE range_id = $1",
                true,
            ),
        ] {
            sql::query(sql_update)
                .bind(range_id)
                .execute(&fx.pool)
                .await
                .expect("update range state");
            let out = end_task_run(
                &fx.core,
                StatementLog::Off,
                None,
                &end_gone(),
                EndBatchOptions::default(),
                None,
            )
            .await
            .expect("single item end");
            assert_eq!(
                matches!(out, EndTaskRunItemOutcome::LeafGone { .. }),
                expect_gone,
                "update={sql_update} out={out:?}"
            );
            assert_eq!(
                matches!(out, EndTaskRunItemOutcome::LeafNotMade { .. }),
                !expect_gone,
                "update={sql_update} out={out:?}"
            );
        }

        // Delete range row in today's window -> covered (LeafNotMade); advance clock past upper_date -> LeafGone.
        sql::query("DELETE FROM perennial.perennial_partition_ranges WHERE range_id = $1")
            .bind(range_id)
            .execute(&fx.pool)
            .await
            .expect("delete range row");
        let before_advance = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &end_gone(),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end before advance");
        assert!(
            matches!(before_advance, EndTaskRunItemOutcome::LeafNotMade { .. }),
            "{before_advance:?}"
        );

        let _now = fx.advance_clock(Duration::from_secs(3 * 86_400)).await;
        let items = [
            EndTaskRunItem::worker_completed(good, fx.period_14d_class, None),
            end_gone(),
        ];
        let batch = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            None,
            &items,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("sibling commits while uncovered item answers LeafGone");
        assert!(
            matches!(batch.results[0].1, EndTaskRunItemOutcome::Applied { .. }),
            "{:?}",
            batch.results[0]
        );
        assert!(
            matches!(
                &batch.results[1].1,
                EndTaskRunItemOutcome::LeafGone { leaf_name }
                    if leaf_name.starts_with("perennial_task_run_ends_c")
            ),
            "{:?}",
            batch.results[1]
        );
        assert_eq!(live_state_of(&fx, good.task_run_id).await, None);
        assert_eq!(end_rows_of(&fx, good.task_run_id).await, 1);
        assert_eq!(live_state_of(&fx, gone.task_run_id).await, Some(3));
        assert_eq!(end_rows_of(&fx, gone.task_run_id).await, 0);
    }

    /// Whether some backend of this database waits for a lock.
    async fn a_backend_waits_for_a_lock(client: &tokio_postgres::Client) -> bool {
        for _ in 0..400 {
            let waiting: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0)",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if waiting {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        false
    }

    /// Whether the row of `task_run_id` is free: a `FOR UPDATE NOWAIT` of it
    /// on `client` is not refused by a lock.
    async fn the_row_is_free(client: &tokio_postgres::Client, task_run_id: Uuid) -> bool {
        client.batch_execute("BEGIN").await.unwrap();
        let taken = client
            .query(
                "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 \
                 FOR UPDATE NOWAIT",
                &[&task_run_id],
            )
            .await;
        client.batch_execute("ROLLBACK").await.unwrap();
        match taken {
            Ok(_) => true,
            Err(error) => {
                assert_eq!(
                    error.code(),
                    Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE),
                    "{error}"
                );
                false
            }
        }
    }

    /// A batch locks its rows in ascending task run id order, whatever its
    /// input order: given high, middle, low, with the middle row held
    /// elsewhere, the statement holds the low row, waits for the middle one
    /// and has not reached the high one. Once the lock is free every row
    /// ends, answered in input order.
    #[tokio::test]
    async fn an_end_batch_locks_its_rows_in_ascending_task_run_id_order() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let mut fences = Vec::new();
        for tag in ["a", "b", "c"] {
            fences.push(send_and_begin(&fx, tag, 1, None, None).await);
        }
        fences.sort_by_key(|fence| fence.task_run_id);
        let (low, middle, high) = (fences[0], fences[1], fences[2]);
        let holder = crate::test_support::connect(fx.pool.url()).await;
        let observer = crate::test_support::connect(fx.pool.url()).await;
        holder.batch_execute("BEGIN").await.unwrap();
        holder
            .query(
                "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
                &[&middle.task_run_id],
            )
            .await
            .unwrap();
        let items: Vec<EndTaskRunItem> = [high, middle, low]
            .into_iter()
            .map(|fence| EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None))
            .collect();

        let ending = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            None,
            &items,
            EndBatchOptions::default(),
            None,
        );
        let watching = async {
            assert!(
                a_backend_waits_for_a_lock(&observer).await,
                "the batch waits for the held row"
            );
            let low_is_free = the_row_is_free(&observer, low.task_run_id).await;
            let high_is_free = the_row_is_free(&observer, high.task_run_id).await;
            holder.batch_execute("COMMIT").await.unwrap();
            (low_is_free, high_is_free)
        };
        let (ended, (low_is_free, high_is_free)) = tokio::join!(ending, watching);

        assert!(
            !low_is_free,
            "the batch holds the lowest row while it waits"
        );
        assert!(high_is_free, "the batch has not reached the highest row");
        let ended = ended.expect("the batch ends once the lock is free");
        let ids: Vec<Uuid> = ended.results.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, [high.task_run_id, middle.task_run_id, low.task_run_id]);
        assert!(ended
            .results
            .iter()
            .all(|(_, outcome)| matches!(outcome, EndTaskRunItemOutcome::Applied { .. })));
    }

    /// A fault on any relation that an end writes rolls the whole end back:
    /// the attempt stays begun, no end row, no owed notice and no feed
    /// event of it exists, and the same end applies once the fault clears.
    #[tokio::test]
    async fn a_fault_on_any_relation_of_an_end_rolls_the_whole_end_back() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "faulted", 1, None, None).await;
        sql::raw_sql(
            "CREATE FUNCTION public.fault_probe() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'injected fault' USING ERRCODE = 'XX999'; END $$",
        )
        .execute(&fx.pool)
        .await
        .unwrap();
        let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
        let rows_written = |table: &'static str| {
            let pool = &fx.pool;
            async move {
                let count: i64 =
                    sql::query_scalar(&format!("SELECT count(*) FROM perennial.{table}"))
                        .fetch_one(pool)
                        .await
                        .unwrap();
                count
            }
        };
        let outbox_before = rows_written("perennial_notice_outbox").await;
        let feed_before = rows_written("perennial_feed_pending").await;

        for relation in [
            "perennial_attempt_queue",
            "perennial_task_run_ends",
            "perennial_feed_pending",
            "perennial_notice_outbox",
        ] {
            sql::raw_sql(&format!(
                "CREATE TRIGGER fault_probe BEFORE INSERT OR DELETE ON perennial.{relation} \
                 FOR EACH ROW EXECUTE FUNCTION public.fault_probe()"
            ))
            .execute(&fx.pool)
            .await
            .unwrap();

            let failed = end_task_run(
                &fx.core,
                StatementLog::Off,
                None,
                &item,
                EndBatchOptions::default(),
                None,
            )
            .await;

            assert!(failed.is_err(), "a fault on {relation} fails the end");
            assert_eq!(
                live_state_of(&fx, fence.task_run_id).await,
                Some(3),
                "{relation}"
            );
            assert_eq!(end_rows_of(&fx, fence.task_run_id).await, 0, "{relation}");
            assert_eq!(
                rows_written("perennial_notice_outbox").await,
                outbox_before,
                "{relation}"
            );
            assert_eq!(
                rows_written("perennial_feed_pending").await,
                feed_before,
                "{relation}"
            );
            sql::raw_sql(&format!("DROP TRIGGER fault_probe ON perennial.{relation}"))
                .execute(&fx.pool)
                .await
                .unwrap();
        }

        let applied = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the end applies once no fault is left");
        assert!(matches!(applied, EndTaskRunItemOutcome::Applied { .. }));
    }

    /// The end row keeps the evidence of the last claim: its worker, its
    /// claim generation and the times of its claim and begin (which differ).
    #[tokio::test]
    async fn an_end_row_keeps_the_worker_the_generation_and_the_claim_and_begin_times() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "evidence", 1, None, None).await;
        sql::raw_sql(&format!(
            "UPDATE perennial.perennial_attempt_queue \
             SET begun_at = claimed_at + interval '3 seconds' \
             WHERE task_run_id = '{}'",
            fence.task_run_id
        ))
        .execute(&fx.pool)
        .await
        .unwrap();
        let (claimed_at, begun_at): (DateTime<Utc>, DateTime<Utc>) = sql::query_as(
            "SELECT claimed_at, begun_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(fence.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let applied = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end");
        assert!(matches!(applied, EndTaskRunItemOutcome::Applied { .. }));

        let kept: (i32, i64, DateTime<Utc>, DateTime<Utc>) = sql::query_as(
            "SELECT worker_id, claim_generation, claimed_at, began_at \
             FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
        )
        .bind(fence.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(
            kept,
            (
                fence.worker_id,
                fence.claim_generation,
                claimed_at,
                begun_at
            )
        );
    }

    /// The end time of a terminal failure is the database clock at the
    /// write, never a clock of the caller.
    #[tokio::test]
    async fn a_failed_end_takes_its_end_time_from_the_database_clock() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "clock", 1, None, None).await;
        fx.advance_clock(Duration::from_secs(3_600)).await;
        let before = fx.db_now().await;

        let applied = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &EndTaskRunItem::worker_failed(
                fence,
                fx.period_14d_class,
                SeatEndCode::BodyEnded,
                None,
                "CUSTOM_TRANSIENT",
                None,
                None,
                None,
            ),
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end");
        let after = fx.db_now().await;

        let EndTaskRunItemOutcome::Applied { ended_at, .. } = applied else {
            panic!("expected Applied, got {applied:?}");
        };
        let stored: DateTime<Utc> = sql::query_scalar(
            "SELECT ended_at FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
        )
        .bind(fence.task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(stored, ended_at);
        assert!(
            before <= ended_at && ended_at <= after,
            "{before} <= {ended_at} <= {after}: the clock of the database, one hour ahead of the caller's"
        );
    }

    /// A worker end and a recovery end of the same attempt, started together
    /// for many rounds, never deadlock: each round one of them applies and
    /// the other is answered, not failed.
    #[tokio::test]
    async fn a_free_race_of_a_worker_end_and_a_recovery_end_never_deadlocks() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        for round in 0..RACE_ROUNDS {
            let fence = send_and_begin(&fx, &format!("race-{round}"), 1, None, None).await;
            let worker = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
            let recovery = EndTaskRunItem::recovery_worker_lost(fence, fx.period_14d_class, None);

            let (worker_end, recovery_end) = tokio::join!(
                end_task_run(
                    &fx.core,
                    StatementLog::Off,
                    None,
                    &worker,
                    EndBatchOptions::default(),
                    None
                ),
                end_task_run(
                    &fx.core,
                    StatementLog::Off,
                    None,
                    &recovery,
                    EndBatchOptions::default(),
                    None
                ),
            );

            let worker_end = worker_end.expect("the worker end is answered, not failed");
            let recovery_end = recovery_end.expect("the recovery end is answered, not failed");
            let applied = [&worker_end, &recovery_end]
                .iter()
                .filter(|outcome| matches!(outcome, EndTaskRunItemOutcome::Applied { .. }))
                .count();
            assert_eq!(
                applied, 1,
                "round {round}: {worker_end:?} / {recovery_end:?}"
            );
            assert_eq!(
                end_rows_of(&fx, fence.task_run_id).await,
                1,
                "round {round}"
            );
        }
    }

    /// A worker end that meets a recovery end of the same attempt holding
    /// its row waits for it, then answers what the recovery left: its own
    /// end did not apply.
    #[tokio::test]
    async fn a_worker_end_waits_for_a_recovery_end_that_holds_its_row_and_then_does_not_apply() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "waits", 1, None, None).await;
        let observer = crate::test_support::connect(fx.pool.url()).await;
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(EndBatchOptions::default().checkout_class, deadline)
            .await
            .expect("checkout");
        let mut recovery_tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let recovered = end_task_run_batch_in_tx(
            &mut recovery_tx,
            StatementLog::Off,
            None,
            &[EndTaskRunItem::recovery_worker_lost(
                fence,
                fx.period_14d_class,
                None,
            )],
            EndBatchOptions::default(),
            deadline,
        )
        .await
        .expect("the recovery end writes in its open transaction");
        assert!(matches!(
            recovered.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));

        let worker_item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
        let worker_end = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &worker_item,
            EndBatchOptions::default(),
            None,
        );
        let recovering = async {
            assert!(
                a_backend_waits_for_a_lock(&observer).await,
                "the worker end waits for the row of the recovery"
            );
            recovery_tx
                .commit(deadline)
                .await
                .expect("commit the recovery");
        };
        let (answered, ()) = tokio::join!(worker_end, recovering);

        let answered = answered.expect("the worker end is answered after the wait");
        assert!(
            !answered.is_applied_or_already(),
            "the recovery ended the attempt first: {answered:?}"
        );
        assert_eq!(end_rows_of(&fx, fence.task_run_id).await, 1);
    }

    /// An end batch holds one pooled connection while its statement runs,
    /// also while that statement waits for a row, and none between batches.
    #[tokio::test]
    async fn an_end_batch_holds_one_connection_only_while_its_statement_runs() {
        let fx = TaskSendFixture::new().await;
        seed_error_codes(&fx).await;
        let fence = send_and_begin(&fx, "held", 1, None, None).await;
        let holder = crate::test_support::connect(fx.pool.url()).await;
        let observer = crate::test_support::connect(fx.pool.url()).await;
        holder.batch_execute("BEGIN").await.unwrap();
        holder
            .query(
                "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
                &[&fence.task_run_id],
            )
            .await
            .unwrap();
        let idle_before = fx.core.status();
        assert_eq!(
            idle_before.open, idle_before.idle,
            "no connection is held before the batch"
        );

        let item = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None);
        let ending = end_task_run(
            &fx.core,
            StatementLog::Off,
            None,
            &item,
            EndBatchOptions::default(),
            None,
        );
        let watching = async {
            assert!(a_backend_waits_for_a_lock(&observer).await);
            let status = fx.core.status();
            holder.batch_execute("COMMIT").await.unwrap();
            status.open - status.idle
        };
        let (ended, in_use_while_it_waits) = tokio::join!(ending, watching);

        assert_eq!(in_use_while_it_waits, 1);
        ended.expect("the end is answered");
        let after = fx.core.status();
        assert_eq!(
            after.open, after.idle,
            "after its statement the batch holds no connection"
        );
    }

    /// The same wait for a step task of a workflow run: the end of a step
    /// takes the shared advisory lock of its workflow run, then its row. A
    /// worker end that meets a recovery end holding the row waits, and then
    /// answers that its own end did not apply; the recovery's end stays.
    #[tokio::test]
    async fn a_step_end_waits_for_a_recovery_end_that_holds_its_row_and_then_does_not_apply() {
        use crate::workflow_engine::graph_runtime::{
            GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
        };
        use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};

        let mut h = GraphTestHarness::default_harness().await;
        h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
        h.register_builder("wf.main", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "only",
                    GraphTaskNodeSpec::new("t.slow"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
        for code in BuiltInCode::ALL {
            h.db.client()
                .execute(
                    "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
                     SELECT coalesce(max(error_code_id), 0) + 1, $1 \
                     FROM perennial.perennial_error_codes \
                     ON CONFLICT (code) DO NOTHING",
                    &[&code.as_str()],
                )
                .await
                .unwrap();
        }
        let _run = h.start_graph("wf.main", 1, br#"{}"#).await;
        let report = h.drive_until_quiescent(None, 30).await;
        let running = &report.running_attempts[0];
        let fence = AttemptFence::new(
            running.claimed.task_run_id,
            running.claimed.claim_generation,
            h.ids.worker_id,
            running.claimed.attempt,
        )
        .unwrap();
        let class = running.claimed.retention_class_id;
        let observer = h.db.connect().await;
        let deadline = h.pool.worker_parent_work_deadline();
        let mut conn = h
            .pool
            .checkout_before(EndBatchOptions::default().checkout_class, deadline)
            .await
            .expect("checkout");
        let mut recovery_tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin");
        let recovered = end_task_run_batch_in_tx(
            &mut recovery_tx,
            StatementLog::Off,
            None,
            &[EndTaskRunItem::recovery_worker_lost(fence, class, None)],
            EndBatchOptions::default(),
            deadline,
        )
        .await
        .expect("the recovery end writes in its open transaction");
        assert!(matches!(
            recovered.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));

        let worker_end = h.finish_running_attempt(
            running,
            TaskHandlerOutcome::ok_json(&serde_json::json!("late")),
            None,
        );
        let recovering = async {
            assert!(
                a_backend_waits_for_a_lock(&observer).await,
                "the step end waits for the row of the recovery"
            );
            recovery_tx
                .commit(deadline)
                .await
                .expect("commit the recovery");
        };
        let ((), ()) = tokio::join!(worker_end, recovering);

        let ended_by: Vec<i16> = observer
            .query(
                "SELECT ended_by FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
                &[&fence.task_run_id],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(ended_by, [AttemptEndedBy::Recovery.to_db_code()]);
        drop(observer);
        h.teardown().await;
    }

    #[test]
    fn batch_validation_rejects_over_64_and_duplicates() {
        let mut items = Vec::with_capacity(65);
        for _ in 0..65 {
            let fence = AttemptFence::new(mint_task_id().unwrap(), 1, 1, 1).unwrap();
            items.push(EndTaskRunItem::worker_completed(fence, 1, None));
        }
        assert!(matches!(
            prepare_items(None, &items, EndBatchOptions::default()),
            Err(TerminalizationError::BatchTooLarge {
                actual: 65,
                maximum: 64
            })
        ));

        let dup_id = mint_task_id().unwrap();
        let fence = AttemptFence::new(dup_id, 1, 1, 1).unwrap();
        let dups = vec![
            EndTaskRunItem::worker_completed(fence, 1, None),
            EndTaskRunItem::worker_completed(fence, 1, None),
        ];
        assert!(matches!(
            prepare_items(None, &dups, EndBatchOptions::default()),
            Err(TerminalizationError::DuplicateTaskRunId { task_run_id }) if task_run_id == dup_id
        ));
    }

    /// Ending an attempt that held a permit of its queue tells the workers of the
    /// queue, once; ending an attempt on an uncapped queue tells no free permit.
    #[tokio::test]
    async fn a_capped_plain_task_end_owes_one_notice_of_the_free_permit_of_its_queue() {
        use crate::broker::claims::{
            begin_attempt_batch, claim_attempts, BeginAttemptItem, ClaimAttemptsRequest,
            ClaimRouteInput, SkippedTaskNameIds,
        };
        use perennial_core_model::core::task::execution::ExecutionMode;

        let fx = TaskSendFixture::new().await;
        let capped_qid = fx.ids.queues["capped"];
        let capped_route = fx.ids.attempt_routes[&(capped_qid, ExecutionMode::Isolated)];
        let prep = prepare_task_send(
            &TaskSendItem::new("capped_task", fx.period_14d_class, b"{}".to_vec()),
            &PrepareSendConfig::default(),
        )
        .expect("prepare capped send");
        let capped_id = match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .expect("send capped task")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        let claimed = claim_attempts(
            &fx.core,
            StatementLog::Off,
            &ClaimAttemptsRequest {
                worker_id: fx.ids.worker_id,
                routes: vec![ClaimRouteInput {
                    route_id: capped_route,
                    queue_id: capped_qid,
                    queue_priority: 30,
                    execution_mode: ExecutionMode::Isolated,
                }],
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
                lease: Duration::from_secs(60),
                skipped_task_name_ids: SkippedTaskNameIds::none(),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim capped task");
        assert_eq!(claimed.claimed.len(), 1);
        let entry = &claimed.claimed[0];
        assert_eq!(entry.task_run_id, capped_id);
        let held_stripe: Option<i16> = sql::query_scalar(
            "SELECT queue_stripe FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(capped_id)
        .fetch_one(&fx.pool)
        .await
        .expect("read held stripe");
        assert!(
            held_stripe.is_some(),
            "capped claim must hold a queue permit"
        );

        let _begun = begin_attempt_batch(
            &fx.core,
            StatementLog::Off,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(entry, None)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin capped attempt");

        sql::query("DELETE FROM perennial.perennial_notice_outbox")
            .execute(&fx.pool)
            .await
            .expect("clear outbox before capped end");

        let fence = AttemptFence::new(capped_id, entry.claim_generation, fx.ids.worker_id, 1)
            .expect("fence");
        let ended = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            None,
            &[EndTaskRunItem::worker_completed(
                fence,
                fx.period_14d_class,
                Some(b"ok".to_vec()),
            )],
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end capped attempt");
        assert!(matches!(
            ended.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));

        let notices: Vec<(String, String)> = sql::query_as(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox ORDER BY id",
        )
        .fetch_all(&fx.pool)
        .await
        .expect("read outbox after capped end");
        let expected_channel = format!("perennial_permits_queue_{}", fx.ids.queues["capped"]);
        let permit_notices: Vec<&(String, String)> = notices
            .iter()
            .filter(|(ch, _)| ch == &expected_channel)
            .collect();
        assert_eq!(
            permit_notices.len(),
            1,
            "the end tells the free permit once: {notices:?}"
        );
        assert_eq!(permit_notices[0].1, "permit");

        let uncapped_fence = send_and_begin(&fx, "uncapped", 1, None, None).await;
        sql::query("DELETE FROM perennial.perennial_notice_outbox")
            .execute(&fx.pool)
            .await
            .expect("clear outbox before uncapped end");
        let uncapped_end = end_task_run_batch(
            &fx.core,
            StatementLog::Off,
            None,
            &[EndTaskRunItem::worker_completed(
                uncapped_fence,
                fx.period_14d_class,
                Some(b"ok".to_vec()),
            )],
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end uncapped attempt");
        assert!(matches!(
            uncapped_end.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));
        let uncapped_notices: Vec<(String, String)> = sql::query_as(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox \
             WHERE channel LIKE 'perennial\\_route\\_%' OR channel LIKE 'perennial\\_permits\\_%'",
        )
        .fetch_all(&fx.pool)
        .await
        .expect("read outbox after uncapped end");
        assert!(
            uncapped_notices.is_empty(),
            "no permit is free: {uncapped_notices:?}"
        );
    }

    /// Ending a workflow step task on a capped queue owes both the notice of the
    /// free permit of the queue and the wake-up route notice (from
    /// arming the owning workflow run).
    #[tokio::test]
    async fn a_capped_workflow_step_end_owes_its_free_permit_and_wake_up_route_notices() {
        use crate::workflow_engine::graph_runtime::{
            GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
        };
        use crate::workflow_engine::port_tests::support::GraphTestHarness;

        let mut h = GraphTestHarness::default_harness().await;
        h.register_builder("wf.main", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "only",
                    GraphTaskNodeSpec::new("t.echo"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
        let client = crate::test_support::connect(h.db.url()).await;
        let qid = h.default_queue_id();
        client
            .execute(
                "INSERT INTO perennial.perennial_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (1, 2, $1, 1, 1)",
                &[&qid],
            )
            .await
            .expect("insert permit pool");
        client
            .execute(
                "INSERT INTO perennial.perennial_queue_permit_stripes \
                 (pool_id, stripe, capacity, free) VALUES (1, 0, 2, 2)",
                &[],
            )
            .await
            .expect("insert permit stripe");

        let wf_id = h.start_graph("wf.main", 1, b"{}").await;
        let _dispatched = h.pump_one_wake_up(None).await;
        let running = h
            .claim_and_begin_one_task()
            .await
            .expect("claim and begin step task");
        let task_route_id: i32 = client
            .query_one(
                "SELECT route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await
            .expect("step task route")
            .get(0);
        let held_stripe: Option<i16> = client
            .query_one(
                "SELECT queue_stripe FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await
            .expect("step task stripe")
            .get(0);
        assert!(
            held_stripe.is_some(),
            "capped workflow step claim must hold a queue permit"
        );
        let wf_version_id = h.ids.workflow_versions[&("wf.main".to_owned(), 1)];
        let wake_up_route_id: i32 = client
            .query_one(
                "SELECT r.route_id \
                 FROM perennial.perennial_claim_routes r \
                 JOIN perennial.perennial_workflow_versions v \
                   ON v.workflow_version_id = r.workflow_version_id \
                  AND v.wake_up_queue_id = r.queue_id \
                  AND v.execution_mode = r.execution_mode \
                 WHERE r.kind = 2 AND r.workflow_version_id = $1",
                &[&wf_version_id],
            )
            .await
            .expect("wake-up route")
            .get(0);
        assert_ne!(task_route_id, wake_up_route_id);

        client
            .execute("DELETE FROM perennial.perennial_notice_outbox", &[])
            .await
            .expect("clear outbox");

        let fence = AttemptFence::new(
            running.claimed.task_run_id,
            running.claimed.claim_generation,
            h.ids.worker_id,
            running.claimed.attempt,
        )
        .expect("fence");
        let ended = end_task_run_batch(
            &h.pool,
            StatementLog::Off,
            None,
            &[EndTaskRunItem::worker_completed(
                fence,
                running.claimed.retention_class_id,
                Some(br#"{"ok":true}"#.to_vec()),
            )],
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end capped step task");
        assert!(matches!(
            ended.results[0].1,
            EndTaskRunItemOutcome::Applied { .. }
        ));

        let notices: Vec<(String, String)> = client
            .query(
                "SELECT channel, payload FROM perennial.perennial_notice_outbox ORDER BY id",
                &[],
            )
            .await
            .expect("read outbox")
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let permit_channel = format!("perennial_permits_queue_{qid}");
        let wake_up_channel = format!("perennial_route_{wake_up_route_id}");
        assert!(
            notices
                .iter()
                .any(|(ch, pl)| ch == &permit_channel && pl == "permit"),
            "the end tells the free permit on {permit_channel}: {notices:?}"
        );
        assert!(
            notices
                .iter()
                .any(|(ch, _)| ch == &wake_up_channel),
            "capped step end must also owe wake-up route notice {wake_up_channel} for {wf_id}: {notices:?}"
        );
        drop(client);
        h.teardown().await;
    }

    #[test]
    fn an_error_code_of_64_bytes_is_valid_and_one_of_65_is_not() {
        let run = Uuid::nil();
        assert!(validate_error_code(run, &"E".repeat(64)).is_ok());
        assert!(matches!(
            validate_error_code(run, &"E".repeat(65)),
            Err(TerminalizationError::InvalidErrorCode { .. })
        ));
        assert!(matches!(
            validate_error_code(run, ""),
            Err(TerminalizationError::InvalidErrorCode { .. })
        ));
    }

    /// The error of a failed end write says whether it may clear: a failed
    /// statement keeps its class, and a call that broke the contract of the
    /// end batch keeps its text and never clears.
    #[test]
    fn a_failed_end_write_keeps_the_class_of_its_cause() {
        let lost = StatementFailure::NotSent {
            statement: "end",
            cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
        };
        assert!(BrokerError::from(TerminalizationError::from(lost)).is_retryable());

        let broken = TerminalizationError::DuplicateTaskRunId {
            task_run_id: Uuid::nil(),
        };
        let text = broken.to_string();
        let error = BrokerError::from(broken);
        assert!(!error.is_retryable());
        assert!(
            matches!(&error, BrokerError::TerminalizationContract(breach)
                if breach.to_string().ends_with(&text)),
            "{error}"
        );
    }

    #[test]
    fn direct_end_columns_uses_inline_stack_arrays_with_zero_vecs() {
        let now = DateTime::<Utc>::UNIX_EPOCH;
        let item = DirectStepTaskEnd {
            task_run_id: Uuid::from_u128(11),
            retention_class_id: 2,
            ended_by: AttemptEndedBy::Worker,
            outcome: RunEndKind::Failed,
            worker_id: 3,
            claim_generation: 4,
            attempt: 1,
            ended_how: SeatEndCode::BodyEnded,
            exit_facts: None,
            error_code: Some("STEP_ERR".to_owned()),
            error_message: None,
            error_data: Some(vec![0, b'{', b'}']),
            invocation: 2,
            claimed_at: now,
            began_at: now,
            task_name_id: 5,
            workflow_run_id: Uuid::from_u128(22),
            retry: None,
            time: EndBatchTime::ReadByTheEnd,
        };
        let columns = DirectEndColumns::of(&item).expect("valid invocation");
        let slices = columns.slices();
        let stmt = slices.statement();
        assert_eq!(stmt.values().len(), 26);
        assert_eq!(columns.task_run_ids, [item.task_run_id]);
        assert_eq!(
            columns.direct_workflow_run_ids,
            [Some(item.workflow_run_id)]
        );
        assert_eq!(
            columns.error_datas[0].map(|b| b.as_ptr() as usize),
            item.error_data.as_deref().map(|b| b.as_ptr() as usize),
        );
    }
}
