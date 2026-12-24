//! Unified task-run end batch persistence via `horsies_end_task_run_batch`.
//!
//! Every terminal task-run end and every retried attempt transition flows
//! through `horsies_end_task_run_batch(...)` in
//! `core/baseline/0004_task_functions.sql` (the sole SQL writer to
//! `horsies_task_run_ends` and `horsies_task_run_superseded_attempts`).
//!
//! Up to [`END_BATCH_MAXIMUM`] (64) items execute in one synchronous
//! `READ COMMITTED` transaction with:
//! - pre-transaction validation, the stored form of each `error_message`
//!   ([`stored_error_message`]), and [`ValueCodec`] framing
//!   (`CodecRole::Output` and `CodecRole::ErrorData`), automatically
//!   ending an attempt with an oversized result or oversized `error_data` with
//!   `RESULT_TOO_LARGE`, so neither fails the batch;
//! - global advisory lock order: shared workflow run locks (`LOCK_NS_WORKFLOW_RUN`)
//!   ascending before exclusive run-limit key locks (`LOCK_NS_LIMIT_KEY`) ascending;
//! - batched leaf-existence check (`to_regclass`) isolating any missing retention
//!   leaf to `EndTaskRunItemOutcome::MissingLeaf` without aborting sibling items;
//! - deterministic ascending `(route_id, priority)` pre-insertion into
//!   `horsies_route_priorities` and ascending `task_run_id` processing order;
//! - replication wait (`horsies_commit_waits_for_replication()`) before `COMMIT`
//!   whenever any item reconciled as `AlreadyApplied` (lost-reply idempotency);
//! - post-commit [`NoticePump`] wake when notices were owed.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{load_retention_classes_in, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, query_in, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::run_limits::acquire_limit_key_locks;
use crate::catalog::{AttemptEndedBy, BuiltInCode, DeadlineCause, RunEndKind, SeatEndCode};
use crate::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, END_BATCH_MAXIMUM, ERROR_MESSAGE_MAXIMUM, LOCK_NS_WORKFLOW_RUN,
};
use crate::core::lifecycle::{
    AttemptEndDecodeError, AttemptEndOutcome, AttemptFence, ExitFacts, ExitFactsError,
    MAX_SUSPECT_COUNT,
};
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    STORED_VALUE_MAXIMUM, STORED_WRAPPER_MAXIMUM,
};
use crate::db::{
    CheckoutClass, CorePool, IsolationLevel, NotSentCause, ParameterType, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};

static PEEK_END_BATCH_METADATA: TypedStatement = TypedStatement::new(
    "terminalization_peek_end_batch_metadata",
    "SELECT \
         q.task_run_id, \
         q.route_id, \
         q.priority, \
         CASE WHEN q.origin = 4 AND q.workflow_run_id IS NOT NULL \
              THEN horsies.horsies_workflow_run_lock_key(q.workflow_run_id) \
              ELSE NULL \
         END AS wf_lock_key, \
         CASE WHEN q.run_limit_id IS NOT NULL AND q.limit_key_digest IS NOT NULL \
              THEN horsies.horsies_run_limit_lock_key(q.run_limit_id, q.limit_key_digest) \
              ELSE NULL \
         END AS limit_lock_key \
     FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static ACQUIRE_WORKFLOW_SHARED_LOCKS: TypedStatement = TypedStatement::new(
    "terminalization_acquire_workflow_shared_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT k \
         FROM unnest($2::integer[]) AS u(k) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock_shared($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::Int4Array],
);

static CHECK_LEAVES_EXIST: TypedStatement = TypedStatement::new(
    "terminalization_check_leaves_exist",
    "SELECT leaf_name, to_regclass('horsies.' || leaf_name) IS NOT NULL AS exists \
     FROM unnest($1::text[]) AS u(leaf_name)",
    &[ParameterType::TextArray],
);

static PREINSERT_ROUTE_PRIORITIES: TypedStatement = TypedStatement::new(
    "terminalization_preinsert_route_priorities",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT r, p \
     FROM unnest($1::integer[], $2::smallint[]) AS t(r, p) \
     ORDER BY r, p \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

static CALL_END_TASK_RUN_BATCH: TypedStatement = TypedStatement::new(
    "terminalization_call_end_task_run_batch",
    "SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at \
     FROM horsies.horsies_end_task_run_batch( \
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
         p_run_locked_at => $21 \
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
        ParameterType::Timestamptz,
    ],
);

static CALL_END_DIRECT_STEP_TASK_BATCH: TypedStatement = TypedStatement::new(
    "terminalization_call_end_direct_step_task_batch",
    "SELECT task_run_id, write_status, ended_at, next_attempt, retry_due_at \
     FROM horsies.horsies_end_task_run_batch( \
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

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "terminalization_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication()",
    &[],
);

/// Locks the entries of ends that need more than one batch, in the ascending
/// id order in which every writer of several entries locks them.
static LOCK_ENTRIES_OF_SEVERAL_BATCHES: TypedStatement = TypedStatement::new(
    "terminalization_lock_entries_of_several_batches",
    "SELECT task_run_id \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[]) \
     ORDER BY task_run_id \
     FOR UPDATE",
    &[ParameterType::UuidArray],
);

/// The SQLSTATE that `horsies_end_task_run_batch` raises for an item whose
/// error code has no row in `horsies_error_codes`: no registered definition
/// declares the code. Nothing of the call is written.
pub(crate) const ERROR_CODE_NOT_REGISTERED_SQLSTATE: &str = "22H02";

/// Retry scheduling fields passed to `horsies_end_task_run` when an attempt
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
    /// Attempt completed with optional plaintext output bytes (encoded via `ValueCodec`).
    Completed { result: Option<Vec<u8>> },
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

/// One item submitted to [`end_task_run_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndTaskRunItem {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub ended_by: AttemptEndedBy,
    pub fence: Option<AttemptFence>,
    pub seat_end: Option<SeatEndCode>,
    pub exit_facts: Option<ExitFacts>,
    pub key_digest: Option<Uuid>,
    /// True when the caller already knows whether the task run carries an
    /// idempotency key (`key_digest = None` means unkeyed, skipping leaf lookup).
    pub key_digest_known: bool,
    /// The codec root of the task run's tree
    /// ([`crate::core::value_codec::value_tree_root`]) that the producer knows.
    /// `None` is for an item that writes no stored value, or for a task run
    /// that is its own root.
    pub codec_root: Option<CodecRoot>,
    pub kind: EndTaskRunKind,
}

impl EndTaskRunItem {
    /// Constructs a worker completion item (`ended_by = Worker`, `ended_how = BodyEnded`).
    pub fn worker_completed(
        fence: AttemptFence,
        retention_class_id: i16,
        result: Option<Vec<u8>>,
    ) -> Self {
        Self {
            task_run_id: fence.task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(fence),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key_digest: None,
            key_digest_known: false,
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
            key_digest: None,
            key_digest_known: false,
            codec_root: None,
            kind: EndTaskRunKind::Failed {
                error_code: error_code.into(),
                error_message,
                error_data,
                retry,
            },
        }
    }

    /// Constructs a dead-worker recovery end/retry item (`ended_by = Recovery`,
    /// `ended_how = WorkerLost`, `error_code = ATTEMPT_LOST_WITH_WORKER`).
    pub fn recovery_worker_lost(
        fence: AttemptFence,
        retention_class_id: i16,
        retry: Option<EndTaskRunRetry>,
    ) -> Self {
        Self {
            task_run_id: fence.task_run_id,
            retention_class_id,
            ended_by: AttemptEndedBy::Recovery,
            fence: Some(fence),
            seat_end: Some(SeatEndCode::WorkerLost),
            exit_facts: None,
            key_digest: None,
            key_digest_known: false,
            codec_root: None,
            kind: EndTaskRunKind::Failed {
                error_code: BuiltInCode::AttemptLostWithWorker.as_str().to_owned(),
                error_message: Some("worker died while running attempt".to_owned()),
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
            key_digest: None,
            key_digest_known: false,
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
            key_digest: None,
            key_digest_known: false,
            codec_root: None,
            kind: EndTaskRunKind::DeadlinePassed {
                error_code: error_code.as_str().to_owned(),
                error_message: None,
            },
        }
    }

    /// Attaches an optional `key_digest` hint (`Some(d)` skips leaf lookup in
    /// `horsies_end_task_run_batch`; `None` preserves default lookup behavior).
    pub fn with_key_digest(mut self, key_digest: Option<Uuid>) -> Self {
        self.key_digest = key_digest;
        self.key_digest_known = key_digest.is_some();
        self
    }

    /// Declares the exact `key_digest` state (`Some(d)` or known-unkeyed `None`)
    /// so `horsies_end_task_run_batch` never reads `horsies_task_runs`.
    pub fn with_known_key_digest(mut self, key_digest: Option<Uuid>) -> Self {
        self.key_digest = key_digest;
        self.key_digest_known = true;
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

/// Execution options for [`end_task_run_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndBatchOptions {
    /// Stored byte limit enforced on `result` and `error_data` after codec framing.
    /// Defaults to [`STORED_VALUE_MAXIMUM`] (256 MiB).
    pub stored_value_limit: usize,
    /// Pool checkout class (defaults to [`CheckoutClass::Reserved`] so end writes
    /// never wait behind the reserve gate).
    pub checkout_class: CheckoutClass,
    /// The time of the batch (defaults to [`EndBatchTime::ReadByTheEnd`]).
    pub time: EndBatchTime,
}

impl Default for EndBatchOptions {
    fn default() -> Self {
        Self {
            stored_value_limit: STORED_VALUE_MAXIMUM,
            checkout_class: CheckoutClass::Reserved,
            time: EndBatchTime::ReadByTheEnd,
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

    /// The options of a worker of a cluster whose registered stored value
    /// limit is `limit_bytes` (registration keeps it from
    /// `STORED_VALUE_MIN_BYTES` to [`STORED_VALUE_MAXIMUM`]).
    ///
    /// Defect: a `limit_bytes` that does not fit `usize`; registration
    /// never lets one through.
    pub fn of_registered_limit(limit_bytes: u64) -> Self {
        Self {
            stored_value_limit: usize::try_from(limit_bytes)
                .expect("a registered stored value limit fits usize"),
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
    /// Required retention partition leaf does not exist; sibling items in the
    /// batch were unaffected.
    MissingLeaf { leaf_name: String },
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

    /// Timestamp of the ended/superseded attempt when reported by PostgreSQL.
    pub const fn ended_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Applied { ended_at, .. } | Self::AlreadyApplied { ended_at, .. } => {
                Some(*ended_at)
            }
            Self::LostClaim { ended_at } | Self::SourceStateConflict { ended_at } => *ended_at,
            Self::TaskAbsent | Self::MissingLeaf { .. } => None,
        }
    }
}

/// Batch outcome returned by [`end_task_run_batch`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EndTaskRunBatchOutcome {
    /// Outcomes in exact caller input order.
    pub results: Vec<(Uuid, EndTaskRunItemOutcome)>,
    /// True if at least one item applied a write that may have owed notices.
    pub emitted_notices: bool,
    /// True if at least one item returned `AlreadyApplied`, triggering
    /// `horsies_commit_waits_for_replication()` before `COMMIT`.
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

/// Truncates `text` on a valid UTF-8 character boundary so its byte length is
/// at most `max_bytes`.
pub fn truncate_utf8_to_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

struct PreparedEndItem {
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
    result: Option<Vec<u8>>,
    error_data: Option<Vec<u8>>,
    retry: bool,
    retry_delay_us: Option<i64>,
    retry_route_id: Option<i32>,
    next_suspect_count: Option<i16>,
    key_digest: Option<Uuid>,
    lookup_key_digest: bool,
    converted_to_result_too_large: bool,
}

fn prepare_items(
    codec: Option<&dyn ValueCodec>,
    items: &[EndTaskRunItem],
    options: EndBatchOptions,
) -> Result<Vec<PreparedEndItem>, TerminalizationError> {
    if items.len() > END_BATCH_MAXIMUM {
        return Err(TerminalizationError::BatchTooLarge {
            actual: items.len(),
            maximum: END_BATCH_MAXIMUM,
        });
    }

    let effective_limit = options.effective_stored_value_limit();
    let error_data_limit = effective_limit.min(STORED_WRAPPER_MAXIMUM);
    let mut seen_ids = HashSet::with_capacity(items.len());
    let mut prepared = Vec::with_capacity(items.len());

    for (input_index, item) in items.iter().enumerate() {
        if !seen_ids.insert(item.task_run_id) {
            return Err(TerminalizationError::DuplicateTaskRunId {
                task_run_id: item.task_run_id,
            });
        }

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
            | AttemptEndedBy::TaskRunRecordUnreadable => false,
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
                Some(plain) => {
                    let ctx = CodecContext::new(CodecRole::Output, codec_root);
                    match encode_stored_bytes(codec, plain, &ctx, Some(effective_limit)) {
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

        prepared.push(PreparedEndItem {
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
            key_digest: item.key_digest,
            lookup_key_digest: !item.key_digest_known && item.key_digest.is_none(),
            converted_to_result_too_large,
        });
    }

    Ok(prepared)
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

    // Step 1: Peek live queue rows to collect advisory lock keys, retry routes,
    // and which items will insert into partitioned end/superseded tables.
    let all_ids: Vec<Uuid> = prepared.iter().map(|p| p.task_run_id).collect();
    let peek_stmt = PEEK_END_BATCH_METADATA.bind().value(&all_ids).finish();
    let peek_rows = query_in(tx, log, &peek_stmt, deadline).await?;

    struct PeekedRow {
        route_id: i32,
        priority: i16,
    }

    let mut peeked: HashMap<Uuid, PeekedRow> = HashMap::with_capacity(peek_rows.len());
    let mut wf_lock_keys: BTreeSet<i32> = BTreeSet::new();
    let mut limit_lock_keys: Vec<i32> = Vec::new();
    for row in &peek_rows {
        let task_run_id: Uuid = column(row, &PEEK_END_BATCH_METADATA, "task_run_id")?;
        let route_id: i32 = column(row, &PEEK_END_BATCH_METADATA, "route_id")?;
        let priority: i16 = column(row, &PEEK_END_BATCH_METADATA, "priority")?;
        let wf_key: Option<i32> = column(row, &PEEK_END_BATCH_METADATA, "wf_lock_key")?;
        let limit_key: Option<i32> = column(row, &PEEK_END_BATCH_METADATA, "limit_lock_key")?;
        peeked.insert(task_run_id, PeekedRow { route_id, priority });
        if let Some(k) = wf_key {
            wf_lock_keys.insert(k);
        }
        if let Some(k) = limit_key {
            limit_lock_keys.push(k);
        }
    }

    // Step 2: Acquire advisory locks in global lock order:
    // workflow run shared locks (1213354823) BEFORE run-limit key locks (1213354828).
    if !wf_lock_keys.is_empty() {
        let sorted_wf: Vec<i32> = wf_lock_keys.into_iter().collect();
        let lock_stmt = ACQUIRE_WORKFLOW_SHARED_LOCKS
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&sorted_wf)
            .finish();
        let _ = query_in(tx, log, &lock_stmt, deadline).await?;
    }
    if !limit_lock_keys.is_empty() {
        acquire_limit_key_locks(tx, log, &limit_lock_keys, deadline).await?;
    }

    // Step 3: Batch-check retention partition leaf existence for all items currently
    // present in horsies_attempt_queue so a single missing leaf never aborts sibling items.
    let class_ids: Vec<i16> = {
        let mut set = BTreeSet::new();
        for item in &prepared {
            if peeked.contains_key(&item.task_run_id) {
                set.insert(item.retention_class_id);
            }
        }
        set.into_iter().collect()
    };
    let class_meta = if class_ids.is_empty() {
        HashMap::new()
    } else {
        load_retention_classes_in(tx, log, &class_ids, deadline).await?
    };
    let mut required_leaves_by_item: HashMap<Uuid, Vec<String>> = HashMap::new();
    let mut unique_leaf_names: BTreeSet<String> = BTreeSet::new();

    for item in &prepared {
        if !peeked.contains_key(&item.task_run_id) {
            continue;
        }
        if let Some(&meta) = class_meta.get(&item.retention_class_id) {
            let mut leaves = Vec::with_capacity(2);
            let ends_leaf = retention_leaf_name(
                "horsies_task_run_ends",
                item.task_run_id,
                item.retention_class_id,
                meta,
            )?;
            unique_leaf_names.insert(ends_leaf.clone());
            leaves.push(ends_leaf);

            if item.retry {
                let sup_leaf = retention_leaf_name(
                    "horsies_task_run_superseded_attempts",
                    item.task_run_id,
                    item.retention_class_id,
                    meta,
                )?;
                unique_leaf_names.insert(sup_leaf.clone());
                leaves.push(sup_leaf);
            }
            required_leaves_by_item.insert(item.task_run_id, leaves);
        }
    }

    let mut leaf_exists: HashMap<String, bool> = HashMap::with_capacity(unique_leaf_names.len());
    if !unique_leaf_names.is_empty() {
        let leaf_list: Vec<String> = unique_leaf_names.into_iter().collect();
        let leaf_stmt = CHECK_LEAVES_EXIST.bind().value(&leaf_list).finish();
        let leaf_rows = query_in(tx, log, &leaf_stmt, deadline).await?;
        for row in &leaf_rows {
            let name: String = column(row, &CHECK_LEAVES_EXIST, "leaf_name")?;
            let exists: bool = column(row, &CHECK_LEAVES_EXIST, "exists")?;
            leaf_exists.insert(name, exists);
        }
    }

    // Step 4: Pre-insert distinct retry (route_id, priority) pairs in ascending
    // order so concurrent retry batches cannot deadlock on horsies_route_priorities.
    let mut retry_route_priorities: BTreeSet<(i32, i16)> = BTreeSet::new();
    for item in &prepared {
        if item.retry {
            if let Some(p) = peeked.get(&item.task_run_id) {
                let target_route = item.retry_route_id.unwrap_or(p.route_id);
                retry_route_priorities.insert((target_route, p.priority));
            }
        }
    }
    if !retry_route_priorities.is_empty() {
        let mut routes = Vec::with_capacity(retry_route_priorities.len());
        let mut priorities = Vec::with_capacity(retry_route_priorities.len());
        for (r, p) in retry_route_priorities {
            routes.push(r);
            priorities.push(p);
        }
        let rp_stmt = PREINSERT_ROUTE_PRIORITIES
            .bind()
            .value(&routes)
            .value(&priorities)
            .finish();
        let _ = query_in(tx, log, &rp_stmt, deadline).await?;
    }

    // Step 5: Execute horsies_end_task_run_batch in ascending task_run_id order
    // (one set-based round-trip packing feed events per batch).
    prepared.sort_by_key(|p| p.task_run_id);

    let mut indexed_results: BTreeMap<usize, (Uuid, EndTaskRunItemOutcome)> = BTreeMap::new();
    let mut emitted_notices = false;
    let mut waited_for_replication = false;
    let mut executable: Vec<&PreparedEndItem> = Vec::with_capacity(prepared.len());

    for item in &prepared {
        if let Some(leaves) = required_leaves_by_item.get(&item.task_run_id) {
            if let Some(missing) = leaves
                .iter()
                .find(|leaf| !leaf_exists.get(*leaf).copied().unwrap_or(false))
            {
                indexed_results.insert(
                    item.input_index,
                    (
                        item.task_run_id,
                        EndTaskRunItemOutcome::MissingLeaf {
                            leaf_name: missing.clone(),
                        },
                    ),
                );
                continue;
            }
        }
        executable.push(item);
    }

    if !executable.is_empty() {
        let len = executable.len();
        let mut task_run_ids = Vec::with_capacity(len);
        let mut retention_class_ids = Vec::with_capacity(len);
        let mut ended_bys = Vec::with_capacity(len);
        let mut outcomes = Vec::with_capacity(len);
        let mut worker_ids = Vec::with_capacity(len);
        let mut claim_generations = Vec::with_capacity(len);
        let mut attempts = Vec::with_capacity(len);
        let mut ended_hows = Vec::with_capacity(len);
        let mut exit_kinds = Vec::with_capacity(len);
        let mut exit_values = Vec::with_capacity(len);
        let mut error_codes: Vec<Option<&str>> = Vec::with_capacity(len);
        let mut error_messages: Vec<Option<&str>> = Vec::with_capacity(len);
        let mut results: Vec<Option<&[u8]>> = Vec::with_capacity(len);
        let mut error_datas: Vec<Option<&[u8]>> = Vec::with_capacity(len);
        let mut retries = Vec::with_capacity(len);
        let mut retry_delay_us = Vec::with_capacity(len);
        let mut retry_route_ids = Vec::with_capacity(len);
        let mut next_suspect_counts = Vec::with_capacity(len);
        let mut key_digests = Vec::with_capacity(len);
        let mut lookup_key_digests = Vec::with_capacity(len);
        let mut by_id: HashMap<Uuid, &PreparedEndItem> = HashMap::with_capacity(len);

        for &item in &executable {
            task_run_ids.push(item.task_run_id);
            retention_class_ids.push(item.retention_class_id);
            ended_bys.push(item.ended_by);
            outcomes.push(item.outcome);
            worker_ids.push(item.worker_id);
            claim_generations.push(item.claim_generation);
            attempts.push(item.attempt);
            ended_hows.push(item.ended_how);
            exit_kinds.push(item.exit_kind);
            exit_values.push(item.exit_value);
            error_codes.push(item.error_code.as_deref());
            error_messages.push(item.error_message.as_deref());
            results.push(item.result.as_deref());
            error_datas.push(item.error_data.as_deref());
            retries.push(item.retry);
            retry_delay_us.push(item.retry_delay_us);
            retry_route_ids.push(item.retry_route_id);
            next_suspect_counts.push(item.next_suspect_count);
            key_digests.push(item.key_digest);
            lookup_key_digests.push(item.lookup_key_digest);
            by_id.insert(item.task_run_id, item);
        }

        let run_locked_at = options.time.run_locked_at();
        let stmt = CALL_END_TASK_RUN_BATCH
            .bind()
            .value(&task_run_ids)
            .value(&retention_class_ids)
            .value(&ended_bys)
            .value(&outcomes)
            .value(&worker_ids)
            .value(&claim_generations)
            .value(&attempts)
            .value(&ended_hows)
            .value(&exit_kinds)
            .value(&exit_values)
            .value(&error_codes)
            .value(&error_messages)
            .value(&results)
            .value(&error_datas)
            .value(&retries)
            .value(&retry_delay_us)
            .value(&retry_route_ids)
            .value(&next_suspect_counts)
            .value(&key_digests)
            .value(&lookup_key_digests)
            .value(&run_locked_at)
            .finish();

        let rows = query_in(tx, log, &stmt, deadline).await?;
        if rows.len() != len {
            return Err(ContractBreach::impossible(
                "horsies_end_task_run_batch",
                format!("it answered {} rows for {len} items", rows.len()),
            )
            .into());
        }

        for row in &rows {
            let task_run_id: Uuid = column(row, &CALL_END_TASK_RUN_BATCH, "task_run_id")?;
            let item = by_id.get(&task_run_id).copied().ok_or_else(|| {
                ContractBreach::impossible(
                    "horsies_end_task_run_batch",
                    format!("it answered task run {task_run_id}, which no item names"),
                )
            })?;
            let decoded = AttemptEndOutcome::decode_row(row).map_err(|source| {
                TerminalizationError::Decode {
                    task_run_id: item.task_run_id,
                    source,
                }
            })?;

            let outcome = match decoded {
                AttemptEndOutcome::Applied {
                    ended_at,
                    next_attempt,
                    retry_due_at,
                } => {
                    emitted_notices = true;
                    EndTaskRunItemOutcome::Applied {
                        ended_at,
                        next_attempt,
                        retry_due_at,
                        converted_to_result_too_large: item.converted_to_result_too_large,
                    }
                }
                AttemptEndOutcome::AlreadyApplied {
                    ended_at,
                    next_attempt,
                    retry_due_at,
                } => {
                    waited_for_replication = true;
                    EndTaskRunItemOutcome::AlreadyApplied {
                        ended_at,
                        next_attempt,
                        retry_due_at,
                    }
                }
                AttemptEndOutcome::LostClaim { ended_at } => {
                    EndTaskRunItemOutcome::LostClaim { ended_at }
                }
                AttemptEndOutcome::SourceStateConflict { ended_at } => {
                    EndTaskRunItemOutcome::SourceStateConflict { ended_at }
                }
                AttemptEndOutcome::TaskAbsent => EndTaskRunItemOutcome::TaskAbsent,
            };

            if indexed_results
                .insert(item.input_index, (item.task_run_id, outcome))
                .is_some()
            {
                return Err(ContractBreach::impossible(
                    "horsies_end_task_run_batch",
                    format!("it answered task run {} twice", item.task_run_id),
                )
                .into());
            }
        }
    }

    if indexed_results.len() != items.len() {
        return Err(ContractBreach::impossible(
            "horsies_end_task_run_batch",
            format!(
                "it answered {} distinct items of {}",
                indexed_results.len(),
                items.len()
            ),
        )
        .into());
    }

    if waited_for_replication {
        let _ = query_in(
            tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await?;
    }

    Ok(EndTaskRunBatchOutcome {
        results: indexed_results.into_values().collect(),
        emitted_notices,
        waited_for_replication,
    })
}

/// Ends any number of task runs in the caller's transaction: at most
/// [`END_BATCH_MAXIMUM`] of them as one batch ([`end_task_run_batch_in_tx`]),
/// more of them as several batches in ascending task run id order. The
/// answer holds every item in the order of `items`.
///
/// The caller holds the limit key locks of every item before the call, so no
/// batch takes a key lock below one of an earlier batch. Several batches
/// lock every entry before the first one: a batch gives queue permits back
/// after its entries are locked, so the entry locks of a later batch would
/// else come after a permit row, against the order of every other writer.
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
    let mut ascending = items.to_vec();
    ascending.sort_by_key(|item| item.task_run_id);
    let ids: Vec<Uuid> = ascending.iter().map(|item| item.task_run_id).collect();
    let lock = LOCK_ENTRIES_OF_SEVERAL_BATCHES.bind().value(&ids).finish();
    let _locked_rows = query_in(tx, log, &lock, deadline).await?;

    let mut ended = EndTaskRunBatchOutcome::default();
    for batch in ascending.chunks(END_BATCH_MAXIMUM) {
        let answered = end_task_run_batch_in_tx(tx, log, codec, batch, options, deadline).await?;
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

/// Executes a unified end batch (up to [`END_BATCH_MAXIMUM`] = 64 items) in one
/// synchronous `READ COMMITTED` transaction on `pool` via `horsies_end_task_run`.
///
/// Restores caller input order in [`EndTaskRunBatchOutcome::results`] and pokes
/// `notice_pump` after commit when any item applied.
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

    // Validate & encode before checking out a connection so validation errors
    // never touch the database.
    let _ = prepare_items(codec, items, options)?;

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
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::Statement)?;

    let outcome =
        match end_task_run_batch_in_tx(&mut tx, log, codec, items, options, deadline).await {
            Ok(outcome) => outcome,
            Err(err) => {
                let _ = tx.rollback(deadline).await;
                return Err(err);
            }
        };

    tx.commit(deadline).await?;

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
/// `horsies_end_task_run_batch` inside the owning wake-up transaction.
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

/// Records an inline (`invocation = 2`) or database (`invocation = 3`) step
/// attempt end or superseded attempt via `horsies_end_task_run_batch` inside
/// an existing caller/wake-up transaction.
pub(crate) async fn end_direct_step_task_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &DirectStepTaskEnd,
    deadline: WorkDeadline,
) -> Result<EndTaskRunItemOutcome, TerminalizationError> {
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

    let stored_message = item.error_message.as_deref().map(stored_error_message);

    let retry_flag = item.retry.is_some();
    let retry_delay_us = item
        .retry
        .map(|r| i64::try_from(r.delay.as_micros()).unwrap_or(i64::MAX));
    let (exit_kind, exit_value) = match item.exit_facts {
        Some(f) => (Some(f.kind.to_db_code()), f.value),
        None => (None, None),
    };

    let task_run_ids = vec![item.task_run_id];
    let retention_class_ids = vec![item.retention_class_id];
    let ended_bys = vec![item.ended_by.to_db_code()];
    let outcomes = vec![item.outcome.to_db_code()];
    let worker_ids = vec![Some(item.worker_id)];
    let claim_generations = vec![Some(item.claim_generation)];
    let attempts = vec![Some(item.attempt)];
    let ended_hows = vec![Some(item.ended_how.to_db_code())];
    let exit_kinds = vec![exit_kind];
    let exit_values = vec![exit_value];
    let error_codes = vec![item.error_code.as_deref()];
    let error_messages = vec![stored_message.as_deref()];
    let results: Vec<Option<&[u8]>> = vec![None];
    let error_datas = vec![item.error_data.as_deref()];
    let retries = vec![retry_flag];
    let retry_delays = vec![retry_delay_us];
    let retry_route_ids: Vec<Option<i32>> = vec![None];
    let next_suspect_counts: Vec<Option<i16>> = vec![None];
    let key_digests: Vec<Option<Uuid>> = vec![None];
    let lookup_key_digests = vec![false];
    let direct_invocations = vec![Some(item.invocation)];
    let direct_claimed_ats = vec![Some(item.claimed_at)];
    let direct_began_ats = vec![Some(item.began_at)];
    let direct_task_name_ids = vec![Some(item.task_name_id)];
    let direct_workflow_run_ids = vec![Some(item.workflow_run_id)];
    let run_locked_at = item.time.run_locked_at();

    let stmt = CALL_END_DIRECT_STEP_TASK_BATCH
        .bind()
        .value(&task_run_ids)
        .value(&retention_class_ids)
        .value(&ended_bys)
        .value(&outcomes)
        .value(&worker_ids)
        .value(&claim_generations)
        .value(&attempts)
        .value(&ended_hows)
        .value(&exit_kinds)
        .value(&exit_values)
        .value(&error_codes)
        .value(&error_messages)
        .value(&results)
        .value(&error_datas)
        .value(&retries)
        .value(&retry_delays)
        .value(&retry_route_ids)
        .value(&next_suspect_counts)
        .value(&key_digests)
        .value(&lookup_key_digests)
        .value(&direct_invocations)
        .value(&direct_claimed_ats)
        .value(&direct_began_ats)
        .value(&direct_task_name_ids)
        .value(&direct_workflow_run_ids)
        .value(&run_locked_at)
        .finish();

    let rows = query_in(tx, log, &stmt, deadline).await?;
    let row = rows.first().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the end of the direct step task run {}", item.task_run_id),
            "horsies_end_task_run_batch answered no row",
        )
    })?;
    let decoded =
        AttemptEndOutcome::decode_row(row).map_err(|source| TerminalizationError::Decode {
            task_run_id: item.task_run_id,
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
    use crate::catalog::ChildProcessExitKind;
    use crate::core::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendDeadline, TaskSendItem,
    };
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::core::task::{DeadlineScope, SendOnce};
    use crate::core::value_codec::decode_stored_bytes;
    use crate::db::IsolationLevel;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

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

    async fn seed_error_codes(fx: &TaskSendFixture) {
        let mut codes: Vec<&str> = BuiltInCode::ALL.iter().map(|c| c.as_str()).collect();
        codes.push("TASK_CANCELLED");
        codes.push("CANCELLED_BY_RUN");
        codes.push("CUSTOM_TRANSIENT");
        for (idx, code) in codes.iter().enumerate() {
            let id = 2000 + idx as i32;
            sql::query(
                "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
                 VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
            )
            .bind(id)
            .bind(*code)
            .execute(&fx.pool)
            .await
            .unwrap();
        }
    }

    async fn send_and_begin(
        fx: &TaskSendFixture,
        tag: &str,
        max_attempts: i16,
        deadline: Option<DateTime<Utc>>,
        once: Option<SendOnce>,
    ) -> AttemptFence {
        send_and_begin_in_class(fx, fx.period_14d_class, tag, max_attempts, deadline, once).await
    }

    async fn send_and_begin_in_class(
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

        let gen: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', \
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
            "SELECT route_id FROM horsies.horsies_claim_routes \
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
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 5, stop_cause = 3, \
                 stop_requested_at = greatest(horsies.horsies_clock_timestamp(), begun_at) \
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
            "SELECT result FROM horsies.horsies_task_run_ends \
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
             FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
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
                 FROM horsies.horsies_task_run_ends e \
                 JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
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
             FROM horsies.horsies_idempotency_keys WHERE subject_id = $1",
        )
        .bind(fences[60].task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(forever_inf, "Once.forever must set expires_at = 'infinity'");

        let timed_finite: bool = sql::query_scalar(
            "SELECT expires_at < 'infinity'::timestamptz AND state = 2 AND end_kind = 1 \
             FROM horsies.horsies_idempotency_keys WHERE subject_id = $1",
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

    /// The options of a registered limit carry that limit, and keep the
    /// pool class of the default.
    #[test]
    fn options_of_a_registered_limit_carry_the_limit() {
        let options = EndBatchOptions::of_registered_limit(65_536);
        assert_eq!(options.stored_value_limit, 65_536);
        assert_eq!(options.effective_stored_value_limit(), 65_536);
        assert_eq!(
            options.checkout_class,
            EndBatchOptions::default().checkout_class
        );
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
                 FROM horsies.horsies_task_run_ends e \
                 JOIN horsies.horsies_error_codes c ON c.error_code_id = e.error_code_id \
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
            "SELECT octet_length(error_message) FROM horsies.horsies_task_run_ends \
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
        use crate::catalog::CodeEnum;
        use crate::core::task::error::{ContractCode, OperationalCode, OutcomeCode, RetrievalCode};
        let fx = TaskSendFixture::new().await;
        let codes: Vec<&'static str> = BuiltInCode::ALL
            .iter()
            .map(|code| code.as_str())
            .chain(OperationalCode::ALL.iter().map(|code| code.wire_value()))
            .chain(ContractCode::ALL.iter().map(|code| code.wire_value()))
            .chain(RetrievalCode::ALL.iter().map(|code| code.wire_value()))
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
    async fn drop_end_leaves_of_class(fx: &TaskSendFixture, retention_class_id: i16) {
        let pattern = format!("horsies\\_task\\_run\\_ends\\_c{retention_class_id}\\_%");
        let leaves: Vec<String> = sql::query_scalar(
            "SELECT c.relname::text FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relkind = 'r' AND c.relname LIKE $1",
        )
        .bind(pattern)
        .fetch_all(&fx.pool)
        .await
        .unwrap();
        assert!(!leaves.is_empty(), "class {retention_class_id} has leaves");
        for leaf in leaves {
            sql::raw_sql(&format!("DROP TABLE horsies.{leaf}"))
                .execute(&fx.pool)
                .await
                .unwrap();
        }
    }

    async fn live_state_of(fx: &TaskSendFixture, task_run_id: Uuid) -> Option<i16> {
        sql::query_scalar("SELECT state FROM horsies.horsies_attempt_queue WHERE task_run_id = $1")
            .bind(task_run_id)
            .fetch_optional(&fx.pool)
            .await
            .unwrap()
    }

    async fn end_rows_of(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
        sql::query_scalar(
            "SELECT count(*) FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    }

    /// An item whose retention leaf is missing answers `MissingLeaf` alone:
    /// the siblings of its batch commit, and its own live entry stays
    /// untouched (still begun, no end row, no attempt moved), so the end
    /// can be sent again once the leaf exists.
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
                EndTaskRunItemOutcome::MissingLeaf { leaf_name }
                    if leaf_name.starts_with("horsies_task_run_ends_c")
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
                "SELECT 1 FROM horsies.horsies_attempt_queue WHERE task_run_id = $1 \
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
                "SELECT 1 FROM horsies.horsies_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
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
                    sql::query_scalar(&format!("SELECT count(*) FROM horsies.{table}"))
                        .fetch_one(pool)
                        .await
                        .unwrap();
                count
            }
        };
        let outbox_before = rows_written("horsies_notice_outbox").await;
        let feed_before = rows_written("horsies_feed_pending").await;

        for relation in [
            "horsies_attempt_queue",
            "horsies_task_run_ends",
            "horsies_feed_pending",
            "horsies_notice_outbox",
        ] {
            sql::raw_sql(&format!(
                "CREATE TRIGGER fault_probe BEFORE INSERT OR DELETE ON horsies.{relation} \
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
                rows_written("horsies_notice_outbox").await,
                outbox_before,
                "{relation}"
            );
            assert_eq!(
                rows_written("horsies_feed_pending").await,
                feed_before,
                "{relation}"
            );
            sql::raw_sql(&format!("DROP TRIGGER fault_probe ON horsies.{relation}"))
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
            "UPDATE horsies.horsies_attempt_queue \
             SET begun_at = claimed_at + interval '3 seconds' \
             WHERE task_run_id = '{}'",
            fence.task_run_id
        ))
        .execute(&fx.pool)
        .await
        .unwrap();
        let (claimed_at, begun_at): (DateTime<Utc>, DateTime<Utc>) = sql::query_as(
            "SELECT claimed_at, begun_at FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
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
             FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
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
            "SELECT ended_at FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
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
            .begin(IsolationLevel::ReadCommitted, deadline)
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
                "SELECT 1 FROM horsies.horsies_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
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
                    "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
                     SELECT coalesce(max(error_code_id), 0) + 1, $1 \
                     FROM horsies.horsies_error_codes \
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
            .begin(IsolationLevel::ReadCommitted, deadline)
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
                "SELECT ended_by FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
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

        assert_eq!(truncate_utf8_to_bytes("ééé", 3), "é");
    }

    /// Ending an attempt that held a queue permit on a capped queue owes one
    /// route notice for its returned permit; ending an attempt on an uncapped
    /// queue owes no route notice.
    #[tokio::test]
    async fn a_capped_plain_task_end_owes_one_route_notice_for_its_returned_permit() {
        use crate::broker::claims::{
            begin_attempt_batch, claim_attempts, BeginAttemptItem, ClaimAttemptsRequest,
            ClaimRouteInput, SkippedTaskNameIds,
        };
        use crate::broker::registries::ExecutionMode;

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
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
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
            "SELECT queue_stripe FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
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

        sql::query("DELETE FROM horsies.horsies_notice_outbox")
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

        let notices: Vec<(String, String)> =
            sql::query_as("SELECT channel, payload FROM horsies.horsies_notice_outbox ORDER BY id")
                .fetch_all(&fx.pool)
                .await
                .expect("read outbox after capped end");
        let expected_channel = format!("horsies_route_{capped_route}");
        let route_notices: Vec<&(String, String)> = notices
            .iter()
            .filter(|(ch, _)| ch == &expected_channel)
            .collect();
        assert_eq!(
            route_notices.len(),
            1,
            "capped end must owe one route notice for its returned permit: {notices:?}"
        );
        assert_eq!(route_notices[0].1, capped_route.to_string());

        // Uncapped plain task end owes no route notice.
        let uncapped_fence = send_and_begin(&fx, "uncapped", 1, None, None).await;
        sql::query("DELETE FROM horsies.horsies_notice_outbox")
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
        let uncapped_routes: Vec<(String, String)> = sql::query_as(
            "SELECT channel, payload FROM horsies.horsies_notice_outbox \
             WHERE channel LIKE 'horsies_route_%'",
        )
        .fetch_all(&fx.pool)
        .await
        .expect("read outbox after uncapped end");
        assert!(
            uncapped_routes.is_empty(),
            "uncapped end must owe no route notice: {uncapped_routes:?}"
        );
    }

    /// Ending a workflow step task on a capped queue owes both the task route
    /// notice (for the returned permit) and the wake-up route notice (from
    /// arming the owning workflow run).
    #[tokio::test]
    async fn a_capped_workflow_step_end_owes_its_task_route_and_wake_up_route_notices() {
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
                "INSERT INTO horsies.horsies_queue_permit_pools \
                 (pool_id, permit_limit, queue_id, kind, stripe_count) VALUES (1, 2, $1, 1, 1)",
                &[&qid],
            )
            .await
            .expect("insert permit pool");
        client
            .execute(
                "INSERT INTO horsies.horsies_queue_permit_stripes \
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
                "SELECT route_id FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await
            .expect("step task route")
            .get(0);
        let held_stripe: Option<i16> = client
            .query_one(
                "SELECT queue_stripe FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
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
                 FROM horsies.horsies_claim_routes r \
                 JOIN horsies.horsies_workflow_versions v \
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
            .execute("DELETE FROM horsies.horsies_notice_outbox", &[])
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
                "SELECT channel, payload FROM horsies.horsies_notice_outbox ORDER BY id",
                &[],
            )
            .await
            .expect("read outbox")
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let task_channel = format!("horsies_route_{task_route_id}");
        let wake_up_channel = format!("horsies_route_{wake_up_route_id}");
        assert!(
            notices
                .iter()
                .any(|(ch, pl)| ch == &task_channel && pl == &task_route_id.to_string()),
            "capped step end must owe task route notice {task_channel}: {notices:?}"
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
            cause: crate::db::NotSentCause::ConnectionClosed,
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
}
