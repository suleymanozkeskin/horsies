//! 0.9.0 schedule management, firing, manual slot firing, and fire history reads.
//!
//! Covers:
//! - Code-owned schedule synchronization (`owner = 1`, [`sync_code_schedules`]):
//!   upserts declared schedules under the exclusive registry-order advisory lock
//!   (`LOCK_NS_REGISTRY_ORDER`) + ascending `horsies_schedule_state` row locks,
//!   recalculates `next_fire_at` only when `config_hash` changes, removes unlisted
//!   code-owned schedules while preserving `horsies_schedule_names` rows, and
//!   refuses names owned by data (`ScheduleNameOwnedByData`).
//! - Data-owned schedule CRUD (`owner = 2`, [`create_data_schedule`],
//!   [`update_data_schedule`], [`remove_data_schedule`]) with
//!   `horsies_operator_commands` idempotency (kinds `20`, `7`, `8`), enforcing
//!   `ScheduleOwnedByCode` on data mutation/removal of code schedules and
//!   `ScheduleWasRemoved` after removal.
//! - Inline `firing_state` pause/resume ([`pause_schedule`], [`resume_schedule`],
//!   kinds `14` and `15`), allowed for both code-owned and data-owned schedules.
//! - Multi-scheduler fire-once automatic firing ([`fire_schedule_slot`]): locks
//!   `horsies_schedule_state FOR UPDATE`, reads `horsies_schedule_definitions`
//!   after the lock, plans due slots or paused skips via `worker::scheduler::calculator`,
//!   reuses [`crate::broker::enqueue_task::apply_schedule_fire_item_on_tx`] with
//!   deterministic UUIDv7 fire IDs (`(schedule_name, fire_time)`), and records all
//!   five refused-fire causes into `horsies_schedule_fire_refusals` paired with
//!   feed event kind `10` in the same SQL statement.
//! - Manual slot firing ([`fire_schedule_now`], kind `16`, answer `3`) with
//!   pattern fire-time validation (`NotAFireTimeOfPattern`), idempotent replay
//!   (`AlreadyApplied` / `AlreadyFired`), and content mismatch refusal
//!   (`FireTimeHeldByAnotherRun`).
//! - Bounded keyset-paginated listing ([`list_schedules`], [`list_fires`]) capped
//!   at [`PAGE_MAXIMUM`] (`1,000`) with opaque `pc_...` cursors and leaf-named,
//!   `SAVEPOINT`-guarded (`42P01`-safe) task fact queries naming both PK columns.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, retention_leaf_name, RetentionClassMeta};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, one_row, query_in, query_on, query_unnamed_in,
    roll_back, RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::{
    apply_schedule_fire_item_on_tx, ScheduleFireLineage, SendItemOutcome, SendTaskError,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::RetentionFamily;
use crate::broker::repeat::{BinaryReader, PageCursorText, TextFormError, TextFormKind};
use crate::catalog::{DeployCode, InvalidCallCode, RunEndKind, TaskRunStateCode};
use crate::core::config::SchedulePattern;
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, LOCK_NS_REGISTRY_ORDER, MAX_CLIENT_CLOCK_SKEW_SECS,
    OPERATOR_REASON_MAXIMUM, PAGE_MAXIMUM, STORED_VALUE_MAXIMUM,
};
use crate::core::history::ddl::classes::class_partition_name;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::enqueue::{
    DeclaredRunLimit, PreparedTaskSend, TaskSendDeadline, TaskSendDue,
};
use crate::core::history::identity::fingerprint::{
    schedule_codec_root, schedule_task_request_digest, schedule_workflow_request_digest,
};
use crate::core::history::identity::uuid7::{is_client_uuid7, try_mint_schedule_fire_id};
use crate::core::history::periods::boundary_uuid_from_millis;
use crate::core::history::reads::{validate_page_size, PageRequestError};
use crate::core::lifecycle::AttemptQueueState;
use crate::core::task::DeadlineScope;
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, PooledConnection, SqlScript,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use crate::worker::retry::stored_max_retries;
use crate::worker::scheduler::calculator::{
    canonical_pattern_text, compute_due_slots, compute_paused_skip, initial_next_fire_at,
    is_fire_time_of_pattern, parse_schedule_pattern, parse_timezone, InvalidTimezone,
    SchedulePatternTextError, SCHEDULE_TIMEZONE_MAX_BYTES,
};
use crate::worker::scheduler::config_digest::config_digest;

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------------
// Schema codes and constants
// ---------------------------------------------------------------------------

/// `horsies_schedule_definitions.owner`: code-owned schedule.
pub const SCHEDULE_OWNER_CODE: i16 = 1;

/// `horsies_schedule_definitions.owner`: data-owned schedule.
pub const SCHEDULE_OWNER_DATA: i16 = 2;

/// `horsies_schedule_definitions.target_kind`: queued task target.
pub const SCHEDULE_TARGET_TASK: i16 = 1;

/// `horsies_schedule_definitions.target_kind`: workflow target.
pub const SCHEDULE_TARGET_WORKFLOW: i16 = 2;

/// `horsies_schedule_state.firing_state`: active / firing.
pub const SCHEDULE_FIRING_STATE_FIRING: i16 = 1;

/// `horsies_schedule_state.firing_state`: paused.
pub const SCHEDULE_FIRING_STATE_PAUSED: i16 = 2;

/// `horsies_task_runs.fired_by`: automatic scheduler tick.
pub const SCHEDULE_FIRED_BY_SCHEDULER: i16 = 1;

/// `horsies_task_runs.fired_by`: manual `fire_slot` operator command.
pub const SCHEDULE_FIRED_BY_COMMAND: i16 = 2;

/// Operator command kind (`horsies_operator_commands.kind`) for changing a data schedule.
pub const OPERATOR_COMMAND_SCHEDULE_CHANGE: i16 = 7;

/// Operator command kind (`horsies_operator_commands.kind`) for removing a data schedule.
pub const OPERATOR_COMMAND_SCHEDULE_REMOVE: i16 = 8;

/// Operator command kind (`horsies_operator_commands.kind`) for pausing a schedule.
pub const OPERATOR_COMMAND_SCHEDULE_PAUSE: i16 = 14;

/// Operator command kind (`horsies_operator_commands.kind`) for resuming a schedule.
pub const OPERATOR_COMMAND_SCHEDULE_RESUME: i16 = 15;

/// Operator command kind (`horsies_operator_commands.kind`) for manual `fire_slot`.
pub const OPERATOR_COMMAND_SCHEDULE_FIRE_SLOT: i16 = 16;

/// Operator command kind (`horsies_operator_commands.kind`) for creating a data schedule.
pub const OPERATOR_COMMAND_SCHEDULE_CREATE: i16 = 20;

/// Operator command answer (`horsies_operator_commands.answer`) for state-changing commands.
pub const OPERATOR_COMMAND_ANSWER_APPLIED: i16 = 1;

/// Operator command answer (`horsies_operator_commands.answer`) for run-creating commands.
pub const OPERATOR_COMMAND_ANSWER_RUN_CREATED: i16 = 3;

/// Feed event kind (`horsies_feed_pending`) for a refused scheduled fire.
pub const FEED_EVENT_SCHEDULE_FIRE_REFUSED: i16 = 10;

/// Default maximum slots processed per schedule in one [`fire_schedule_slot`] transaction.
pub const DEFAULT_SCHEDULE_FIRE_BATCH: usize = 32;

/// Maximum slots processed per schedule in one [`fire_schedule_slot`] transaction.
pub const MAX_SCHEDULE_FIRE_BATCH: usize = 100;

const SCHEDULE_CURSOR_VERSION: u8 = 1;
const SCHEDULE_LIST_CURSOR_LIST_TAG: u8 = 2;
const SCHEDULE_FIRES_CURSOR_LIST_TAG: u8 = 3;

const FIRE_ENTRY_KIND_FIRED: u8 = 0;
const FIRE_ENTRY_KIND_REFUSED: u8 = 1;

const FIRE_SLOT_ANSWER_DETAIL_VERSION: u8 = 1;
const FIRE_SLOT_ANSWER_DETAIL_LEN: usize = 1 + 16 + 2;

// ---------------------------------------------------------------------------
// Domain enums
// ---------------------------------------------------------------------------

/// Owner of a stored schedule definition (`horsies_schedule_definitions.owner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleOwner {
    /// Declared in application code and synchronized via registration/sync.
    Code,
    /// Created and managed via the data-owned schedule API.
    Data,
}

impl ScheduleOwner {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Code => SCHEDULE_OWNER_CODE,
            Self::Data => SCHEDULE_OWNER_DATA,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            SCHEDULE_OWNER_CODE => Some(Self::Code),
            SCHEDULE_OWNER_DATA => Some(Self::Data),
            _ => None,
        }
    }
}

/// Inline firing state stored on `horsies_schedule_state.firing_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleFiringState {
    Firing,
    Paused,
}

impl ScheduleFiringState {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Firing => SCHEDULE_FIRING_STATE_FIRING,
            Self::Paused => SCHEDULE_FIRING_STATE_PAUSED,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            SCHEDULE_FIRING_STATE_FIRING => Some(Self::Firing),
            SCHEDULE_FIRING_STATE_PAUSED => Some(Self::Paused),
            _ => None,
        }
    }
}

/// Source that created a scheduled run (`horsies_task_runs.fired_by`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleFiredBy {
    Scheduler,
    FireSlotCommand,
}

impl ScheduleFiredBy {
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::Scheduler => SCHEDULE_FIRED_BY_SCHEDULER,
            Self::FireSlotCommand => SCHEDULE_FIRED_BY_COMMAND,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            SCHEDULE_FIRED_BY_SCHEDULER => Some(Self::Scheduler),
            SCHEDULE_FIRED_BY_COMMAND => Some(Self::FireSlotCommand),
            _ => None,
        }
    }
}

/// Closed list of all 5 causes of a refused scheduled fire
/// (`horsies_schedule_fire_refusals.refusal_cause` `1..=5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScheduleRefusalCause {
    /// `1`: The partition id range covering the fire time is closed or absent.
    IdRangeClosed,
    /// `2`: The target task's `REFUSE` run limit is full.
    RunLimitFull,
    /// `3`: The target task's queue has no claim route serving its execution mode.
    QueueNotServedForTaskMode,
    /// `4`: The stored input exceeds the cluster's registered `stored_value_limit`.
    ValueOverRegisteredLimit,
    /// `5`: The fixed fire UUID is already held by a run with a different request digest.
    FireTimeHeldByAnotherRun,
}

impl ScheduleRefusalCause {
    /// All 5 refused-fire causes in schema-code order (`1..=5`).
    pub const ALL: [Self; 5] = [
        Self::IdRangeClosed,
        Self::RunLimitFull,
        Self::QueueNotServedForTaskMode,
        Self::ValueOverRegisteredLimit,
        Self::FireTimeHeldByAnotherRun,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IdRangeClosed => "ID_RANGE_CLOSED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
            Self::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
            Self::FireTimeHeldByAnotherRun => "FIRE_TIME_HELD_BY_ANOTHER_RUN",
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::IdRangeClosed => 1,
            Self::RunLimitFull => 2,
            Self::QueueNotServedForTaskMode => 3,
            Self::ValueOverRegisteredLimit => 4,
            Self::FireTimeHeldByAnotherRun => 5,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::IdRangeClosed),
            2 => Some(Self::RunLimitFull),
            3 => Some(Self::QueueNotServedForTaskMode),
            4 => Some(Self::ValueOverRegisteredLimit),
            5 => Some(Self::FireTimeHeldByAnotherRun),
            _ => None,
        }
    }
}

impl fmt::Display for ScheduleRefusalCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Target invoked whenever a schedule fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleTarget {
    Task {
        task_name: String,
        /// Optional priority override (`1..=100`); defaults to the target queue's priority.
        priority: Option<i16>,
        /// Optional positive duration after each fire time (`deadline_after > 0`, no upper cap).
        deadline_after: Option<Duration>,
    },
    Workflow {
        workflow_name: String,
    },
}

// ---------------------------------------------------------------------------
// Requests, records, cursors, and outcomes
// ---------------------------------------------------------------------------

/// One code-owned schedule declaration supplied to [`sync_code_schedules`].
#[derive(Debug, Clone)]
pub struct CodeScheduleInput {
    pub name: String,
    pub pattern: SchedulePattern,
    pub timezone: String,
    pub target: ScheduleTarget,
    /// Plain canonical input bytes (before [`ValueCodec`] wrapping).
    pub plain_input: Vec<u8>,
    pub retention_class_id: i16,
    /// Maximum newest missed slots fired per catch-up (`>= 1`, no upper cap).
    pub catch_up: i32,
}

/// Summary returned by [`sync_code_schedules`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncCodeSchedulesOutcome {
    /// Declared code-owned schedules persisted as `(name, schedule_name_id)`.
    pub upserted: Vec<(String, i32)>,
    /// Previously code-owned schedule names removed because they were absent from the list.
    pub removed: Vec<String>,
}

/// Request to create a data-owned schedule (operator command kind `20`).
#[derive(Debug, Clone)]
pub struct CreateDataScheduleRequest {
    pub name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
    pub pattern: SchedulePattern,
    pub timezone: String,
    pub target: ScheduleTarget,
    /// Plain canonical input bytes (before [`ValueCodec`] wrapping).
    pub plain_input: Vec<u8>,
    pub retention_class_id: i16,
    /// Maximum newest missed slots fired per catch-up (`>= 1`, no upper cap).
    pub catch_up: i32,
}

/// Outcome of [`create_data_schedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateDataScheduleOutcome {
    Applied {
        schedule_name_id: i32,
        next_fire_at: DateTime<Utc>,
        created_at: DateTime<Utc>,
    },
    AlreadyApplied {
        schedule_name_id: i32,
        applied_at: DateTime<Utc>,
    },
}

/// Request to update an existing data-owned schedule (operator command kind `7`).
#[derive(Debug, Clone)]
pub struct UpdateDataScheduleRequest {
    pub name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
    pub pattern: SchedulePattern,
    pub timezone: String,
    pub target: ScheduleTarget,
    /// Plain canonical input bytes (before [`ValueCodec`] wrapping).
    pub plain_input: Vec<u8>,
    pub retention_class_id: i16,
    /// Maximum newest missed slots fired per catch-up (`>= 1`, no upper cap).
    pub catch_up: i32,
}

/// Outcome of [`update_data_schedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateDataScheduleOutcome {
    Applied {
        schedule_name_id: i32,
        next_fire_at: DateTime<Utc>,
        next_fire_recalculated: bool,
    },
    AlreadyApplied {
        schedule_name_id: i32,
        applied_at: DateTime<Utc>,
    },
}

/// Request to remove a data-owned schedule (operator command kind `8`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveDataScheduleRequest {
    pub name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Outcome of [`remove_data_schedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveDataScheduleOutcome {
    Applied {
        schedule_name_id: i32,
        removed_at: DateTime<Utc>,
    },
    AlreadyApplied {
        schedule_name_id: i32,
        applied_at: DateTime<Utc>,
    },
}

/// Request to pause a code-owned or data-owned schedule (operator command kind `14`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseScheduleRequest {
    pub name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Compare-and-swap outcome of [`pause_schedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseScheduleOutcome {
    Applied {
        schedule_name_id: i32,
        paused_at: DateTime<Utc>,
    },
    AlreadyApplied {
        schedule_name_id: i32,
        applied_at: DateTime<Utc>,
    },
    AlreadyInTargetState {
        schedule_name_id: i32,
        paused_at: DateTime<Utc>,
    },
}

/// Request to resume a paused code-owned or data-owned schedule (operator command kind `15`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeScheduleRequest {
    pub name: String,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Compare-and-swap outcome of [`resume_schedule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeScheduleOutcome {
    Applied {
        schedule_name_id: i32,
        resumed_at: DateTime<Utc>,
    },
    AlreadyApplied {
        schedule_name_id: i32,
        applied_at: DateTime<Utc>,
    },
    AlreadyInTargetState {
        schedule_name_id: i32,
    },
}

/// Full schedule record joining `horsies_schedule_names`,
/// `horsies_schedule_definitions`, and `horsies_schedule_state`.
#[derive(Debug, Clone)]
pub struct ScheduleRecord {
    pub schedule_name_id: i32,
    pub name: String,
    pub owner: ScheduleOwner,
    pub firing_state: ScheduleFiringState,
    pub pattern_text: String,
    pub pattern: SchedulePattern,
    pub timezone: String,
    pub target: ScheduleTarget,
    pub retention_class_id: i16,
    pub catch_up: i32,
    pub request_digest: Uuid,
    pub config_hash: [u8; 32],
    pub command_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub next_fire_at: DateTime<Utc>,
    pub last_fire_at: Option<DateTime<Utc>>,
    pub last_fire_subject_id: Option<Uuid>,
    pub resumed_at: Option<DateTime<Utc>>,
    pub paused_at: Option<DateTime<Utc>>,
    pub pause_command_id: Option<Uuid>,
    pub fire_count: i32,
    pub skipped_since_fire: i32,
    pub updated_at: DateTime<Utc>,
}

/// Keyset pagination cursor for [`list_schedules`], encoded as `pc_...`.
///
/// Ordered ascending by `(name ASC, schedule_name_id ASC)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScheduleListCursor {
    pub name: String,
    pub schedule_name_id: i32,
}

impl ScheduleListCursor {
    pub fn to_text(&self) -> Result<String, TextFormError> {
        let name_bytes = self.name.as_bytes();
        let name_len = u32::try_from(name_bytes.len()).map_err(|_| TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason: "schedule name length overflow",
        })?;
        let mut payload = Vec::with_capacity(2 + 4 + 4 + name_bytes.len());
        payload.push(SCHEDULE_CURSOR_VERSION);
        payload.push(SCHEDULE_LIST_CURSOR_LIST_TAG);
        payload.extend_from_slice(&self.schedule_name_id.to_be_bytes());
        payload.extend_from_slice(&name_len.to_be_bytes());
        payload.extend_from_slice(name_bytes);
        PageCursorText(payload).to_text()
    }

    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "schedule list cursor version must be >= 1",
            }
            .into());
        }
        if version > SCHEDULE_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        let list_tag = reader.read_u8()?;
        if list_tag != SCHEDULE_LIST_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let schedule_name_id = reader.read_i32()?;
        let name = reader.read_string()?;
        reader.finish()?;
        Ok(Self {
            name,
            schedule_name_id,
        })
    }
}

/// Request for one page of live schedules (`size` in `1..=PAGE_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleListPageRequest {
    pub size: usize,
    pub after: Option<ScheduleListCursor>,
    pub owner: Option<ScheduleOwner>,
    pub firing_state: Option<ScheduleFiringState>,
}

impl ScheduleListPageRequest {
    pub fn first(size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: None,
            owner: None,
            firing_state: None,
        })
    }

    pub fn after(cursor: ScheduleListCursor, size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: Some(cursor),
            owner: None,
            firing_state: None,
        })
    }

    pub fn with_owner(mut self, owner: ScheduleOwner) -> Self {
        self.owner = Some(owner);
        self
    }

    pub fn with_firing_state(mut self, firing_state: ScheduleFiringState) -> Self {
        self.firing_state = Some(firing_state);
        self
    }
}

/// One page of live schedules returned by [`list_schedules`].
#[derive(Debug, Clone)]
pub struct ScheduleListPage {
    pub entries: Vec<ScheduleRecord>,
    pub next_cursor: Option<ScheduleListCursor>,
    pub has_more: bool,
}

/// Outcome of one slot evaluated inside [`fire_schedule_slot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireSlotOutcome {
    /// A new task run was inserted and enqueued.
    Fired {
        fire_time: DateTime<Utc>,
        task_run_id: Uuid,
        skipped_before: i32,
        route_id: i32,
    },
    /// The slot's fixed `fire_id` already existed with the same `request_digest`.
    AlreadyFired {
        fire_time: DateTime<Utc>,
        task_run_id: Uuid,
    },
    /// The slot could not be fired; a row in `horsies_schedule_fire_refusals` and
    /// feed event kind `10` were committed.
    Refused {
        fire_time: DateTime<Utc>,
        cause: ScheduleRefusalCause,
        skipped_before: i32,
        refused_at: DateTime<Utc>,
    },
}

/// Outcome of one [`fire_schedule_slot`] transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FireScheduleSlotOutcome {
    /// Schedule was removed concurrently before the row lock was taken.
    NotFoundOrRemoved,
    /// Locked `next_fire_at` is strictly in the future (another scheduler already advanced it).
    NotDueYet { next_fire_at: DateTime<Utc> },
    /// Schedule was paused (`firing_state = 2`); elapsed slots were counted as skipped.
    PausedSkipped {
        skipped: i32,
        next_fire_at: DateTime<Utc>,
    },
    /// Schedule was active and due; emitted slots and advanced `next_fire_at`.
    Processed {
        slots: Vec<FireSlotOutcome>,
        skipped_without_fire: i32,
        next_fire_at: DateTime<Utc>,
        has_more_due: bool,
    },
}

/// Request to manually fire a specific pattern slot of a schedule
/// (operator command kind `16`, answer `3`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FireScheduleNowRequest {
    pub name: String,
    pub fire_time: DateTime<Utc>,
    pub command_id: Uuid,
    pub operator_reason: String,
}

/// Outcome of [`fire_schedule_now`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireScheduleNowOutcome {
    /// A new task run was created for `fire_time` and operator command kind `16` was recorded.
    Fired {
        schedule_name_id: i32,
        fire_time: DateTime<Utc>,
        task_run_id: Uuid,
        route_id: i32,
    },
    /// This `command_id` had already fired the slot earlier.
    AlreadyApplied {
        schedule_name_id: i32,
        task_run_id: Uuid,
        applied_at: DateTime<Utc>,
    },
    /// Another fire already created the run with the same `request_digest`; no operator
    /// command row was written.
    AlreadyFired {
        schedule_name_id: i32,
        fire_time: DateTime<Utc>,
        task_run_id: Uuid,
    },
}

/// Keyset pagination cursor for [`list_fires`], encoded as `pc_...`.
///
/// Ordered descending by `fire_time DESC`, then `entry_kind ASC` (`0` = fired run,
/// `1` = refused fire), then `run_id DESC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScheduleFiresCursor {
    pub fire_time: DateTime<Utc>,
    pub entry_kind: u8,
    pub run_id: Uuid,
}

impl ScheduleFiresCursor {
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = Vec::with_capacity(2 + 8 + 1 + 16);
        payload.push(SCHEDULE_CURSOR_VERSION);
        payload.push(SCHEDULE_FIRES_CURSOR_LIST_TAG);
        payload.extend_from_slice(&self.fire_time.timestamp_micros().to_be_bytes());
        payload.push(self.entry_kind);
        payload.extend_from_slice(self.run_id.as_bytes());
        PageCursorText(payload).to_text()
    }

    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "schedule fires cursor version must be >= 1",
            }
            .into());
        }
        if version > SCHEDULE_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        let list_tag = reader.read_u8()?;
        if list_tag != SCHEDULE_FIRES_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let fire_time = reader.read_timestamp()?;
        let entry_kind = reader.read_u8()?;
        if entry_kind > FIRE_ENTRY_KIND_REFUSED {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "invalid schedule fires cursor entry kind",
            }
            .into());
        }
        let run_id = reader.read_uuid()?;
        reader.finish()?;
        Ok(Self {
            fire_time,
            entry_kind,
            run_id,
        })
    }
}

/// Request for one page of fired runs and refused fires of a schedule
/// (`size` in `1..=PAGE_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFiresPageRequest {
    pub schedule_name: String,
    pub size: usize,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub after: Option<ScheduleFiresCursor>,
}

impl ScheduleFiresPageRequest {
    pub fn first(schedule_name: impl Into<String>, size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            schedule_name: schedule_name.into(),
            size,
            from: None,
            to: None,
            after: None,
        })
    }

    pub fn after(
        schedule_name: impl Into<String>,
        cursor: ScheduleFiresCursor,
        size: usize,
    ) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            schedule_name: schedule_name.into(),
            size,
            from: None,
            to: None,
            after: Some(cursor),
        })
    }

    pub fn with_window(mut self, from: Option<DateTime<Utc>>, to: Option<DateTime<Utc>>) -> Self {
        self.from = from;
        self.to = to;
        self
    }
}

/// Discriminated payload of one [`ScheduleFireEntry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleFireEntryKind {
    FiredRun {
        task_run_id: Uuid,
        retention_class_id: i16,
        task_name_id: i32,
        task_name: String,
        fired_by: ScheduleFiredBy,
        fire_command_id: Option<Uuid>,
        skipped_before: i32,
        sent_at: DateTime<Utc>,
        state_code: TaskRunStateCode,
        end_outcome: Option<RunEndKind>,
        ended_at: Option<DateTime<Utc>>,
    },
    Refused {
        cause: ScheduleRefusalCause,
        refused_at: DateTime<Utc>,
        skipped_before: i32,
    },
}

/// One entry in a schedule's merged fire history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFireEntry {
    pub fire_time: DateTime<Utc>,
    pub kind: ScheduleFireEntryKind,
}

impl ScheduleFireEntry {
    fn sort_key(&self) -> (Reverse<DateTime<Utc>>, u8, Reverse<Uuid>) {
        match &self.kind {
            ScheduleFireEntryKind::FiredRun { task_run_id, .. } => (
                Reverse(self.fire_time),
                FIRE_ENTRY_KIND_FIRED,
                Reverse(*task_run_id),
            ),
            ScheduleFireEntryKind::Refused { .. } => (
                Reverse(self.fire_time),
                FIRE_ENTRY_KIND_REFUSED,
                Reverse(Uuid::nil()),
            ),
        }
    }

    fn cursor(&self) -> ScheduleFiresCursor {
        match &self.kind {
            ScheduleFireEntryKind::FiredRun { task_run_id, .. } => ScheduleFiresCursor {
                fire_time: self.fire_time,
                entry_kind: FIRE_ENTRY_KIND_FIRED,
                run_id: *task_run_id,
            },
            ScheduleFireEntryKind::Refused { .. } => ScheduleFiresCursor {
                fire_time: self.fire_time,
                entry_kind: FIRE_ENTRY_KIND_REFUSED,
                run_id: Uuid::nil(),
            },
        }
    }
}

/// One page of merged fired runs and refused fires returned by [`list_fires`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFiresPage {
    pub schedule_name_id: i32,
    pub entries: Vec<ScheduleFireEntry>,
    pub next_cursor: Option<ScheduleFiresCursor>,
    pub has_more: bool,
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Typed failure or refusal returned by schedule operations.
#[derive(Debug, thiserror::Error)]
pub enum ScheduleError {
    #[error("schedule name {name:?} must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidScheduleName { name: String },

    #[error("duplicate schedule name {name:?} in code-owned schedule sync list")]
    DuplicateScheduleName { name: String },

    #[error(
        "operator reason must be 1..={OPERATOR_REASON_MAXIMUM} UTF-8 bytes, got {actual_bytes}"
    )]
    InvalidOperatorReason { actual_bytes: usize },

    #[error("command_id {command_id} must be a valid client UUIDv7")]
    InvalidCommandId { command_id: Uuid },

    #[error("invalid schedule pattern: {reason}")]
    InvalidPattern { reason: String },

    #[error("invalid schedule timezone {timezone:?}: {reason}")]
    InvalidTimezone { timezone: String, reason: String },

    #[error("schedule catch_up {catch_up} must be >= 1")]
    InvalidCatchUp { catch_up: i32 },

    #[error("schedule priority {priority} must be within 1..=100")]
    InvalidPriority { priority: i16 },

    #[error(
        "schedule deadline_after must be strictly greater than zero and fit PostgreSQL interval"
    )]
    InvalidDeadlineAfter,

    #[error("retention_class_id {retention_class_id} must be positive")]
    InvalidRetentionClassId { retention_class_id: i16 },

    #[error("schedule {name:?} has no computable next fire time for its pattern")]
    NoComputableNextFire { name: String },

    #[error("schedule {name:?} is not registered")]
    ScheduleNotRegistered { name: String },

    #[error("schedule {name:?} was removed")]
    ScheduleWasRemoved { name: String },

    #[error("schedule {name:?} is owned by code and cannot be mutated or removed via data API")]
    ScheduleOwnedByCode { name: String },

    #[error("schedule {name:?} is already owned by data and cannot be claimed by code sync")]
    ScheduleNameOwnedByData { name: String },

    #[error("schedule name {name:?} is already taken (owner: {existing_owner:?})")]
    ScheduleNameTaken {
        name: String,
        existing_owner: ScheduleOwner,
    },

    #[error("schedule target {target_name:?} is not registered or not a valid target")]
    ScheduleTargetNotRegistered { target_name: String },

    #[error("retention class {retention_class_id} is not registered for this target family")]
    RetentionClassNotRegistered { retention_class_id: i16 },

    #[error(
        "stored schedule input of {actual_bytes} bytes exceeds registered limit of {limit_bytes} bytes"
    )]
    ValueOverRegisteredLimit {
        actual_bytes: usize,
        limit_bytes: usize,
    },

    #[error("fire time {fire_time} is not a valid fire time of schedule {name:?} pattern")]
    NotAFireTimeOfPattern {
        name: String,
        fire_time: DateTime<Utc>,
    },

    #[error(
        "fire time {fire_time} of schedule {name:?} is already held by run {existing_task_run_id} \
         with a different request digest"
    )]
    FireTimeHeldByAnotherRun {
        name: String,
        fire_time: DateTime<Utc>,
        existing_task_run_id: Uuid,
    },

    #[error("partition id range for fire time {fire_time} of schedule {name:?} is not open")]
    IdRangeClosed {
        name: String,
        fire_time: DateTime<Utc>,
    },

    #[error("run limit {limit_name:?} is full for schedule {name:?} at {fire_time}")]
    RunLimitFull {
        name: String,
        fire_time: DateTime<Utc>,
        limit_name: String,
    },

    #[error("target queue is not served for task mode on schedule {name:?} at {fire_time}")]
    QueueNotServedForTaskMode {
        name: String,
        fire_time: DateTime<Utc>,
    },

    #[error(
        "operator command_id {command_id} already recorded for kind {stored_kind} subject {stored_subject:?}"
    )]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<i32>,
    },

    #[error(
        "operator command record for {command_id} was swept before {deleted_below} \
         (request record lost to retention)"
    )]
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },

    #[error("workflow-targeted schedule {name:?} firing is not supported yet")]
    WorkflowTargetNotSupported { name: String },

    #[error(
        "task {task_name:?} uses an InputField run limit, which cannot be fired from an opaque \
         stored schedule input"
    )]
    InputFieldRunLimitNotSupported { task_name: String },

    #[error(transparent)]
    Page(#[from] PageRequestError),

    #[error("value codec error: {0}")]
    Codec(#[from] ValueCodecError),

    #[error("transaction commit outcome unknown after `{statement}`: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        #[source]
        source: StatementFailure,
    },

    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl ScheduleError {
    /// Closed invalid-call catalog code when this error is a caller validation refusal.
    pub const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            Self::InvalidScheduleName { .. } | Self::InvalidOperatorReason { .. } => {
                Some(InvalidCallCode::TextSizeOutOfRange)
            }
            Self::DuplicateScheduleName { .. } => Some(InvalidCallCode::NameInvalid),
            Self::InvalidCommandId { .. } | Self::InvalidPattern { .. } => {
                Some(InvalidCallCode::TextFormMalformed)
            }
            Self::InvalidTimezone { .. } => Some(InvalidCallCode::TimeZoneMissing),
            Self::InvalidCatchUp { .. } | Self::InvalidPriority { .. } => {
                Some(InvalidCallCode::CountOutOfRange)
            }
            Self::InvalidDeadlineAfter => Some(InvalidCallCode::DurationOutOfRange),
            Self::InvalidRetentionClassId { .. } => Some(InvalidCallCode::CountOutOfRange),
            Self::NotAFireTimeOfPattern { .. } => Some(InvalidCallCode::NotAFireTimeOfPattern),
            Self::Page(p) => Some(p.invalid_call_code()),
            _ => None,
        }
    }

    /// Closed deploy catalog code when this error reflects a deployment/registry problem.
    pub const fn deploy_code(&self) -> Option<DeployCode> {
        match self {
            Self::ScheduleNotRegistered { .. } => Some(DeployCode::ScheduleNotRegistered),
            Self::ScheduleTargetNotRegistered { .. } => {
                Some(DeployCode::ScheduleTargetNotRegistered)
            }
            Self::RetentionClassNotRegistered { .. } => {
                Some(DeployCode::RetentionClassNotRegistered)
            }
            Self::ValueOverRegisteredLimit { .. } => Some(DeployCode::ValueOverRegisteredLimit),
            Self::QueueNotServedForTaskMode { .. } => Some(DeployCode::QueueNotServedForTaskMode),
            Self::Codec(c) => c.deploy_code(),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Prepared SQL statements
// ---------------------------------------------------------------------------

static SCHEDULE_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("schedules_checkout", "SELECT 1", &[]);

static ACQUIRE_REGISTRY_ORDER_LOCK: TypedStatement = TypedStatement::new(
    "schedules_acquire_registry_order_lock",
    "SELECT pg_advisory_xact_lock($1, 0)",
    &[ParameterType::Int4],
);

static READ_CLOCK_AND_VALUE_LIMIT: TypedStatement = TypedStatement::new(
    "schedules_read_clock_and_value_limit",
    "SELECT \
         horsies_now() AS db_now, \
         (SELECT stored_value_limit FROM horsies_cluster_settings LIMIT 1) AS stored_value_limit",
    &[],
);

static LOCK_ALL_SCHEDULE_STATES_ASC: TypedStatement = TypedStatement::new(
    "schedules_lock_all_states_asc",
    "SELECT schedule_name_id \
     FROM horsies_schedule_state \
     ORDER BY schedule_name_id ASC \
     FOR UPDATE",
    &[],
);

static LOOKUP_SCHEDULE_NAME: TypedStatement = TypedStatement::new(
    "schedules_lookup_name",
    "SELECT schedule_name_id FROM horsies_schedule_names WHERE name = $1",
    &[ParameterType::Text],
);

static LOOKUP_SCHEDULE_NAME_BY_ID: TypedStatement = TypedStatement::new(
    "schedules_lookup_name_by_id",
    "SELECT name FROM horsies_schedule_names WHERE schedule_name_id = $1",
    &[ParameterType::Int4],
);

static NEXT_SCHEDULE_NAME_ID: TypedStatement = TypedStatement::new(
    "schedules_next_name_id",
    "SELECT COALESCE(MAX(schedule_name_id), 0) + 1 AS next_id FROM horsies_schedule_names",
    &[],
);

static INSERT_SCHEDULE_NAME: TypedStatement = TypedStatement::new(
    "schedules_insert_name",
    "INSERT INTO horsies_schedule_names (schedule_name_id, name) VALUES ($1, $2)",
    &[ParameterType::Int4, ParameterType::Text],
);

static LOOKUP_SCHEDULE_OWNER: TypedStatement = TypedStatement::new(
    "schedules_lookup_owner",
    "SELECT owner FROM horsies_schedule_definitions WHERE schedule_name_id = $1",
    &[ParameterType::Int4],
);

static LOOKUP_TASK_TARGET: TypedStatement = TypedStatement::new(
    "schedules_lookup_task_target",
    "SELECT task_name_id, kind FROM horsies_task_names WHERE name = $1",
    &[ParameterType::Text],
);

static LOOKUP_WORKFLOW_TARGET: TypedStatement = TypedStatement::new(
    "schedules_lookup_workflow_target",
    "SELECT workflow_id FROM horsies_workflows WHERE name = $1",
    &[ParameterType::Text],
);

static CHECK_RETENTION_CLASS_FAMILY: TypedStatement = TypedStatement::new(
    "schedules_check_retention_class_family",
    "SELECT family FROM horsies_retention_classes WHERE retention_class_id = $1",
    &[ParameterType::Int2],
);

static UPSERT_CODE_SCHEDULE_DEFINITION: TypedStatement = TypedStatement::new(
    "schedules_upsert_code_definition",
    "INSERT INTO horsies_schedule_definitions ( \
         schedule_name_id, command_id, request_digest, created_at, deadline_after, \
         task_name_id, workflow_id, catch_up, priority, retention_class_id, \
         owner, target_kind, input, pattern, time_zone \
     ) VALUES ( \
         $1, NULL, $2, $3, \
         CASE WHEN $4::bigint IS NULL THEN NULL \
              ELSE ($4::bigint * interval '1 microsecond') \
         END, \
         $5, $6, $7, $8, $9, \
         1::smallint, $10, $11, $12, $13 \
     ) \
     ON CONFLICT (schedule_name_id) DO UPDATE SET \
         request_digest = EXCLUDED.request_digest, \
         deadline_after = EXCLUDED.deadline_after, \
         task_name_id = EXCLUDED.task_name_id, \
         workflow_id = EXCLUDED.workflow_id, \
         catch_up = EXCLUDED.catch_up, \
         priority = EXCLUDED.priority, \
         retention_class_id = EXCLUDED.retention_class_id, \
         target_kind = EXCLUDED.target_kind, \
         input = EXCLUDED.input, \
         pattern = EXCLUDED.pattern, \
         time_zone = EXCLUDED.time_zone \
     WHERE horsies_schedule_definitions.owner = 1",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

static INSERT_DATA_SCHEDULE_DEFINITION: TypedStatement = TypedStatement::new(
    "schedules_insert_data_definition",
    "INSERT INTO horsies_schedule_definitions ( \
         schedule_name_id, command_id, request_digest, created_at, deadline_after, \
         task_name_id, workflow_id, catch_up, priority, retention_class_id, \
         owner, target_kind, input, pattern, time_zone \
     ) VALUES ( \
         $1, $2, $3, $4, \
         CASE WHEN $5::bigint IS NULL THEN NULL \
              ELSE ($5::bigint * interval '1 microsecond') \
         END, \
         $6, $7, $8, $9, $10, \
         2::smallint, $11, $12, $13, $14 \
     )",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

static UPDATE_DATA_SCHEDULE_DEFINITION: TypedStatement = TypedStatement::new(
    "schedules_update_data_definition",
    "UPDATE horsies_schedule_definitions \
     SET request_digest = $2, \
         deadline_after = CASE WHEN $3::bigint IS NULL THEN NULL \
                               ELSE ($3::bigint * interval '1 microsecond') \
                          END, \
         task_name_id = $4, \
         workflow_id = $5, \
         catch_up = $6, \
         priority = $7, \
         retention_class_id = $8, \
         target_kind = $9, \
         input = $10, \
         pattern = $11, \
         time_zone = $12 \
     WHERE schedule_name_id = $1 \
       AND owner = 2",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

static INSERT_SCHEDULE_STATE: TypedStatement = TypedStatement::new(
    "schedules_insert_state",
    "INSERT INTO horsies_schedule_state ( \
         schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at, \
         last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, \
         firing_state, config_hash, updated_at \
     ) VALUES ( \
         $1, $2, NULL, NULL, NULL, \
         NULL, NULL, 0, 0, \
         1::smallint, $3, $4 \
     )",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Bytea,
        ParameterType::Timestamptz,
    ],
);

static READ_SCHEDULE_CONFIG_HASH: TypedStatement = TypedStatement::new(
    "schedules_read_config_hash",
    "SELECT config_hash FROM horsies_schedule_state WHERE schedule_name_id = $1",
    &[ParameterType::Int4],
);

static UPDATE_SCHEDULE_STATE_CONFIG_CHANGE: TypedStatement = TypedStatement::new(
    "schedules_update_state_config_change",
    "UPDATE horsies_schedule_state \
     SET next_fire_at = $2, config_hash = $3, updated_at = $4 \
     WHERE schedule_name_id = $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Bytea,
        ParameterType::Timestamptz,
    ],
);

static LIST_UNLISTED_CODE_SCHEDULES: TypedStatement = TypedStatement::new(
    "schedules_list_unlisted_code",
    "SELECT d.schedule_name_id, n.name \
     FROM horsies_schedule_definitions d \
     JOIN horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
     WHERE d.owner = 1 \
       AND d.schedule_name_id <> ALL($1::int4[]) \
     ORDER BY d.schedule_name_id ASC",
    &[ParameterType::Int4Array],
);

static DELETE_UNLISTED_CODE_STATES: TypedStatement = TypedStatement::new(
    "schedules_delete_unlisted_code_states",
    "DELETE FROM horsies_schedule_state \
     WHERE schedule_name_id = ANY($1::int4[])",
    &[ParameterType::Int4Array],
);

static DELETE_UNLISTED_CODE_DEFINITIONS: TypedStatement = TypedStatement::new(
    "schedules_delete_unlisted_code_definitions",
    "DELETE FROM horsies_schedule_definitions \
     WHERE owner = 1 \
       AND schedule_name_id = ANY($1::int4[])",
    &[ParameterType::Int4Array],
);

static LOCK_SCHEDULE_STATE_FOR_UPDATE: TypedStatement = TypedStatement::new(
    "schedules_lock_state_for_update",
    "SELECT \
         next_fire_at, \
         last_fire_at, \
         resumed_at, \
         paused_at, \
         last_fire_subject_id, \
         pause_command_id, \
         fire_count, \
         skipped_since_fire, \
         firing_state, \
         config_hash, \
         updated_at, \
         horsies_now() AS db_now \
     FROM horsies_schedule_state \
     WHERE schedule_name_id = $1 \
     FOR UPDATE",
    &[ParameterType::Int4],
);

static READ_SCHEDULE_DEFINITION_BY_ID: TypedStatement = TypedStatement::new(
    "schedules_read_definition_by_id",
    "SELECT \
         n.name, \
         d.owner, \
         d.target_kind, \
         d.task_name_id, \
         tn.name AS task_name, \
         d.workflow_id, \
         w.name AS workflow_name, \
         d.priority, \
         CASE WHEN d.deadline_after IS NULL THEN NULL \
              ELSE ROUND(EXTRACT(EPOCH FROM d.deadline_after) * 1000000)::bigint \
         END AS deadline_after_us, \
         d.catch_up, \
         d.retention_class_id, \
         d.request_digest, \
         d.input, \
         d.pattern, \
         d.time_zone, \
         d.command_id, \
         d.created_at \
     FROM horsies_schedule_definitions d \
     JOIN horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
     LEFT JOIN horsies_task_names tn ON tn.task_name_id = d.task_name_id \
     LEFT JOIN horsies_workflows w ON w.workflow_id = d.workflow_id \
     WHERE d.schedule_name_id = $1",
    &[ParameterType::Int4],
);

static DELETE_SCHEDULE_STATE_BY_ID: TypedStatement = TypedStatement::new(
    "schedules_delete_state_by_id",
    "DELETE FROM horsies_schedule_state WHERE schedule_name_id = $1",
    &[ParameterType::Int4],
);

static DELETE_SCHEDULE_DEFINITION_BY_ID: TypedStatement = TypedStatement::new(
    "schedules_delete_definition_by_id",
    "DELETE FROM horsies_schedule_definitions WHERE schedule_name_id = $1 AND owner = 2",
    &[ParameterType::Int4],
);

static PAUSE_SCHEDULE_STATE: TypedStatement = TypedStatement::new(
    "schedules_pause_state",
    "UPDATE horsies_schedule_state \
     SET firing_state = 2::smallint, \
         paused_at = horsies_now(), \
         pause_command_id = $2, \
         updated_at = horsies_now() \
     WHERE schedule_name_id = $1 \
     RETURNING paused_at",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static RESUME_SCHEDULE_STATE: TypedStatement = TypedStatement::new(
    "schedules_resume_state",
    "UPDATE horsies_schedule_state \
     SET firing_state = 1::smallint, \
         paused_at = NULL, \
         pause_command_id = NULL, \
         resumed_at = horsies_clock_timestamp(), \
         updated_at = horsies_now() \
     WHERE schedule_name_id = $1 \
     RETURNING resumed_at",
    &[ParameterType::Int4],
);

static PROBE_SCHEDULE_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "schedules_probe_operator_command",
    "SELECT \
         c.command_id, \
         c.kind, \
         c.subject_number, \
         c.applied_at, \
         c.answer, \
         c.answer_detail, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             horsies_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN horsies_operator_commands c ON c.command_id = $1 \
     LEFT JOIN horsies_sweep_marks m ON m.record_kind = 2",
    &[ParameterType::Uuid, ParameterType::Int8],
);

static INSERT_SCHEDULE_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "schedules_insert_operator_command",
    "INSERT INTO horsies_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) VALUES ( \
         $1, NULL, NULL, $2, $3, \
         NULL, $4, $5, $6, $7 \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "schedules_commit_waits_for_replication",
    "SELECT horsies_commit_waits_for_replication()",
    &[],
);

static READ_SCHEDULE_RECORD_BY_NAME: TypedStatement = TypedStatement::new(
    "schedules_read_record_by_name",
    "SELECT \
         n.schedule_name_id, \
         n.name, \
         d.owner, \
         d.target_kind, \
         tn.name AS task_name, \
         w.name AS workflow_name, \
         d.priority, \
         CASE WHEN d.deadline_after IS NULL THEN NULL \
              ELSE ROUND(EXTRACT(EPOCH FROM d.deadline_after) * 1000000)::bigint \
         END AS deadline_after_us, \
         d.catch_up, \
         d.retention_class_id, \
         d.request_digest, \
         d.pattern, \
         d.time_zone, \
         d.command_id, \
         d.created_at, \
         s.firing_state, \
         s.next_fire_at, \
         s.last_fire_at, \
         s.last_fire_subject_id, \
         s.resumed_at, \
         s.paused_at, \
         s.pause_command_id, \
         s.fire_count, \
         s.skipped_since_fire, \
         s.config_hash, \
         s.updated_at \
     FROM horsies_schedule_names n \
     JOIN horsies_schedule_definitions d ON d.schedule_name_id = n.schedule_name_id \
     JOIN horsies_schedule_state s ON s.schedule_name_id = n.schedule_name_id \
     LEFT JOIN horsies_task_names tn ON tn.task_name_id = d.task_name_id \
     LEFT JOIN horsies_workflows w ON w.workflow_id = d.workflow_id \
     WHERE n.name = $1",
    &[ParameterType::Text],
);

static LIST_SCHEDULES_PAGE: TypedStatement = TypedStatement::new(
    "schedules_list_page",
    "SELECT \
         n.schedule_name_id, \
         n.name, \
         d.owner, \
         d.target_kind, \
         tn.name AS task_name, \
         w.name AS workflow_name, \
         d.priority, \
         CASE WHEN d.deadline_after IS NULL THEN NULL \
              ELSE ROUND(EXTRACT(EPOCH FROM d.deadline_after) * 1000000)::bigint \
         END AS deadline_after_us, \
         d.catch_up, \
         d.retention_class_id, \
         d.request_digest, \
         d.pattern, \
         d.time_zone, \
         d.command_id, \
         d.created_at, \
         s.firing_state, \
         s.next_fire_at, \
         s.last_fire_at, \
         s.last_fire_subject_id, \
         s.resumed_at, \
         s.paused_at, \
         s.pause_command_id, \
         s.fire_count, \
         s.skipped_since_fire, \
         s.config_hash, \
         s.updated_at \
     FROM horsies_schedule_names n \
     JOIN horsies_schedule_definitions d ON d.schedule_name_id = n.schedule_name_id \
     JOIN horsies_schedule_state s ON s.schedule_name_id = n.schedule_name_id \
     LEFT JOIN horsies_task_names tn ON tn.task_name_id = d.task_name_id \
     LEFT JOIN horsies_workflows w ON w.workflow_id = d.workflow_id \
     WHERE ($1::smallint IS NULL OR d.owner = $1) \
       AND ($2::smallint IS NULL OR s.firing_state = $2) \
       AND ($3::text IS NULL OR (n.name, n.schedule_name_id) > ($3, $4)) \
     ORDER BY n.name ASC, n.schedule_name_id ASC \
     LIMIT $5",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static LOAD_TASK_FIRE_METADATA: TypedStatement = TypedStatement::new(
    "schedules_load_task_fire_metadata",
    "SELECT \
         tn.name AS task_name, \
         q.priority AS queue_priority, \
         o.options AS task_options, \
         tn.run_limit_id, \
         tn.run_limit_scope, \
         rl.name AS run_limit_name \
     FROM horsies_task_names tn \
     JOIN horsies_queues q ON q.queue_id = tn.queue_id \
     JOIN horsies_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN horsies_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     WHERE tn.task_name_id = $1 \
       AND tn.kind = 1",
    &[ParameterType::Int4],
);

static LOAD_TASK_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "schedules_load_task_retention_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM horsies_retention_classes \
     WHERE family = 1 \
     ORDER BY retention_class_id ASC",
    &[],
);

static LOAD_TASK_PERIOD_LEAVES: TypedStatement = TypedStatement::new(
    "schedules_load_task_period_leaves",
    "SELECT \
         p.retention_class_id, \
         rc.leaf_days, \
         horsies_uuid_time(p.lower_id) AS lower_at, \
         p.lower_id, \
         p.upper_id \
     FROM horsies_partition_ranges p \
     JOIN horsies_retention_classes rc ON rc.retention_class_id = p.retention_class_id \
     WHERE rc.family = 1 \
       AND rc.kind = 1 \
       AND p.state IN (1, 2, 5) \
     ORDER BY p.lower_id DESC, p.retention_class_id DESC",
    &[],
);

static INSERT_SCHEDULE_FIRE_REFUSAL_AND_FEED: TypedStatement = TypedStatement::new(
    "schedules_insert_fire_refusal_and_feed",
    "WITH inserted AS ( \
         INSERT INTO horsies_schedule_fire_refusals ( \
             fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause \
         ) VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (schedule_name_id, fire_time) DO NOTHING \
         RETURNING fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause \
     ) \
     INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             horsies_feed_event( \
                 10::smallint, \
                 NULL::uuid, \
                 NULL::uuid, \
                 i.refusal_cause, \
                 NULL::smallint, \
                 i.schedule_name_id::bigint, \
                 i.fire_time, \
                 timestamptz_send(i.refused_at) || int4send(i.skipped_before), \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.fire_time \
         ) \
     FROM inserted i \
     HAVING count(*) > 0",
    &[
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int2,
    ],
);

static UPDATE_SCHEDULE_STATE_AFTER_SKIP: TypedStatement = TypedStatement::new(
    "schedules_update_state_after_skip",
    "UPDATE horsies_schedule_state \
     SET next_fire_at = $2, \
         skipped_since_fire = $3, \
         updated_at = $4 \
     WHERE schedule_name_id = $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Timestamptz,
    ],
);

static UPDATE_SCHEDULE_STATE_AFTER_FIRE: TypedStatement = TypedStatement::new(
    "schedules_update_state_after_fire",
    "UPDATE horsies_schedule_state \
     SET next_fire_at = $2, \
         last_fire_at = $3, \
         last_fire_subject_id = $4, \
         fire_count = $5, \
         skipped_since_fire = $6, \
         updated_at = $7 \
     WHERE schedule_name_id = $1",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Timestamptz,
    ],
);

static LIST_SCHEDULE_FIRE_REFUSALS: TypedStatement = TypedStatement::new(
    "schedules_list_fire_refusals",
    "SELECT fire_time, refused_at, skipped_before, refusal_cause \
     FROM horsies_schedule_fire_refusals \
     WHERE schedule_name_id = $1 \
       AND ($2::timestamptz IS NULL OR fire_time >= $2) \
       AND ($3::timestamptz IS NULL OR fire_time <= $3) \
       AND ($4::timestamptz IS NULL OR fire_time < $4) \
     ORDER BY fire_time DESC \
     LIMIT $5",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Int8,
    ],
);

static SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "schedules_savepoint_leaf_probe",
    "SAVEPOINT horsies_sched_leaf",
);
static RELEASE_SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "schedules_release_savepoint_leaf_probe",
    "RELEASE SAVEPOINT horsies_sched_leaf",
);
static ROLLBACK_SAVEPOINT_LEAF_PROBE: SqlScript = SqlScript::new(
    "schedules_rollback_savepoint_leaf_probe",
    "ROLLBACK TO SAVEPOINT horsies_sched_leaf",
);

static SAVEPOINT_FIRE_SLOT: SqlScript = SqlScript::new(
    "schedules_savepoint_fire_slot",
    "SAVEPOINT horsies_sched_fire_slot",
);
static RELEASE_SAVEPOINT_FIRE_SLOT: SqlScript = SqlScript::new(
    "schedules_release_savepoint_fire_slot",
    "RELEASE SAVEPOINT horsies_sched_fire_slot",
);
static ROLLBACK_SAVEPOINT_FIRE_SLOT: SqlScript = SqlScript::new(
    "schedules_rollback_savepoint_fire_slot",
    "ROLLBACK TO SAVEPOINT horsies_sched_fire_slot",
);

// ---------------------------------------------------------------------------
// Validation & preparation helpers
// ---------------------------------------------------------------------------

fn validate_schedule_name(name: &str) -> Result<(), ScheduleError> {
    if name.is_empty() || name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(ScheduleError::InvalidScheduleName {
            name: name.to_owned(),
        });
    }
    Ok(())
}

fn validate_operator_command_fields(
    name: &str,
    command_id: Uuid,
    operator_reason: &str,
) -> Result<(), ScheduleError> {
    validate_schedule_name(name)?;
    if operator_reason.is_empty() || operator_reason.len() > OPERATOR_REASON_MAXIMUM {
        return Err(ScheduleError::InvalidOperatorReason {
            actual_bytes: operator_reason.len(),
        });
    }
    if !is_client_uuid7(command_id) {
        return Err(ScheduleError::InvalidCommandId { command_id });
    }
    Ok(())
}

fn duration_to_positive_micros(d: Duration) -> Result<i64, ScheduleError> {
    if d.is_zero() {
        return Err(ScheduleError::InvalidDeadlineAfter);
    }
    let micros = d.as_micros();
    let Ok(micros_i64) = i64::try_from(micros) else {
        return Err(ScheduleError::InvalidDeadlineAfter);
    };
    if micros_i64 <= 0 {
        return Err(ScheduleError::InvalidDeadlineAfter);
    }
    Ok(micros_i64)
}

struct PreparedScheduleDef {
    name: String,
    pattern: SchedulePattern,
    pattern_text: String,
    timezone: String,
    target: ScheduleTarget,
    deadline_after_us: Option<i64>,
    priority: Option<i16>,
    retention_class_id: i16,
    catch_up: i32,
    request_digest: Uuid,
    encoded_input: Vec<u8>,
    config_hash: [u8; 32],
}

fn prepare_schedule_definition(
    name: &str,
    pattern: &SchedulePattern,
    timezone: &str,
    target: &ScheduleTarget,
    plain_input: &[u8],
    retention_class_id: i16,
    catch_up: i32,
    codec: Option<&dyn ValueCodec>,
) -> Result<PreparedScheduleDef, ScheduleError> {
    validate_schedule_name(name)?;
    if timezone.is_empty() || timezone.len() > SCHEDULE_TIMEZONE_MAX_BYTES {
        return Err(ScheduleError::InvalidTimezone {
            timezone: timezone.to_owned(),
            reason: format!("timezone must be 1..={SCHEDULE_TIMEZONE_MAX_BYTES} UTF-8 bytes"),
        });
    }
    parse_timezone(timezone).map_err(|err: InvalidTimezone| ScheduleError::InvalidTimezone {
        timezone: timezone.to_owned(),
        reason: err.to_string(),
    })?;
    let pattern_text =
        canonical_pattern_text(pattern).map_err(|err: SchedulePatternTextError| {
            ScheduleError::InvalidPattern {
                reason: err.to_string(),
            }
        })?;
    if catch_up < 1 {
        return Err(ScheduleError::InvalidCatchUp { catch_up });
    }
    if retention_class_id <= 0 {
        return Err(ScheduleError::InvalidRetentionClassId { retention_class_id });
    }

    let (priority, deadline_after_us, request_digest) = match target {
        ScheduleTarget::Task {
            task_name,
            priority,
            deadline_after,
        } => {
            if task_name.is_empty() || task_name.len() > DEFINITION_NAME_MAX_BYTES {
                return Err(ScheduleError::ScheduleTargetNotRegistered {
                    target_name: task_name.clone(),
                });
            }
            if let Some(p) = *priority {
                if !(1..=100).contains(&p) {
                    return Err(ScheduleError::InvalidPriority { priority: p });
                }
            }
            let deadline_us = match *deadline_after {
                Some(d) => Some(duration_to_positive_micros(d)?),
                None => None,
            };
            let digest = schedule_task_request_digest(
                task_name,
                plain_input,
                *priority,
                deadline_us,
                retention_class_id,
            );
            (*priority, deadline_us, digest)
        }
        ScheduleTarget::Workflow { workflow_name } => {
            if workflow_name.is_empty() || workflow_name.len() > DEFINITION_NAME_MAX_BYTES {
                return Err(ScheduleError::ScheduleTargetNotRegistered {
                    target_name: workflow_name.clone(),
                });
            }
            let digest =
                schedule_workflow_request_digest(workflow_name, plain_input, retention_class_id);
            (None, None, digest)
        }
    };

    let codec_ctx = CodecContext {
        role: CodecRole::StoredScheduleInput,
        root: schedule_codec_root(name),
    };
    let encoded_input = encode_stored_bytes(
        codec,
        plain_input,
        &codec_ctx,
        Some(STORED_VALUE_MAXIMUM as usize),
    )?;
    let hash = config_digest(pattern, timezone);

    Ok(PreparedScheduleDef {
        name: name.to_owned(),
        pattern: pattern.clone(),
        pattern_text,
        timezone: timezone.to_owned(),
        target: target.clone(),
        deadline_after_us,
        priority,
        retention_class_id,
        catch_up,
        request_digest,
        encoded_input,
        config_hash: hash,
    })
}

fn check_cluster_value_limit(
    encoded_len: usize,
    cluster_limit: Option<i64>,
) -> Result<(), ScheduleError> {
    let max_bytes = cluster_limit
        .and_then(|v| usize::try_from(v).ok())
        .map_or(STORED_VALUE_MAXIMUM as usize, |v| {
            v.min(STORED_VALUE_MAXIMUM as usize)
        });
    if encoded_len > max_bytes {
        return Err(ScheduleError::ValueOverRegisteredLimit {
            actual_bytes: encoded_len,
            limit_bytes: max_bytes,
        });
    }
    Ok(())
}

fn encode_fire_slot_answer_detail(task_run_id: Uuid, retention_class_id: i16) -> Vec<u8> {
    let mut out = Vec::with_capacity(FIRE_SLOT_ANSWER_DETAIL_LEN);
    out.push(FIRE_SLOT_ANSWER_DETAIL_VERSION);
    out.extend_from_slice(task_run_id.as_bytes());
    out.extend_from_slice(&retention_class_id.to_be_bytes());
    out
}

fn decode_fire_slot_answer_detail(bytes: &[u8]) -> Result<(Uuid, i16), BrokerError> {
    if bytes.len() != FIRE_SLOT_ANSWER_DETAIL_LEN || bytes[0] != FIRE_SLOT_ANSWER_DETAIL_VERSION {
        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: PROBE_SCHEDULE_OPERATOR_COMMAND.name(),
            reason: format!(
                "invalid fire_slot answer_detail payload (len={})",
                bytes.len()
            ),
        }));
    }
    let mut id_bytes = [0_u8; 16];
    id_bytes.copy_from_slice(&bytes[1..17]);
    let retention_class_id = i16::from_be_bytes([bytes[17], bytes[18]]);
    Ok((Uuid::from_bytes(id_bytes), retention_class_id))
}

// ---------------------------------------------------------------------------
// Transaction / repeat-probe helpers
// ---------------------------------------------------------------------------

enum OperatorCommandProbe {
    NotRecorded,
    AlreadyApplied {
        subject_number: i32,
        applied_at: DateTime<Utc>,
        answer_detail: Option<Vec<u8>>,
    },
}

async fn probe_operator_command_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command_id: Uuid,
    expected_kind: i16,
    expected_subject: Option<i32>,
    deadline: WorkDeadline,
) -> Result<OperatorCommandProbe, ScheduleError> {
    let skew_secs = i64::try_from(MAX_CLIENT_CLOCK_SKEW_SECS).unwrap_or(300);
    let rows = query_in(
        tx,
        log,
        &PROBE_SCHEDULE_OPERATOR_COMMAND
            .bind()
            .value(&command_id)
            .value(&skew_secs)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let row = one_row(rows, &PROBE_SCHEDULE_OPERATOR_COMMAND).map_err(BrokerError::from)?;

    let found_id: Option<Uuid> =
        column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "command_id").map_err(BrokerError::from)?;
    if found_id.is_some() {
        let stored_kind: i16 =
            column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "kind").map_err(BrokerError::from)?;
        let stored_subject: Option<i32> =
            column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "subject_number")
                .map_err(BrokerError::from)?;
        let subject_matches = match expected_subject {
            Some(expected) => stored_subject == Some(expected),
            None => stored_subject.is_some(),
        };
        if stored_kind != expected_kind || !subject_matches {
            return Err(ScheduleError::CommandIdReused {
                command_id,
                stored_kind,
                stored_subject,
            });
        }
        let applied_at: DateTime<Utc> =
            column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "applied_at")
                .map_err(BrokerError::from)?;
        let answer_detail: Option<Vec<u8>> =
            column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "answer_detail")
                .map_err(BrokerError::from)?;
        let subject_number = stored_subject.ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: PROBE_SCHEDULE_OPERATOR_COMMAND.name(),
                reason: "schedule operator command row missing subject_number".to_owned(),
            })
        })?;
        return Ok(OperatorCommandProbe::AlreadyApplied {
            subject_number,
            applied_at,
            answer_detail,
        });
    }

    let lost_to_retention: bool =
        column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "lost_to_retention")
            .map_err(BrokerError::from)?;
    if lost_to_retention {
        let deleted_below: Option<DateTime<Utc>> =
            column(&row, &PROBE_SCHEDULE_OPERATOR_COMMAND, "deleted_below")
                .map_err(BrokerError::from)?;
        return Err(ScheduleError::RequestRecordLostToRetention {
            command_id,
            deleted_below: deleted_below.unwrap_or(DateTime::<Utc>::MAX_UTC),
        });
    }

    Ok(OperatorCommandProbe::NotRecorded)
}

async fn wait_for_replication_autocommit(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), ScheduleError> {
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

async fn commit_or_outcome_unknown(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), ScheduleError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(ScheduleError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(ScheduleError::Broker(failure.into())),
        },
    }
}

async fn resolve_target_and_class_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    target: &ScheduleTarget,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<(i16, Option<i32>, Option<i32>), ScheduleError> {
    let expected_family = match target {
        ScheduleTarget::Task { .. } => RetentionFamily::Task.as_i16(),
        ScheduleTarget::Workflow { .. } => RetentionFamily::Workflow.as_i16(),
    };

    let rc_rows = query_in(
        tx,
        log,
        &CHECK_RETENTION_CLASS_FAMILY
            .bind()
            .value(&retention_class_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(rc_row) = first_row(rc_rows) else {
        return Err(ScheduleError::RetentionClassNotRegistered { retention_class_id });
    };
    let stored_family: i16 =
        column(&rc_row, &CHECK_RETENTION_CLASS_FAMILY, "family").map_err(BrokerError::from)?;
    if stored_family != expected_family {
        return Err(ScheduleError::RetentionClassNotRegistered { retention_class_id });
    }

    match target {
        ScheduleTarget::Task { task_name, .. } => {
            let rows = query_in(
                tx,
                log,
                &LOOKUP_TASK_TARGET.bind().value(&task_name).finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            let Some(row) = first_row(rows) else {
                return Err(ScheduleError::ScheduleTargetNotRegistered {
                    target_name: task_name.clone(),
                });
            };
            let task_name_id: i32 =
                column(&row, &LOOKUP_TASK_TARGET, "task_name_id").map_err(BrokerError::from)?;
            let kind: i16 = column(&row, &LOOKUP_TASK_TARGET, "kind").map_err(BrokerError::from)?;
            if kind != 1 {
                return Err(ScheduleError::ScheduleTargetNotRegistered {
                    target_name: task_name.clone(),
                });
            }
            Ok((SCHEDULE_TARGET_TASK, Some(task_name_id), None))
        }
        ScheduleTarget::Workflow { workflow_name } => {
            let rows = query_in(
                tx,
                log,
                &LOOKUP_WORKFLOW_TARGET.bind().value(&workflow_name).finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
            let Some(row) = first_row(rows) else {
                return Err(ScheduleError::ScheduleTargetNotRegistered {
                    target_name: workflow_name.clone(),
                });
            };
            let workflow_id: i32 =
                column(&row, &LOOKUP_WORKFLOW_TARGET, "workflow_id").map_err(BrokerError::from)?;
            Ok((SCHEDULE_TARGET_WORKFLOW, None, Some(workflow_id)))
        }
    }
}

fn decode_schedule_record(
    row: &crate::db::Row,
    stmt: &TypedStatement,
) -> Result<ScheduleRecord, ScheduleError> {
    let schedule_name_id: i32 = column(row, stmt, "schedule_name_id").map_err(BrokerError::from)?;
    let name: String = column(row, stmt, "name").map_err(BrokerError::from)?;
    let owner_code: i16 = column(row, stmt, "owner").map_err(BrokerError::from)?;
    let owner = ScheduleOwner::from_db_code(owner_code).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("unknown schedule owner code {owner_code}"),
        })
    })?;

    let target_kind: i16 = column(row, stmt, "target_kind").map_err(BrokerError::from)?;
    let target = match target_kind {
        SCHEDULE_TARGET_TASK => {
            let task_name: Option<String> =
                column(row, stmt, "task_name").map_err(BrokerError::from)?;
            let task_name = task_name.ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: stmt.name(),
                    reason: format!("task schedule {name:?} missing task_name"),
                })
            })?;
            let priority: Option<i16> = column(row, stmt, "priority").map_err(BrokerError::from)?;
            let deadline_after_us: Option<i64> =
                column(row, stmt, "deadline_after_us").map_err(BrokerError::from)?;
            let deadline_after = match deadline_after_us {
                None => None,
                Some(us) if us > 0 => Some(Duration::from_micros(us as u64)),
                Some(us) => {
                    return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: stmt.name(),
                        reason: format!("non-positive deadline_after_us {us}"),
                    })
                    .into());
                }
            };
            ScheduleTarget::Task {
                task_name,
                priority,
                deadline_after,
            }
        }
        SCHEDULE_TARGET_WORKFLOW => {
            let workflow_name: Option<String> =
                column(row, stmt, "workflow_name").map_err(BrokerError::from)?;
            let workflow_name = workflow_name.ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: stmt.name(),
                    reason: format!("workflow schedule {name:?} missing workflow_name"),
                })
            })?;
            ScheduleTarget::Workflow { workflow_name }
        }
        other => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: stmt.name(),
                reason: format!("unknown schedule target_kind {other}"),
            })
            .into());
        }
    };

    let catch_up: i32 = column(row, stmt, "catch_up").map_err(BrokerError::from)?;
    let retention_class_id: i16 =
        column(row, stmt, "retention_class_id").map_err(BrokerError::from)?;
    let request_digest: Uuid = column(row, stmt, "request_digest").map_err(BrokerError::from)?;
    let pattern_text: String = column(row, stmt, "pattern").map_err(BrokerError::from)?;
    let pattern = parse_schedule_pattern(&pattern_text).map_err(|err| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("stored pattern for {name:?} is unreadable: {err}"),
        })
    })?;
    let timezone: String = column(row, stmt, "time_zone").map_err(BrokerError::from)?;
    let command_id: Option<Uuid> = column(row, stmt, "command_id").map_err(BrokerError::from)?;
    let created_at: DateTime<Utc> = column(row, stmt, "created_at").map_err(BrokerError::from)?;

    let firing_state_code: i16 = column(row, stmt, "firing_state").map_err(BrokerError::from)?;
    let firing_state = ScheduleFiringState::from_db_code(firing_state_code).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("unknown schedule firing_state {firing_state_code}"),
        })
    })?;

    let next_fire_at: DateTime<Utc> =
        column(row, stmt, "next_fire_at").map_err(BrokerError::from)?;
    let last_fire_at: Option<DateTime<Utc>> =
        column(row, stmt, "last_fire_at").map_err(BrokerError::from)?;
    let last_fire_subject_id: Option<Uuid> =
        column(row, stmt, "last_fire_subject_id").map_err(BrokerError::from)?;
    let resumed_at: Option<DateTime<Utc>> =
        column(row, stmt, "resumed_at").map_err(BrokerError::from)?;
    let paused_at: Option<DateTime<Utc>> =
        column(row, stmt, "paused_at").map_err(BrokerError::from)?;
    let pause_command_id: Option<Uuid> =
        column(row, stmt, "pause_command_id").map_err(BrokerError::from)?;
    let fire_count: i32 = column(row, stmt, "fire_count").map_err(BrokerError::from)?;
    let skipped_since_fire: i32 =
        column(row, stmt, "skipped_since_fire").map_err(BrokerError::from)?;
    let config_hash_vec: Vec<u8> = column(row, stmt, "config_hash").map_err(BrokerError::from)?;
    let config_hash: [u8; 32] = config_hash_vec.try_into().map_err(|vec: Vec<u8>| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt.name(),
            reason: format!("config_hash length {} != 32", vec.len()),
        })
    })?;
    let updated_at: DateTime<Utc> = column(row, stmt, "updated_at").map_err(BrokerError::from)?;

    Ok(ScheduleRecord {
        schedule_name_id,
        name,
        owner,
        firing_state,
        pattern_text,
        pattern,
        timezone,
        target,
        retention_class_id,
        catch_up,
        request_digest,
        config_hash,
        command_id,
        created_at,
        next_fire_at,
        last_fire_at,
        last_fire_subject_id,
        resumed_at,
        paused_at,
        pause_command_id,
        fire_count,
        skipped_since_fire,
        updated_at,
    })
}

// ---------------------------------------------------------------------------
// 1. Code-owned schedule synchronization
// ---------------------------------------------------------------------------

/// Synchronize the full declared set of code-owned schedules (`owner = 1`).
///
/// Runs in one synchronous `READ COMMITTED` transaction:
/// 1. Acquires `pg_advisory_xact_lock(LOCK_NS_REGISTRY_ORDER, 0)` first.
/// 2. Locks existing `horsies_schedule_state` rows in ascending `schedule_name_id` order.
/// 3. Upserts every listed schedule (`owner = 1`), refusing with
///    [`ScheduleError::ScheduleNameOwnedByData`] if any listed name is owned by data.
/// 4. Recalculates `next_fire_at` ONLY when `config_hash` changed (preserving
///    `firing_state`, pause facts, and `fire_count`).
/// 5. Deletes unlisted code-owned definitions and state rows while keeping
///    `horsies_schedule_names` intact.
pub(crate) async fn sync_code_schedules(
    pool: &CorePool,
    log: StatementLog,
    schedules: &[CodeScheduleInput],
    codec: Option<&dyn ValueCodec>,
) -> Result<SyncCodeSchedulesOutcome, ScheduleError> {
    let mut seen_names: BTreeSet<&str> = BTreeSet::new();
    let mut prepared: BTreeMap<String, PreparedScheduleDef> = BTreeMap::new();
    for item in schedules {
        validate_schedule_name(&item.name)?;
        if !seen_names.insert(item.name.as_str()) {
            return Err(ScheduleError::DuplicateScheduleName {
                name: item.name.clone(),
            });
        }
        let prep = prepare_schedule_definition(
            &item.name,
            &item.pattern,
            &item.timezone,
            &item.target,
            &item.plain_input,
            item.retention_class_id,
            item.catch_up,
            codec,
        )?;
        prepared.insert(item.name.clone(), prep);
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = sync_code_schedules_in_tx(&mut tx, log, &prepared, deadline).await;
    match res {
        Ok(outcome) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(outcome)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

async fn sync_code_schedules_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    prepared: &BTreeMap<String, PreparedScheduleDef>,
    deadline: WorkDeadline,
) -> Result<SyncCodeSchedulesOutcome, ScheduleError> {
    let _ = query_in(
        tx,
        log,
        &ACQUIRE_REGISTRY_ORDER_LOCK
            .bind()
            .value(&LOCK_NS_REGISTRY_ORDER)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let clock_rows = query_in(
        tx,
        log,
        &READ_CLOCK_AND_VALUE_LIMIT.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let clock_row = one_row(clock_rows, &READ_CLOCK_AND_VALUE_LIMIT).map_err(BrokerError::from)?;
    let db_now: DateTime<Utc> =
        column(&clock_row, &READ_CLOCK_AND_VALUE_LIMIT, "db_now").map_err(BrokerError::from)?;
    let stored_value_limit: Option<i64> = column(
        &clock_row,
        &READ_CLOCK_AND_VALUE_LIMIT,
        "stored_value_limit",
    )
    .map_err(BrokerError::from)?;

    // Lock existing schedule state rows in ascending schedule_name_id order before writes.
    let _ = query_in(
        tx,
        log,
        &LOCK_ALL_SCHEDULE_STATES_ASC.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut upserted = Vec::with_capacity(prepared.len());
    let mut listed_ids: Vec<i32> = Vec::with_capacity(prepared.len());

    for def in prepared.values() {
        check_cluster_value_limit(def.encoded_input.len(), stored_value_limit)?;
        let (target_kind, task_name_id, workflow_id) =
            resolve_target_and_class_in_tx(tx, log, &def.target, def.retention_class_id, deadline)
                .await?;

        let name_rows = query_in(
            tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&def.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let schedule_name_id = match first_row(name_rows) {
            Some(row) => column(&row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
                .map_err(BrokerError::from)?,
            None => {
                let id_rows = query_in(tx, log, &NEXT_SCHEDULE_NAME_ID.bind().finish(), deadline)
                    .await
                    .map_err(BrokerError::from)?;
                let id_row = one_row(id_rows, &NEXT_SCHEDULE_NAME_ID).map_err(BrokerError::from)?;
                let new_id: i32 = column(&id_row, &NEXT_SCHEDULE_NAME_ID, "next_id")
                    .map_err(BrokerError::from)?;
                let _ = execute_in(
                    tx,
                    log,
                    &INSERT_SCHEDULE_NAME
                        .bind()
                        .value(&new_id)
                        .value(&def.name)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                new_id
            }
        };

        let owner_rows = query_in(
            tx,
            log,
            &LOOKUP_SCHEDULE_OWNER
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        if let Some(owner_row) = first_row(owner_rows) {
            let owner: i16 =
                column(&owner_row, &LOOKUP_SCHEDULE_OWNER, "owner").map_err(BrokerError::from)?;
            if owner == SCHEDULE_OWNER_DATA {
                return Err(ScheduleError::ScheduleNameOwnedByData {
                    name: def.name.clone(),
                });
            }
        }

        let _ = execute_in(
            tx,
            log,
            &UPSERT_CODE_SCHEDULE_DEFINITION
                .bind()
                .value(&schedule_name_id)
                .value(&def.request_digest)
                .value(&db_now)
                .value(&def.deadline_after_us)
                .value(&task_name_id)
                .value(&workflow_id)
                .value(&def.catch_up)
                .value(&def.priority)
                .value(&def.retention_class_id)
                .value(&target_kind)
                .value(&def.encoded_input)
                .value(&def.pattern_text)
                .value(&def.timezone)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        let computed_next_fire = initial_next_fire_at(&def.pattern, db_now, &def.timezone)
            .map_err(|err| ScheduleError::InvalidTimezone {
                timezone: def.timezone.clone(),
                reason: err.to_string(),
            })?
            .ok_or_else(|| ScheduleError::NoComputableNextFire {
                name: def.name.clone(),
            })?;
        let hash_bytes = def.config_hash.to_vec();

        let state_rows = query_in(
            tx,
            log,
            &READ_SCHEDULE_CONFIG_HASH
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        match first_row(state_rows) {
            None => {
                let _ = execute_in(
                    tx,
                    log,
                    &INSERT_SCHEDULE_STATE
                        .bind()
                        .value(&schedule_name_id)
                        .value(&computed_next_fire)
                        .value(&hash_bytes)
                        .value(&db_now)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
            }
            Some(row) => {
                let stored_hash: Vec<u8> = column(&row, &READ_SCHEDULE_CONFIG_HASH, "config_hash")
                    .map_err(BrokerError::from)?;
                if stored_hash.as_slice() != def.config_hash.as_slice() {
                    let _ = execute_in(
                        tx,
                        log,
                        &UPDATE_SCHEDULE_STATE_CONFIG_CHANGE
                            .bind()
                            .value(&schedule_name_id)
                            .value(&computed_next_fire)
                            .value(&hash_bytes)
                            .value(&db_now)
                            .finish(),
                        deadline,
                    )
                    .await
                    .map_err(BrokerError::from)?;
                }
            }
        }

        upserted.push((def.name.clone(), schedule_name_id));
        listed_ids.push(schedule_name_id);
    }

    // Remove unlisted code-owned schedules (keeping horsies_schedule_names rows).
    let unlisted_rows = query_in(
        tx,
        log,
        &LIST_UNLISTED_CODE_SCHEDULES
            .bind()
            .value(&listed_ids)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut removed_ids = Vec::with_capacity(unlisted_rows.len());
    let mut removed_names = Vec::with_capacity(unlisted_rows.len());
    for row in &unlisted_rows {
        let id: i32 = column(row, &LIST_UNLISTED_CODE_SCHEDULES, "schedule_name_id")
            .map_err(BrokerError::from)?;
        let name: String =
            column(row, &LIST_UNLISTED_CODE_SCHEDULES, "name").map_err(BrokerError::from)?;
        removed_ids.push(id);
        removed_names.push(name);
    }
    if !removed_ids.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &DELETE_UNLISTED_CODE_STATES
                .bind()
                .value(&removed_ids)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let _ = execute_in(
            tx,
            log,
            &DELETE_UNLISTED_CODE_DEFINITIONS
                .bind()
                .value(&removed_ids)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    }

    Ok(SyncCodeSchedulesOutcome {
        upserted,
        removed: removed_names,
    })
}

// ---------------------------------------------------------------------------
// 2. Data-owned schedule CRUD (create, update, remove)
// ---------------------------------------------------------------------------

/// Create a data-owned schedule (operator command kind `20`, `owner = 2`).
pub(crate) async fn create_data_schedule(
    pool: &CorePool,
    log: StatementLog,
    request: &CreateDataScheduleRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<CreateDataScheduleOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;
    let def = prepare_schedule_definition(
        &request.name,
        &request.pattern,
        &request.timezone,
        &request.target,
        &request.plain_input,
        request.retention_class_id,
        request.catch_up,
        codec,
    )?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = async {
        let _ = query_in(
            &mut tx,
            log,
            &ACQUIRE_REGISTRY_ORDER_LOCK
                .bind()
                .value(&LOCK_NS_REGISTRY_ORDER)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        // Probe operator command idempotency first.
        match probe_operator_command_in_tx(
            &mut tx,
            log,
            request.command_id,
            OPERATOR_COMMAND_SCHEDULE_CREATE,
            None,
            deadline,
        )
        .await?
        {
            OperatorCommandProbe::AlreadyApplied {
                subject_number,
                applied_at,
                ..
            } => {
                let name_rows = query_in(
                    &mut tx,
                    log,
                    &LOOKUP_SCHEDULE_NAME_BY_ID
                        .bind()
                        .value(&subject_number)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                let recorded_name: Option<String> = first_row(name_rows)
                    .map(|r| column(&r, &LOOKUP_SCHEDULE_NAME_BY_ID, "name"))
                    .transpose()
                    .map_err(BrokerError::from)?;
                if recorded_name.as_deref() != Some(request.name.as_str()) {
                    return Err(ScheduleError::CommandIdReused {
                        command_id: request.command_id,
                        stored_kind: OPERATOR_COMMAND_SCHEDULE_CREATE,
                        stored_subject: Some(subject_number),
                    });
                }
                return Ok((
                    CreateDataScheduleOutcome::AlreadyApplied {
                        schedule_name_id: subject_number,
                        applied_at,
                    },
                    false,
                ));
            }
            OperatorCommandProbe::NotRecorded => {}
        }

        let clock_rows = query_in(
            &mut tx,
            log,
            &READ_CLOCK_AND_VALUE_LIMIT.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let clock_row =
            one_row(clock_rows, &READ_CLOCK_AND_VALUE_LIMIT).map_err(BrokerError::from)?;
        let db_now: DateTime<Utc> =
            column(&clock_row, &READ_CLOCK_AND_VALUE_LIMIT, "db_now").map_err(BrokerError::from)?;
        let stored_value_limit: Option<i64> = column(
            &clock_row,
            &READ_CLOCK_AND_VALUE_LIMIT,
            "stored_value_limit",
        )
        .map_err(BrokerError::from)?;
        check_cluster_value_limit(def.encoded_input.len(), stored_value_limit)?;

        let (target_kind, task_name_id, workflow_id) = resolve_target_and_class_in_tx(
            &mut tx,
            log,
            &def.target,
            def.retention_class_id,
            deadline,
        )
        .await?;

        let name_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&def.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let schedule_name_id = match first_row(name_rows) {
            Some(row) => {
                let existing_id: i32 = column(&row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
                    .map_err(BrokerError::from)?;
                let owner_rows = query_in(
                    &mut tx,
                    log,
                    &LOOKUP_SCHEDULE_OWNER.bind().value(&existing_id).finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                if let Some(owner_row) = first_row(owner_rows) {
                    let owner_code: i16 = column(&owner_row, &LOOKUP_SCHEDULE_OWNER, "owner")
                        .map_err(BrokerError::from)?;
                    let existing_owner =
                        ScheduleOwner::from_db_code(owner_code).unwrap_or(ScheduleOwner::Code);
                    return Err(ScheduleError::ScheduleNameTaken {
                        name: def.name.clone(),
                        existing_owner,
                    });
                }
                existing_id
            }
            None => {
                let id_rows = query_in(
                    &mut tx,
                    log,
                    &NEXT_SCHEDULE_NAME_ID.bind().finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                let id_row = one_row(id_rows, &NEXT_SCHEDULE_NAME_ID).map_err(BrokerError::from)?;
                let new_id: i32 = column(&id_row, &NEXT_SCHEDULE_NAME_ID, "next_id")
                    .map_err(BrokerError::from)?;
                let _ = execute_in(
                    &mut tx,
                    log,
                    &INSERT_SCHEDULE_NAME
                        .bind()
                        .value(&new_id)
                        .value(&def.name)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                new_id
            }
        };

        let next_fire_at = initial_next_fire_at(&def.pattern, db_now, &def.timezone)
            .map_err(|err| ScheduleError::InvalidTimezone {
                timezone: def.timezone.clone(),
                reason: err.to_string(),
            })?
            .ok_or_else(|| ScheduleError::NoComputableNextFire {
                name: def.name.clone(),
            })?;

        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_DATA_SCHEDULE_DEFINITION
                .bind()
                .value(&schedule_name_id)
                .value(&request.command_id)
                .value(&def.request_digest)
                .value(&db_now)
                .value(&def.deadline_after_us)
                .value(&task_name_id)
                .value(&workflow_id)
                .value(&def.catch_up)
                .value(&def.priority)
                .value(&def.retention_class_id)
                .value(&target_kind)
                .value(&def.encoded_input)
                .value(&def.pattern_text)
                .value(&def.timezone)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        let hash_bytes = def.config_hash.to_vec();
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_STATE
                .bind()
                .value(&schedule_name_id)
                .value(&next_fire_at)
                .value(&hash_bytes)
                .value(&db_now)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        let no_detail: Option<Vec<u8>> = None;
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_OPERATOR_COMMAND
                .bind()
                .value(&request.command_id)
                .value(&db_now)
                .value(&schedule_name_id)
                .value(&OPERATOR_COMMAND_SCHEDULE_CREATE)
                .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
                .value(&no_detail)
                .value(&request.operator_reason)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        Ok((
            CreateDataScheduleOutcome::Applied {
                schedule_name_id,
                next_fire_at,
                created_at: db_now,
            },
            true,
        ))
    }
    .await;

    match outcome {
        Ok((ans, true)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(ans)
        }
        Ok((ans, false)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(ans)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// Update an existing data-owned schedule (operator command kind `7`).
///
/// Refuses code-owned schedules with [`ScheduleError::ScheduleOwnedByCode`] and
/// removed schedules with [`ScheduleError::ScheduleWasRemoved`].
pub(crate) async fn update_data_schedule(
    pool: &CorePool,
    log: StatementLog,
    request: &UpdateDataScheduleRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<UpdateDataScheduleOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;
    let def = prepare_schedule_definition(
        &request.name,
        &request.pattern,
        &request.timezone,
        &request.target,
        &request.plain_input,
        request.retention_class_id,
        request.catch_up,
        codec,
    )?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = async {
        let name_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&request.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(name_row) = first_row(name_rows) else {
            return Err(ScheduleError::ScheduleNotRegistered {
                name: request.name.clone(),
            });
        };
        let schedule_name_id: i32 = column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
            .map_err(BrokerError::from)?;

        // First row lock: horsies_schedule_state FOR UPDATE.
        let state_rows = query_in(
            &mut tx,
            log,
            &LOCK_SCHEDULE_STATE_FOR_UPDATE
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        if let OperatorCommandProbe::AlreadyApplied { applied_at, .. } =
            probe_operator_command_in_tx(
                &mut tx,
                log,
                request.command_id,
                OPERATOR_COMMAND_SCHEDULE_CHANGE,
                Some(schedule_name_id),
                deadline,
            )
            .await?
        {
            return Ok((
                UpdateDataScheduleOutcome::AlreadyApplied {
                    schedule_name_id,
                    applied_at,
                },
                false,
            ));
        }

        let Some(state_row) = first_row(state_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let stored_next_fire_at: DateTime<Utc> =
            column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "next_fire_at")
                .map_err(BrokerError::from)?;
        let stored_config_hash: Vec<u8> =
            column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "config_hash")
                .map_err(BrokerError::from)?;

        // Separate read of horsies_schedule_definitions AFTER the state lock.
        let owner_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_OWNER
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(owner_row) = first_row(owner_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let owner: i16 =
            column(&owner_row, &LOOKUP_SCHEDULE_OWNER, "owner").map_err(BrokerError::from)?;
        if owner == SCHEDULE_OWNER_CODE {
            return Err(ScheduleError::ScheduleOwnedByCode {
                name: request.name.clone(),
            });
        }

        let clock_rows = query_in(
            &mut tx,
            log,
            &READ_CLOCK_AND_VALUE_LIMIT.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let clock_row =
            one_row(clock_rows, &READ_CLOCK_AND_VALUE_LIMIT).map_err(BrokerError::from)?;
        let db_now: DateTime<Utc> =
            column(&clock_row, &READ_CLOCK_AND_VALUE_LIMIT, "db_now").map_err(BrokerError::from)?;
        let stored_value_limit: Option<i64> = column(
            &clock_row,
            &READ_CLOCK_AND_VALUE_LIMIT,
            "stored_value_limit",
        )
        .map_err(BrokerError::from)?;
        check_cluster_value_limit(def.encoded_input.len(), stored_value_limit)?;

        let (target_kind, task_name_id, workflow_id) = resolve_target_and_class_in_tx(
            &mut tx,
            log,
            &def.target,
            def.retention_class_id,
            deadline,
        )
        .await?;

        let _ = execute_in(
            &mut tx,
            log,
            &UPDATE_DATA_SCHEDULE_DEFINITION
                .bind()
                .value(&schedule_name_id)
                .value(&def.request_digest)
                .value(&def.deadline_after_us)
                .value(&task_name_id)
                .value(&workflow_id)
                .value(&def.catch_up)
                .value(&def.priority)
                .value(&def.retention_class_id)
                .value(&target_kind)
                .value(&def.encoded_input)
                .value(&def.pattern_text)
                .value(&def.timezone)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        let (final_next_fire_at, recalculated) =
            if stored_config_hash.as_slice() != def.config_hash.as_slice() {
                let recomputed = initial_next_fire_at(&def.pattern, db_now, &def.timezone)
                    .map_err(|err| ScheduleError::InvalidTimezone {
                        timezone: def.timezone.clone(),
                        reason: err.to_string(),
                    })?
                    .ok_or_else(|| ScheduleError::NoComputableNextFire {
                        name: def.name.clone(),
                    })?;
                let hash_bytes = def.config_hash.to_vec();
                let _ = execute_in(
                    &mut tx,
                    log,
                    &UPDATE_SCHEDULE_STATE_CONFIG_CHANGE
                        .bind()
                        .value(&schedule_name_id)
                        .value(&recomputed)
                        .value(&hash_bytes)
                        .value(&db_now)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                (recomputed, true)
            } else {
                (stored_next_fire_at, false)
            };

        let no_detail: Option<Vec<u8>> = None;
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_OPERATOR_COMMAND
                .bind()
                .value(&request.command_id)
                .value(&db_now)
                .value(&schedule_name_id)
                .value(&OPERATOR_COMMAND_SCHEDULE_CHANGE)
                .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
                .value(&no_detail)
                .value(&request.operator_reason)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        Ok((
            UpdateDataScheduleOutcome::Applied {
                schedule_name_id,
                next_fire_at: final_next_fire_at,
                next_fire_recalculated: recalculated,
            },
            true,
        ))
    }
    .await;

    match outcome {
        Ok((ans, true)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(ans)
        }
        Ok((ans, false)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(ans)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// Remove a data-owned schedule (operator command kind `8`).
///
/// Deletes `horsies_schedule_state` and `horsies_schedule_definitions` while
/// preserving the `horsies_schedule_names` row so later operations on the name
/// return [`ScheduleError::ScheduleWasRemoved`]. Refuses code-owned schedules
/// with [`ScheduleError::ScheduleOwnedByCode`].
pub(crate) async fn remove_data_schedule(
    pool: &CorePool,
    log: StatementLog,
    request: &RemoveDataScheduleRequest,
) -> Result<RemoveDataScheduleOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = async {
        let name_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&request.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(name_row) = first_row(name_rows) else {
            return Err(ScheduleError::ScheduleNotRegistered {
                name: request.name.clone(),
            });
        };
        let schedule_name_id: i32 = column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
            .map_err(BrokerError::from)?;

        // First row lock: horsies_schedule_state FOR UPDATE (may be absent if removed).
        let state_rows = query_in(
            &mut tx,
            log,
            &LOCK_SCHEDULE_STATE_FOR_UPDATE
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        // Probe operator commands BEFORE returning ScheduleWasRemoved so lost-commit
        // repeats of remove_data_schedule answer AlreadyApplied.
        if let OperatorCommandProbe::AlreadyApplied { applied_at, .. } =
            probe_operator_command_in_tx(
                &mut tx,
                log,
                request.command_id,
                OPERATOR_COMMAND_SCHEDULE_REMOVE,
                Some(schedule_name_id),
                deadline,
            )
            .await?
        {
            return Ok((
                RemoveDataScheduleOutcome::AlreadyApplied {
                    schedule_name_id,
                    applied_at,
                },
                false,
            ));
        }

        let Some(state_row) = first_row(state_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let db_now: DateTime<Utc> = column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "db_now")
            .map_err(BrokerError::from)?;

        let owner_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_OWNER
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(owner_row) = first_row(owner_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let owner: i16 =
            column(&owner_row, &LOOKUP_SCHEDULE_OWNER, "owner").map_err(BrokerError::from)?;
        if owner == SCHEDULE_OWNER_CODE {
            return Err(ScheduleError::ScheduleOwnedByCode {
                name: request.name.clone(),
            });
        }

        let _ = execute_in(
            &mut tx,
            log,
            &DELETE_SCHEDULE_STATE_BY_ID
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let _ = execute_in(
            &mut tx,
            log,
            &DELETE_SCHEDULE_DEFINITION_BY_ID
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        let no_detail: Option<Vec<u8>> = None;
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_OPERATOR_COMMAND
                .bind()
                .value(&request.command_id)
                .value(&db_now)
                .value(&schedule_name_id)
                .value(&OPERATOR_COMMAND_SCHEDULE_REMOVE)
                .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
                .value(&no_detail)
                .value(&request.operator_reason)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        Ok((
            RemoveDataScheduleOutcome::Applied {
                schedule_name_id,
                removed_at: db_now,
            },
            true,
        ))
    }
    .await;

    match outcome {
        Ok((ans, true)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(ans)
        }
        Ok((ans, false)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(ans)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Inline pause & resume (both code-owned and data-owned schedules)
// ---------------------------------------------------------------------------

/// Pause a live schedule (operator command kind `14`), setting inline
/// `horsies_schedule_state.firing_state = 2`. Allowed for both code-owned and
/// data-owned schedules.
pub(crate) async fn pause_schedule(
    pool: &CorePool,
    log: StatementLog,
    request: &PauseScheduleRequest,
) -> Result<PauseScheduleOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = async {
        let name_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&request.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(name_row) = first_row(name_rows) else {
            return Err(ScheduleError::ScheduleNotRegistered {
                name: request.name.clone(),
            });
        };
        let schedule_name_id: i32 = column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
            .map_err(BrokerError::from)?;

        let state_rows = query_in(
            &mut tx,
            log,
            &LOCK_SCHEDULE_STATE_FOR_UPDATE
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        if let OperatorCommandProbe::AlreadyApplied { applied_at, .. } =
            probe_operator_command_in_tx(
                &mut tx,
                log,
                request.command_id,
                OPERATOR_COMMAND_SCHEDULE_PAUSE,
                Some(schedule_name_id),
                deadline,
            )
            .await?
        {
            return Ok((
                PauseScheduleOutcome::AlreadyApplied {
                    schedule_name_id,
                    applied_at,
                },
                false,
            ));
        }

        let Some(state_row) = first_row(state_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let firing_state: i16 = column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "firing_state")
            .map_err(BrokerError::from)?;
        if firing_state == SCHEDULE_FIRING_STATE_PAUSED {
            let paused_at: Option<DateTime<Utc>> =
                column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "paused_at")
                    .map_err(BrokerError::from)?;
            let paused_at = paused_at.ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOCK_SCHEDULE_STATE_FOR_UPDATE.name(),
                    reason: "paused schedule missing paused_at".to_owned(),
                })
            })?;
            return Ok((
                PauseScheduleOutcome::AlreadyInTargetState {
                    schedule_name_id,
                    paused_at,
                },
                false,
            ));
        }

        let upd_rows = query_in(
            &mut tx,
            log,
            &PAUSE_SCHEDULE_STATE
                .bind()
                .value(&schedule_name_id)
                .value(&request.command_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let upd_row = one_row(upd_rows, &PAUSE_SCHEDULE_STATE).map_err(BrokerError::from)?;
        let paused_at: DateTime<Utc> =
            column(&upd_row, &PAUSE_SCHEDULE_STATE, "paused_at").map_err(BrokerError::from)?;

        let no_detail: Option<Vec<u8>> = None;
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_OPERATOR_COMMAND
                .bind()
                .value(&request.command_id)
                .value(&paused_at)
                .value(&schedule_name_id)
                .value(&OPERATOR_COMMAND_SCHEDULE_PAUSE)
                .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
                .value(&no_detail)
                .value(&request.operator_reason)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        Ok((
            PauseScheduleOutcome::Applied {
                schedule_name_id,
                paused_at,
            },
            true,
        ))
    }
    .await;

    match outcome {
        Ok((ans, true)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(ans)
        }
        Ok((ans, false)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(ans)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

/// Resume a paused schedule (operator command kind `15`), setting inline
/// `horsies_schedule_state.firing_state = 1` and `resumed_at = horsies_clock_timestamp()`.
///
/// Any fire time strictly before `resumed_at` is skipped rather than fired as
/// backlog even if no scheduler tick ran during the pause.
pub(crate) async fn resume_schedule(
    pool: &CorePool,
    log: StatementLog,
    request: &ResumeScheduleRequest,
) -> Result<ResumeScheduleOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let outcome = async {
        let name_rows = query_in(
            &mut tx,
            log,
            &LOOKUP_SCHEDULE_NAME.bind().value(&request.name).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(name_row) = first_row(name_rows) else {
            return Err(ScheduleError::ScheduleNotRegistered {
                name: request.name.clone(),
            });
        };
        let schedule_name_id: i32 = column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id")
            .map_err(BrokerError::from)?;

        let state_rows = query_in(
            &mut tx,
            log,
            &LOCK_SCHEDULE_STATE_FOR_UPDATE
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        if let OperatorCommandProbe::AlreadyApplied { applied_at, .. } =
            probe_operator_command_in_tx(
                &mut tx,
                log,
                request.command_id,
                OPERATOR_COMMAND_SCHEDULE_RESUME,
                Some(schedule_name_id),
                deadline,
            )
            .await?
        {
            return Ok((
                ResumeScheduleOutcome::AlreadyApplied {
                    schedule_name_id,
                    applied_at,
                },
                false,
            ));
        }

        let Some(state_row) = first_row(state_rows) else {
            return Err(ScheduleError::ScheduleWasRemoved {
                name: request.name.clone(),
            });
        };
        let firing_state: i16 = column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "firing_state")
            .map_err(BrokerError::from)?;
        if firing_state == SCHEDULE_FIRING_STATE_FIRING {
            return Ok((
                ResumeScheduleOutcome::AlreadyInTargetState { schedule_name_id },
                false,
            ));
        }

        let upd_rows = query_in(
            &mut tx,
            log,
            &RESUME_SCHEDULE_STATE
                .bind()
                .value(&schedule_name_id)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let upd_row = one_row(upd_rows, &RESUME_SCHEDULE_STATE).map_err(BrokerError::from)?;
        let resumed_at: DateTime<Utc> =
            column(&upd_row, &RESUME_SCHEDULE_STATE, "resumed_at").map_err(BrokerError::from)?;

        let no_detail: Option<Vec<u8>> = None;
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_SCHEDULE_OPERATOR_COMMAND
                .bind()
                .value(&request.command_id)
                .value(&resumed_at)
                .value(&schedule_name_id)
                .value(&OPERATOR_COMMAND_SCHEDULE_RESUME)
                .value(&OPERATOR_COMMAND_ANSWER_APPLIED)
                .value(&no_detail)
                .value(&request.operator_reason)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;

        Ok((
            ResumeScheduleOutcome::Applied {
                schedule_name_id,
                resumed_at,
            },
            true,
        ))
    }
    .await;

    match outcome {
        Ok((ans, true)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            Ok(ans)
        }
        Ok((ans, false)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(ans)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Reads: get_schedule & list_schedules
// ---------------------------------------------------------------------------

/// Read one live schedule by name.
///
/// Distinguishes [`ScheduleError::ScheduleNotRegistered`] (never registered)
/// from [`ScheduleError::ScheduleWasRemoved`] (name row exists, definition removed).
pub(crate) async fn get_schedule(
    pool: &CorePool,
    log: StatementLog,
    name: &str,
) -> Result<ScheduleRecord, ScheduleError> {
    validate_schedule_name(name)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_SCHEDULE_RECORD_BY_NAME, deadline).await?;

    let rows = query_on(
        &mut conn,
        log,
        &READ_SCHEDULE_RECORD_BY_NAME.bind().value(&name).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    if let Some(row) = first_row(rows) {
        return decode_schedule_record(&row, &READ_SCHEDULE_RECORD_BY_NAME);
    }

    let name_rows = query_on(
        &mut conn,
        log,
        &LOOKUP_SCHEDULE_NAME.bind().value(&name).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    if first_row(name_rows).is_some() {
        Err(ScheduleError::ScheduleWasRemoved {
            name: name.to_owned(),
        })
    } else {
        Err(ScheduleError::ScheduleNotRegistered {
            name: name.to_owned(),
        })
    }
}

/// Keyset-paginated listing of live schedules (`1..=PAGE_MAXIMUM`), ordered
/// ascending by `(name, schedule_name_id)`.
pub(crate) async fn list_schedules(
    pool: &CorePool,
    log: StatementLog,
    request: &ScheduleListPageRequest,
) -> Result<ScheduleListPage, ScheduleError> {
    validate_page_size(request.size)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_SCHEDULES_PAGE, deadline).await?;

    let owner_filter = request.owner.map(ScheduleOwner::to_db_code);
    let state_filter = request.firing_state.map(ScheduleFiringState::to_db_code);
    let after_name = request.after.as_ref().map(|c| c.name.as_str());
    let after_id = request.after.as_ref().map(|c| c.schedule_name_id);
    let limit_plus_one = (request.size as i64) + 1;

    let rows = query_on(
        &mut conn,
        log,
        &LIST_SCHEDULES_PAGE
            .bind()
            .value(&owner_filter)
            .value(&state_filter)
            .value(&after_name)
            .value(&after_id)
            .value(&limit_plus_one)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let has_more = rows.len() > request.size;
    let take_count = rows.len().min(request.size);
    let mut entries = Vec::with_capacity(take_count);
    for row in rows.iter().take(take_count) {
        entries.push(decode_schedule_record(row, &LIST_SCHEDULES_PAGE)?);
    }
    let next_cursor = if has_more {
        entries.last().map(|last| ScheduleListCursor {
            name: last.name.clone(),
            schedule_name_id: last.schedule_name_id,
        })
    } else {
        None
    };

    Ok(ScheduleListPage {
        entries,
        next_cursor,
        has_more,
    })
}

// ---------------------------------------------------------------------------
// 5. Firing helpers (leaf-named fire_id probe, task fire preparation, refusals)
// ---------------------------------------------------------------------------

struct ExistingFireRun {
    origin: i16,
    schedule_name_id: Option<i32>,
    request_digest: Option<Uuid>,
}

async fn load_task_retention_classes_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<(i16, RetentionClassMeta)>, ScheduleError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_TASK_RETENTION_CLASSES.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let class_id: i16 = column(row, &LOAD_TASK_RETENTION_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &LOAD_TASK_RETENTION_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> =
            column(row, &LOAD_TASK_RETENTION_CLASSES, "leaf_days").map_err(BrokerError::from)?;
        let meta = match kind {
            1 => {
                let days = leaf_days
                    .and_then(|d| u16::try_from(d).ok())
                    .ok_or_else(|| {
                        BrokerError::RowDecode(RowDecodeError::Shape {
                            statement: LOAD_TASK_RETENTION_CLASSES.name(),
                            reason: format!(
                                "period class {class_id} has invalid leaf_days {leaf_days:?}"
                            ),
                        })
                    })?;
                RetentionClassMeta::Period { leaf_days: days }
            }
            2 => RetentionClassMeta::Forever,
            other => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOAD_TASK_RETENTION_CLASSES.name(),
                    reason: format!("unknown retention class kind {other}"),
                })
                .into());
            }
        };
        out.push((class_id, meta));
    }
    Ok(out)
}

/// Probe `horsies_task_runs_<leaf>` across task retention classes (current class
/// first) using leaf-named PK queries (`(id, retention_class_id)`) guarded by a
/// `SAVEPOINT` for `42P01` safety.
async fn probe_existing_fire_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    fire_id: Uuid,
    preferred_class_id: i16,
    classes: &[(i16, RetentionClassMeta)],
    deadline: WorkDeadline,
) -> Result<Option<ExistingFireRun>, ScheduleError> {
    // Check preferred_class_id first, then remaining task retention classes.
    let ordered = classes
        .iter()
        .filter(|(cid, _)| *cid == preferred_class_id)
        .chain(classes.iter().filter(|(cid, _)| *cid != preferred_class_id));

    for &(class_id, meta) in ordered {
        let leaf_name = retention_leaf_name("horsies_task_runs", fire_id, class_id, meta)?;
        let sql = format!(
            "SELECT origin, schedule_name_id, request_digest \
             FROM {leaf_name} \
             WHERE id = $1 AND retention_class_id = $2"
        );
        log.log_script(&SAVEPOINT_LEAF_PROBE);
        tx.run_script(&SAVEPOINT_LEAF_PROBE, deadline)
            .await
            .map_err(BrokerError::from)?;

        let res = query_unnamed_in(
            tx,
            log,
            "schedules_probe_fire_run_leaf",
            &sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[&fire_id, &class_id],
            deadline,
        )
        .await;

        match res {
            Ok(rows) => {
                log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
                tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                if let Some(row) = first_row(rows) {
                    let origin: i16 = col_unnamed(&row, "schedules_probe_fire_run_leaf", "origin")?;
                    let schedule_name_id: Option<i32> =
                        col_unnamed(&row, "schedules_probe_fire_run_leaf", "schedule_name_id")?;
                    let request_digest: Option<Uuid> =
                        col_unnamed(&row, "schedules_probe_fire_run_leaf", "request_digest")?;
                    return Ok(Some(ExistingFireRun {
                        origin,
                        schedule_name_id,
                        request_digest,
                    }));
                }
            }
            Err(failure) if is_undefined_table(&failure) => {
                log.log_script(&ROLLBACK_SAVEPOINT_LEAF_PROBE);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_LEAF_PROBE, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
                tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                    .await
                    .map_err(BrokerError::from)?;
            }
            Err(failure) => return Err(BrokerError::from(failure).into()),
        }
    }

    Ok(None)
}

struct TaskFireMetadata {
    task_name: String,
    queue_priority: i16,
    max_attempts: i16,
    declared_run_limit: Option<DeclaredRunLimit>,
}

async fn load_task_fire_metadata_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_name_id: i32,
    deadline: WorkDeadline,
) -> Result<TaskFireMetadata, ScheduleError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_TASK_FIRE_METADATA.bind().value(&task_name_id).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(ScheduleError::ScheduleTargetNotRegistered {
            target_name: format!("task_name_id={task_name_id}"),
        });
    };
    let task_name: String =
        column(&row, &LOAD_TASK_FIRE_METADATA, "task_name").map_err(BrokerError::from)?;
    let queue_priority: i16 =
        column(&row, &LOAD_TASK_FIRE_METADATA, "queue_priority").map_err(BrokerError::from)?;
    let task_options_bytes: Vec<u8> =
        column(&row, &LOAD_TASK_FIRE_METADATA, "task_options").map_err(BrokerError::from)?;
    let max_retries = std::str::from_utf8(&task_options_bytes)
        .ok()
        .and_then(|s| stored_max_retries(Some(s)).ok())
        .unwrap_or(0);
    let max_attempts = (1_i32.saturating_add(max_retries)).clamp(1, i32::from(i16::MAX)) as i16;

    let run_limit_id: Option<i32> =
        column(&row, &LOAD_TASK_FIRE_METADATA, "run_limit_id").map_err(BrokerError::from)?;
    let run_limit_scope: Option<i16> =
        column(&row, &LOAD_TASK_FIRE_METADATA, "run_limit_scope").map_err(BrokerError::from)?;
    let run_limit_name: Option<String> =
        column(&row, &LOAD_TASK_FIRE_METADATA, "run_limit_name").map_err(BrokerError::from)?;

    let declared_run_limit = match (run_limit_id, run_limit_scope, run_limit_name) {
        (None, None, None) => None,
        (Some(_), Some(1), Some(limit_name)) => Some(DeclaredRunLimit::whole(limit_name)),
        (Some(_), Some(3), Some(limit_name)) => {
            Some(DeclaredRunLimit::creating_run(limit_name, None))
        }
        (Some(_), Some(2), Some(_)) => {
            return Err(ScheduleError::InputFieldRunLimitNotSupported { task_name });
        }
        _ => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: LOAD_TASK_FIRE_METADATA.name(),
                reason: format!("inconsistent run_limit metadata on task {task_name:?}"),
            })
            .into());
        }
    };

    Ok(TaskFireMetadata {
        task_name,
        queue_priority,
        max_attempts,
        declared_run_limit,
    })
}

struct StoredScheduleDefRow {
    name: String,
    target_kind: i16,
    task_name_id: Option<i32>,
    priority: Option<i16>,
    deadline_after_us: Option<i64>,
    catch_up: i32,
    retention_class_id: i16,
    request_digest: Uuid,
    input: Vec<u8>,
    pattern: SchedulePattern,
    time_zone: String,
}

async fn read_schedule_definition_row_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    schedule_name_id: i32,
    deadline: WorkDeadline,
) -> Result<Option<StoredScheduleDefRow>, ScheduleError> {
    let rows = query_in(
        tx,
        log,
        &READ_SCHEDULE_DEFINITION_BY_ID
            .bind()
            .value(&schedule_name_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let name: String =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "name").map_err(BrokerError::from)?;
    let target_kind: i16 =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "target_kind").map_err(BrokerError::from)?;
    let task_name_id: Option<i32> =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "task_name_id").map_err(BrokerError::from)?;
    let priority: Option<i16> =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "priority").map_err(BrokerError::from)?;
    let deadline_after_us: Option<i64> =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "deadline_after_us")
            .map_err(BrokerError::from)?;
    let catch_up: i32 =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "catch_up").map_err(BrokerError::from)?;
    let retention_class_id: i16 =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "retention_class_id")
            .map_err(BrokerError::from)?;
    let request_digest: Uuid = column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "request_digest")
        .map_err(BrokerError::from)?;
    let input: Vec<u8> =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "input").map_err(BrokerError::from)?;
    let pattern_text: String =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "pattern").map_err(BrokerError::from)?;
    let pattern = parse_schedule_pattern(&pattern_text).map_err(|err| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_SCHEDULE_DEFINITION_BY_ID.name(),
            reason: format!("stored pattern for {name:?} is unreadable: {err}"),
        })
    })?;
    let time_zone: String =
        column(&row, &READ_SCHEDULE_DEFINITION_BY_ID, "time_zone").map_err(BrokerError::from)?;

    Ok(Some(StoredScheduleDefRow {
        name,
        target_kind,
        task_name_id,
        priority,
        deadline_after_us,
        catch_up,
        retention_class_id,
        request_digest,
        input,
        pattern,
        time_zone,
    }))
}

fn build_prepared_fire_send(
    def: &StoredScheduleDefRow,
    task_meta: &TaskFireMetadata,
    fire_id: Uuid,
    fire_time: DateTime<Utc>,
    db_now: DateTime<Utc>,
) -> PreparedTaskSend {
    let due_at = fire_time.min(db_now);
    let deadline = def.deadline_after_us.and_then(|us| {
        fire_time
            .checked_add_signed(ChronoDuration::microseconds(us))
            .map(|instant| TaskSendDeadline::At {
                instant,
                scope: DeadlineScope::BeforeEveryAttempt,
            })
    });
    PreparedTaskSend {
        task_run_id: fire_id,
        task_name: task_meta.task_name.clone(),
        queue_override: None,
        priority: def.priority.unwrap_or(task_meta.queue_priority),
        max_attempts: task_meta.max_attempts,
        retention_class_id: def.retention_class_id,
        request_digest: def.request_digest,
        encoded_input: def.input.clone(),
        sent_at: db_now,
        due: TaskSendDue::At(due_at),
        deadline,
        once: None,
        declared_run_limit: task_meta.declared_run_limit.clone(),
        trace: None,
    }
}

async fn record_refused_fire_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    schedule_name_id: i32,
    fire_time: DateTime<Utc>,
    refused_at: DateTime<Utc>,
    skipped_before: i32,
    cause: ScheduleRefusalCause,
    deadline: WorkDeadline,
) -> Result<(), ScheduleError> {
    let cause_code = cause.to_db_code();
    let _ = execute_in(
        tx,
        log,
        &INSERT_SCHEDULE_FIRE_REFUSAL_AND_FEED
            .bind()
            .value(&fire_time)
            .value(&refused_at)
            .value(&schedule_name_id)
            .value(&skipped_before)
            .value(&cause_code)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// 6. Automatic firing: fire_schedule_slot
// ---------------------------------------------------------------------------

/// Fire up to `max_batch` due slots (clamped to `1..=MAX_SCHEDULE_FIRE_BATCH`)
/// for `schedule_name_id` in one synchronous `READ COMMITTED` transaction.
///
/// Multi-scheduler safety:
/// - Acquires `horsies_schedule_state WHERE schedule_name_id = $1 FOR UPDATE`
///   as its first lock, reading the latest committed `firing_state` and
///   `next_fire_at`.
/// - Reads `horsies_schedule_definitions` in a separate statement after the lock
///   so any concurrent update or removal committed while waiting is observed.
/// - Derives deterministic UUIDv7 `fire_id = try_mint_schedule_fire_id(name, fire_time)`
///   and checks `request_digest` idempotency across task retention classes,
///   guaranteeing at most one run per `(schedule, fire_time)` across any number
///   of concurrent schedulers.
pub(crate) async fn fire_schedule_slot(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    schedule_name_id: i32,
    max_batch: usize,
) -> Result<FireScheduleSlotOutcome, ScheduleError> {
    let batch_cap = max_batch.clamp(1, MAX_SCHEDULE_FIRE_BATCH);
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = fire_schedule_slot_in_tx(&mut tx, log, schedule_name_id, batch_cap, deadline).await;
    match res {
        Ok((outcome, should_commit, notify)) => {
            if should_commit {
                commit_or_outcome_unknown(tx, deadline).await?;
                if notify {
                    if let Some(open_pools) = notice_pump {
                        NoticePump::poke(open_pools);
                    }
                }
            } else {
                let _ = roll_back(tx, deadline).await;
            }
            Ok(outcome)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

async fn fire_schedule_slot_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    schedule_name_id: i32,
    batch_cap: usize,
    deadline: WorkDeadline,
) -> Result<(FireScheduleSlotOutcome, bool, bool), ScheduleError> {
    // 1. Lock horsies_schedule_state FOR UPDATE first.
    let state_rows = query_in(
        tx,
        log,
        &LOCK_SCHEDULE_STATE_FOR_UPDATE
            .bind()
            .value(&schedule_name_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(state_row) = first_row(state_rows) else {
        return Ok((FireScheduleSlotOutcome::NotFoundOrRemoved, false, false));
    };

    let current_next_fire_at: DateTime<Utc> =
        column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "next_fire_at")
            .map_err(BrokerError::from)?;
    let resumed_at: Option<DateTime<Utc>> =
        column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "resumed_at")
            .map_err(BrokerError::from)?;
    let old_fire_count: i32 = column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "fire_count")
        .map_err(BrokerError::from)?;
    let old_skipped: i32 = column(
        &state_row,
        &LOCK_SCHEDULE_STATE_FOR_UPDATE,
        "skipped_since_fire",
    )
    .map_err(BrokerError::from)?;
    let firing_state: i16 = column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "firing_state")
        .map_err(BrokerError::from)?;
    let db_now: DateTime<Utc> =
        column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "db_now").map_err(BrokerError::from)?;

    if current_next_fire_at > db_now {
        return Ok((
            FireScheduleSlotOutcome::NotDueYet {
                next_fire_at: current_next_fire_at,
            },
            false,
            false,
        ));
    }

    // 2. Read horsies_schedule_definitions in a separate query AFTER acquiring the row lock.
    let Some(def) = read_schedule_definition_row_in_tx(tx, log, schedule_name_id, deadline).await?
    else {
        return Ok((FireScheduleSlotOutcome::NotFoundOrRemoved, false, false));
    };

    // 3. Paused schedules advance next_fire_at past db_now and count elapsed slots as skipped.
    if firing_state == SCHEDULE_FIRING_STATE_PAUSED {
        let Some(skip_plan) =
            compute_paused_skip(&def.pattern, &def.time_zone, current_next_fire_at, db_now)
                .map_err(|err| ScheduleError::InvalidTimezone {
                    timezone: def.time_zone.clone(),
                    reason: err.to_string(),
                })?
        else {
            return Ok((
                FireScheduleSlotOutcome::NotDueYet {
                    next_fire_at: current_next_fire_at,
                },
                false,
                false,
            ));
        };
        let new_skipped = old_skipped.saturating_add(skip_plan.skipped);
        let _ = execute_in(
            tx,
            log,
            &UPDATE_SCHEDULE_STATE_AFTER_SKIP
                .bind()
                .value(&schedule_name_id)
                .value(&skip_plan.next_fire_at)
                .value(&new_skipped)
                .value(&db_now)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        return Ok((
            FireScheduleSlotOutcome::PausedSkipped {
                skipped: skip_plan.skipped,
                next_fire_at: skip_plan.next_fire_at,
            },
            true,
            false,
        ));
    }

    // 4. Plan due slots (respecting resumed_at, catch_up >= 1, and batch_cap).
    let Some(plan) = compute_due_slots(
        &def.pattern,
        &def.time_zone,
        current_next_fire_at,
        resumed_at,
        def.catch_up,
        db_now,
        batch_cap,
    )
    .map_err(|err| ScheduleError::InvalidTimezone {
        timezone: def.time_zone.clone(),
        reason: err.to_string(),
    })?
    else {
        return Ok((
            FireScheduleSlotOutcome::NotDueYet {
                next_fire_at: current_next_fire_at,
            },
            false,
            false,
        ));
    };

    let mut pending_skipped = old_skipped.saturating_add(plan.skipped);

    if plan.slots_to_fire.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &UPDATE_SCHEDULE_STATE_AFTER_SKIP
                .bind()
                .value(&schedule_name_id)
                .value(&plan.next_fire_at)
                .value(&pending_skipped)
                .value(&db_now)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        return Ok((
            FireScheduleSlotOutcome::Processed {
                slots: Vec::new(),
                skipped_without_fire: plan.skipped,
                next_fire_at: plan.next_fire_at,
                has_more_due: plan.next_fire_at <= db_now,
            },
            true,
            false,
        ));
    }

    if def.target_kind != SCHEDULE_TARGET_TASK {
        return Err(ScheduleError::WorkflowTargetNotSupported {
            name: def.name.clone(),
        });
    }
    let Some(task_name_id) = def.task_name_id else {
        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_SCHEDULE_DEFINITION_BY_ID.name(),
            reason: format!("task schedule {:?} missing task_name_id", def.name),
        })
        .into());
    };

    let task_meta = load_task_fire_metadata_in_tx(tx, log, task_name_id, deadline).await?;
    let task_classes = load_task_retention_classes_in_tx(tx, log, deadline).await?;

    let mut slot_outcomes = Vec::with_capacity(plan.slots_to_fire.len());
    let mut created_count: i32 = 0;
    let mut last_created_fire_time: Option<DateTime<Utc>> = None;
    let mut last_created_run_id: Option<Uuid> = None;
    let mut should_poke_notice = false;

    for fire_time in plan.slots_to_fire {
        let fire_id = try_mint_schedule_fire_id(&def.name, fire_time).map_err(|err| {
            BrokerError::HistoryReadContract(format!(
                "cannot mint fire_id for schedule {:?} at {fire_time}: {err}",
                def.name
            ))
        })?;

        // Probe across all task retention classes before attempting insert.
        if let Some(existing) = probe_existing_fire_run_in_tx(
            tx,
            log,
            fire_id,
            def.retention_class_id,
            &task_classes,
            deadline,
        )
        .await?
        {
            if existing.origin == 2
                && existing.schedule_name_id == Some(schedule_name_id)
                && existing.request_digest == Some(def.request_digest)
            {
                slot_outcomes.push(FireSlotOutcome::AlreadyFired {
                    fire_time,
                    task_run_id: fire_id,
                });
            } else {
                let skipped_for_row = pending_skipped;
                record_refused_fire_in_tx(
                    tx,
                    log,
                    schedule_name_id,
                    fire_time,
                    db_now,
                    skipped_for_row,
                    ScheduleRefusalCause::FireTimeHeldByAnotherRun,
                    deadline,
                )
                .await?;
                pending_skipped = 0;
                slot_outcomes.push(FireSlotOutcome::Refused {
                    fire_time,
                    cause: ScheduleRefusalCause::FireTimeHeldByAnotherRun,
                    skipped_before: skipped_for_row,
                    refused_at: db_now,
                });
            }
            continue;
        }

        let prepared_send = build_prepared_fire_send(&def, &task_meta, fire_id, fire_time, db_now);
        let lineage = ScheduleFireLineage {
            schedule_name_id,
            fired_by: SCHEDULE_FIRED_BY_SCHEDULER,
            fire_command_id: None,
            skipped_before: pending_skipped,
        };

        log.log_script(&SAVEPOINT_FIRE_SLOT);
        tx.run_script(&SAVEPOINT_FIRE_SLOT, deadline)
            .await
            .map_err(BrokerError::from)?;

        let apply_res =
            apply_schedule_fire_item_on_tx(tx, log, &prepared_send, lineage, deadline).await;

        match apply_res {
            Ok(applied) => {
                log.log_script(&RELEASE_SAVEPOINT_FIRE_SLOT);
                tx.run_script(&RELEASE_SAVEPOINT_FIRE_SLOT, deadline)
                    .await
                    .map_err(BrokerError::from)?;

                let route_id = match applied.answer.items.first() {
                    Some(SendItemOutcome::Sent { route_id, .. }) => *route_id,
                    _ => 0,
                };
                if !applied.notice_routes.is_empty() || applied.state7_drained > 0 {
                    should_poke_notice = true;
                }
                let skipped_for_run = pending_skipped;
                pending_skipped = 0;
                created_count = created_count.saturating_add(1);
                last_created_fire_time = Some(fire_time);
                last_created_run_id = Some(fire_id);
                slot_outcomes.push(FireSlotOutcome::Fired {
                    fire_time,
                    task_run_id: fire_id,
                    skipped_before: skipped_for_run,
                    route_id,
                });
            }
            Err(send_err) => {
                log.log_script(&ROLLBACK_SAVEPOINT_FIRE_SLOT);
                tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_FIRE_SLOT, deadline)
                    .await
                    .map_err(BrokerError::from)?;
                log.log_script(&RELEASE_SAVEPOINT_FIRE_SLOT);
                tx.run_script(&RELEASE_SAVEPOINT_FIRE_SLOT, deadline)
                    .await
                    .map_err(BrokerError::from)?;

                let maybe_refusal = match send_err {
                    SendTaskError::IdRangeNotOpen { .. } => {
                        Some(ScheduleRefusalCause::IdRangeClosed)
                    }
                    SendTaskError::RunLimitFull { .. } => Some(ScheduleRefusalCause::RunLimitFull),
                    SendTaskError::QueueNotServedForTaskMode { .. } => {
                        Some(ScheduleRefusalCause::QueueNotServedForTaskMode)
                    }
                    SendTaskError::ValueOverRegisteredLimit { .. }
                    | SendTaskError::BatchTooLarge { .. } => {
                        Some(ScheduleRefusalCause::ValueOverRegisteredLimit)
                    }
                    SendTaskError::TaskRunIdConflict { .. } => {
                        // Re-probe after conflict to distinguish AlreadyFired vs HeldByAnotherRun.
                        if let Some(existing) = probe_existing_fire_run_in_tx(
                            tx,
                            log,
                            fire_id,
                            def.retention_class_id,
                            &task_classes,
                            deadline,
                        )
                        .await?
                        {
                            if existing.origin == 2
                                && existing.schedule_name_id == Some(schedule_name_id)
                                && existing.request_digest == Some(def.request_digest)
                            {
                                slot_outcomes.push(FireSlotOutcome::AlreadyFired {
                                    fire_time,
                                    task_run_id: fire_id,
                                });
                                None
                            } else {
                                Some(ScheduleRefusalCause::FireTimeHeldByAnotherRun)
                            }
                        } else {
                            Some(ScheduleRefusalCause::FireTimeHeldByAnotherRun)
                        }
                    }
                    SendTaskError::Broker(b) => return Err(ScheduleError::Broker(b)),
                    other => {
                        return Err(BrokerError::HistoryReadContract(format!(
                            "unexpected send refusal firing schedule {:?} at {fire_time}: {other}",
                            def.name
                        ))
                        .into());
                    }
                };

                if let Some(cause) = maybe_refusal {
                    let skipped_for_row = pending_skipped;
                    record_refused_fire_in_tx(
                        tx,
                        log,
                        schedule_name_id,
                        fire_time,
                        db_now,
                        skipped_for_row,
                        cause,
                        deadline,
                    )
                    .await?;
                    pending_skipped = 0;
                    slot_outcomes.push(FireSlotOutcome::Refused {
                        fire_time,
                        cause,
                        skipped_before: skipped_for_row,
                        refused_at: db_now,
                    });
                }
            }
        }
    }

    // 5. Advance horsies_schedule_state preserving last_fire CHECK invariants.
    if let (Some(fire_at), Some(subject_id)) = (last_created_fire_time, last_created_run_id) {
        let new_fire_count = old_fire_count.saturating_add(created_count);
        let _ = execute_in(
            tx,
            log,
            &UPDATE_SCHEDULE_STATE_AFTER_FIRE
                .bind()
                .value(&schedule_name_id)
                .value(&plan.next_fire_at)
                .value(&fire_at)
                .value(&subject_id)
                .value(&new_fire_count)
                .value(&pending_skipped)
                .value(&db_now)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    } else {
        let _ = execute_in(
            tx,
            log,
            &UPDATE_SCHEDULE_STATE_AFTER_SKIP
                .bind()
                .value(&schedule_name_id)
                .value(&plan.next_fire_at)
                .value(&pending_skipped)
                .value(&db_now)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    }

    Ok((
        FireScheduleSlotOutcome::Processed {
            slots: slot_outcomes,
            skipped_without_fire: 0,
            next_fire_at: plan.next_fire_at,
            has_more_due: plan.next_fire_at <= db_now,
        },
        true,
        should_poke_notice,
    ))
}

// ---------------------------------------------------------------------------
// 7. Manual slot firing: fire_schedule_now (fire_slot, kind 16, answer 3)
// ---------------------------------------------------------------------------

/// Manually fire a specific slot `request.fire_time` of a live schedule
/// (operator command kind `16`, answer `3`).
///
/// Works even when the schedule is paused or when a previous automatic fire of
/// `fire_time` was refused. Writes NO `horsies_schedule_fire_refusals` row on
/// refusal, and writes NO `horsies_operator_commands` row when the slot was
/// already fired (`AlreadyFired`).
pub(crate) async fn fire_schedule_now(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    request: &FireScheduleNowRequest,
) -> Result<FireScheduleNowOutcome, ScheduleError> {
    validate_operator_command_fields(&request.name, request.command_id, &request.operator_reason)?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = fire_schedule_now_in_tx(&mut tx, log, request, deadline).await;
    match res {
        Ok((outcome, true, notify)) => {
            commit_or_outcome_unknown(tx, deadline).await?;
            if notify {
                if let Some(open_pools) = notice_pump {
                    NoticePump::poke(open_pools);
                }
            }
            Ok(outcome)
        }
        Ok((outcome, false, _)) => {
            let _ = roll_back(tx, deadline).await;
            wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            Ok(outcome)
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

async fn fire_schedule_now_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &FireScheduleNowRequest,
    deadline: WorkDeadline,
) -> Result<(FireScheduleNowOutcome, bool, bool), ScheduleError> {
    let name_rows = query_in(
        tx,
        log,
        &LOOKUP_SCHEDULE_NAME.bind().value(&request.name).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(name_row) = first_row(name_rows) else {
        return Err(ScheduleError::ScheduleNotRegistered {
            name: request.name.clone(),
        });
    };
    let schedule_name_id: i32 =
        column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id").map_err(BrokerError::from)?;

    // First row lock: horsies_schedule_state FOR UPDATE.
    let state_rows = query_in(
        tx,
        log,
        &LOCK_SCHEDULE_STATE_FOR_UPDATE
            .bind()
            .value(&schedule_name_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    // Probe operator command idempotency before ScheduleWasRemoved so repeats
    // of a committed fire_slot always answer AlreadyApplied.
    if let OperatorCommandProbe::AlreadyApplied {
        applied_at,
        answer_detail,
        ..
    } = probe_operator_command_in_tx(
        tx,
        log,
        request.command_id,
        OPERATOR_COMMAND_SCHEDULE_FIRE_SLOT,
        Some(schedule_name_id),
        deadline,
    )
    .await?
    {
        let detail_bytes = answer_detail.ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: PROBE_SCHEDULE_OPERATOR_COMMAND.name(),
                reason: "fire_slot operator command missing answer_detail".to_owned(),
            })
        })?;
        let (task_run_id, _) = decode_fire_slot_answer_detail(&detail_bytes)?;
        return Ok((
            FireScheduleNowOutcome::AlreadyApplied {
                schedule_name_id,
                task_run_id,
                applied_at,
            },
            false,
            false,
        ));
    }

    let Some(state_row) = first_row(state_rows) else {
        return Err(ScheduleError::ScheduleWasRemoved {
            name: request.name.clone(),
        });
    };
    let current_next_fire_at: DateTime<Utc> =
        column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "next_fire_at")
            .map_err(BrokerError::from)?;
    let db_now: DateTime<Utc> =
        column(&state_row, &LOCK_SCHEDULE_STATE_FOR_UPDATE, "db_now").map_err(BrokerError::from)?;

    let Some(def) = read_schedule_definition_row_in_tx(tx, log, schedule_name_id, deadline).await?
    else {
        return Err(ScheduleError::ScheduleWasRemoved {
            name: request.name.clone(),
        });
    };

    let valid_slot = is_fire_time_of_pattern(
        &def.pattern,
        &def.time_zone,
        request.fire_time,
        Some(current_next_fire_at),
    )
    .map_err(|err| ScheduleError::InvalidTimezone {
        timezone: def.time_zone.clone(),
        reason: err.to_string(),
    })?;
    if !valid_slot {
        return Err(ScheduleError::NotAFireTimeOfPattern {
            name: request.name.clone(),
            fire_time: request.fire_time,
        });
    }

    if def.target_kind != SCHEDULE_TARGET_TASK {
        return Err(ScheduleError::WorkflowTargetNotSupported {
            name: def.name.clone(),
        });
    }
    let Some(task_name_id) = def.task_name_id else {
        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_SCHEDULE_DEFINITION_BY_ID.name(),
            reason: format!("task schedule {:?} missing task_name_id", def.name),
        })
        .into());
    };

    let fire_id = try_mint_schedule_fire_id(&def.name, request.fire_time).map_err(|err| {
        BrokerError::HistoryReadContract(format!(
            "cannot mint fire_id for schedule {:?} at {}: {err}",
            def.name, request.fire_time
        ))
    })?;

    let task_classes = load_task_retention_classes_in_tx(tx, log, deadline).await?;
    if let Some(existing) = probe_existing_fire_run_in_tx(
        tx,
        log,
        fire_id,
        def.retention_class_id,
        &task_classes,
        deadline,
    )
    .await?
    {
        if existing.origin == 2
            && existing.schedule_name_id == Some(schedule_name_id)
            && existing.request_digest == Some(def.request_digest)
        {
            return Ok((
                FireScheduleNowOutcome::AlreadyFired {
                    schedule_name_id,
                    fire_time: request.fire_time,
                    task_run_id: fire_id,
                },
                false,
                false,
            ));
        }
        return Err(ScheduleError::FireTimeHeldByAnotherRun {
            name: request.name.clone(),
            fire_time: request.fire_time,
            existing_task_run_id: fire_id,
        });
    }

    let task_meta = load_task_fire_metadata_in_tx(tx, log, task_name_id, deadline).await?;
    let prepared_send =
        build_prepared_fire_send(&def, &task_meta, fire_id, request.fire_time, db_now);
    let lineage = ScheduleFireLineage {
        schedule_name_id,
        fired_by: SCHEDULE_FIRED_BY_COMMAND,
        fire_command_id: Some(request.command_id),
        skipped_before: 0,
    };

    let applied =
        match apply_schedule_fire_item_on_tx(tx, log, &prepared_send, lineage, deadline).await {
            Ok(applied) => applied,
            Err(SendTaskError::IdRangeNotOpen { .. }) => {
                return Err(ScheduleError::IdRangeClosed {
                    name: request.name.clone(),
                    fire_time: request.fire_time,
                });
            }
            Err(SendTaskError::RunLimitFull { limit_name, .. }) => {
                return Err(ScheduleError::RunLimitFull {
                    name: request.name.clone(),
                    fire_time: request.fire_time,
                    limit_name,
                });
            }
            Err(SendTaskError::QueueNotServedForTaskMode { .. }) => {
                return Err(ScheduleError::QueueNotServedForTaskMode {
                    name: request.name.clone(),
                    fire_time: request.fire_time,
                });
            }
            Err(SendTaskError::ValueOverRegisteredLimit {
                actual_bytes,
                limit_bytes,
                ..
            }) => {
                return Err(ScheduleError::ValueOverRegisteredLimit {
                    actual_bytes,
                    limit_bytes,
                });
            }
            Err(SendTaskError::BatchTooLarge {
                total_bytes,
                limit_bytes,
            }) => {
                return Err(ScheduleError::ValueOverRegisteredLimit {
                    actual_bytes: total_bytes,
                    limit_bytes,
                });
            }
            Err(SendTaskError::TaskRunIdConflict { .. }) => {
                return Err(ScheduleError::FireTimeHeldByAnotherRun {
                    name: request.name.clone(),
                    fire_time: request.fire_time,
                    existing_task_run_id: fire_id,
                });
            }
            Err(SendTaskError::Broker(b)) => return Err(ScheduleError::Broker(b)),
            Err(other) => {
                return Err(BrokerError::HistoryReadContract(format!(
                    "unexpected send refusal on fire_slot for {:?} at {}: {other}",
                    request.name, request.fire_time
                ))
                .into());
            }
        };

    let route_id = match applied.answer.items.first() {
        Some(SendItemOutcome::Sent { route_id, .. }) => *route_id,
        _ => 0,
    };
    let should_poke_notice = !applied.notice_routes.is_empty() || applied.state7_drained > 0;

    let answer_detail = Some(encode_fire_slot_answer_detail(
        fire_id,
        def.retention_class_id,
    ));
    let _ = execute_in(
        tx,
        log,
        &INSERT_SCHEDULE_OPERATOR_COMMAND
            .bind()
            .value(&request.command_id)
            .value(&db_now)
            .value(&schedule_name_id)
            .value(&OPERATOR_COMMAND_SCHEDULE_FIRE_SLOT)
            .value(&OPERATOR_COMMAND_ANSWER_RUN_CREATED)
            .value(&answer_detail)
            .value(&request.operator_reason)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    Ok((
        FireScheduleNowOutcome::Fired {
            schedule_name_id,
            fire_time: request.fire_time,
            task_run_id: fire_id,
            route_id,
        },
        true,
        should_poke_notice,
    ))
}

// ---------------------------------------------------------------------------
// 8. Paginated fire history: list_fires
// ---------------------------------------------------------------------------

fn timestamp_to_lower_uuid_bound(ts: DateTime<Utc>) -> Uuid {
    let ms = u64::try_from(ts.timestamp_millis()).unwrap_or(0);
    boundary_uuid_from_millis(ms)
}

fn timestamp_to_upper_exclusive_uuid_bound(ts: DateTime<Utc>) -> Uuid {
    let ms = u64::try_from(ts.timestamp_millis())
        .unwrap_or(0)
        .saturating_add(1);
    boundary_uuid_from_millis(ms)
}

fn col_unnamed<'a, T: crate::db::FromSql<'a>>(
    row: &'a crate::db::Row,
    statement: &'static str,
    column_name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(column_name).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: column_name,
            cause,
        })
    })
}

fn derive_fire_run_state(
    live_state: Option<i16>,
    end_outcome: Option<i16>,
) -> Result<(TaskRunStateCode, Option<RunEndKind>), BrokerError> {
    if let Some(outcome_code) = end_outcome {
        let end_kind = RunEndKind::from_db_code(outcome_code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "schedules_list_fires_leaf",
                reason: format!("unknown task run end outcome {outcome_code}"),
            })
        })?;
        return Ok((TaskRunStateCode::Ended, Some(end_kind)));
    }
    let state_code = match live_state.and_then(AttemptQueueState::from_db_code) {
        Some(
            AttemptQueueState::Waiting
            | AttemptQueueState::WaitsForLimitPlace
            | AttemptQueueState::ArrivesWhenDue,
        ) => TaskRunStateCode::Waiting,
        Some(AttemptQueueState::Claimed) => TaskRunStateCode::Claimed,
        Some(AttemptQueueState::Begun) => TaskRunStateCode::Running,
        Some(AttemptQueueState::Parked) => TaskRunStateCode::WaitsForWorkflowRun,
        Some(AttemptQueueState::StopRequested) => TaskRunStateCode::Cancelling,
        None => TaskRunStateCode::Waiting,
    };
    Ok((state_code, None))
}

/// Keyset-paginated listing of fired task runs (`origin = 2`) merged with
/// refused fires (`horsies_schedule_fire_refusals`) for `request.schedule_name`,
/// ordered newest-first (`fire_time DESC, entry_kind ASC, run_id DESC`).
///
/// Works for both live and removed schedules (uses `horsies_schedule_names`).
/// Executes inside one `REPEATABLE READ` snapshot using leaf-named,
/// `SAVEPOINT`-guarded (`42P01`-safe) queries on `horsies_task_runs_<leaf>`
/// and `horsies_task_run_ends_<leaf>` naming both PK columns.
pub(crate) async fn list_fires(
    pool: &CorePool,
    log: StatementLog,
    request: &ScheduleFiresPageRequest,
) -> Result<ScheduleFiresPage, ScheduleError> {
    validate_schedule_name(&request.schedule_name)?;
    validate_page_size(request.size)?;

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = list_fires_in_tx(&mut tx, log, request, deadline).await;
    let _ = roll_back(tx, deadline).await;
    res
}

async fn list_fires_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &ScheduleFiresPageRequest,
    deadline: WorkDeadline,
) -> Result<ScheduleFiresPage, ScheduleError> {
    let name_rows = query_in(
        tx,
        log,
        &LOOKUP_SCHEDULE_NAME
            .bind()
            .value(&request.schedule_name)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(name_row) = first_row(name_rows) else {
        return Err(ScheduleError::ScheduleNotRegistered {
            name: request.schedule_name.clone(),
        });
    };
    let schedule_name_id: i32 =
        column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id").map_err(BrokerError::from)?;

    // Short-circuit empty window.
    if let (Some(from), Some(to)) = (request.from, request.to) {
        if from > to {
            return Ok(ScheduleFiresPage {
                schedule_name_id,
                entries: Vec::new(),
                next_cursor: None,
                has_more: false,
            });
        }
    }

    let min_id: Option<Uuid> = request.from.map(timestamp_to_lower_uuid_bound);
    let mut max_id_exclusive: Option<Uuid> =
        request.to.map(timestamp_to_upper_exclusive_uuid_bound);

    let mut refusal_to_inclusive: Option<DateTime<Utc>> = request.to;
    let mut refusal_before_exclusive: Option<DateTime<Utc>> = None;

    if let Some(after) = request.after {
        if after.entry_kind == FIRE_ENTRY_KIND_FIRED {
            max_id_exclusive = Some(match max_id_exclusive {
                Some(existing) => existing.min(after.run_id),
                None => after.run_id,
            });
            refusal_to_inclusive = Some(match refusal_to_inclusive {
                Some(existing) => existing.min(after.fire_time),
                None => after.fire_time,
            });
        } else {
            let cursor_bound = timestamp_to_lower_uuid_bound(after.fire_time);
            max_id_exclusive = Some(match max_id_exclusive {
                Some(existing) => existing.min(cursor_bound),
                None => cursor_bound,
            });
            refusal_before_exclusive = Some(after.fire_time);
        }
    }

    let limit_plus_one = (request.size as i64) + 1;
    let mut merged: Vec<ScheduleFireEntry> = Vec::with_capacity(request.size.saturating_mul(2) + 2);

    // 1. Collect candidate leaf pairs (runs_leaf, ends_leaf, class_id) for family 1.
    let mut leaves: Vec<(i16, String, String)> = Vec::new();
    let period_rows = query_in(tx, log, &LOAD_TASK_PERIOD_LEAVES.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    for row in &period_rows {
        let class_id: i16 = column(row, &LOAD_TASK_PERIOD_LEAVES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let lower_at: DateTime<Utc> =
            column(row, &LOAD_TASK_PERIOD_LEAVES, "lower_at").map_err(BrokerError::from)?;
        let lower_id: Uuid =
            column(row, &LOAD_TASK_PERIOD_LEAVES, "lower_id").map_err(BrokerError::from)?;
        let upper_id: Uuid =
            column(row, &LOAD_TASK_PERIOD_LEAVES, "upper_id").map_err(BrokerError::from)?;

        // Prune period leaves completely outside [min_id, max_id_exclusive).
        if let Some(min) = min_id {
            if upper_id <= min {
                continue;
            }
        }
        if let Some(max_ex) = max_id_exclusive {
            if lower_id >= max_ex {
                continue;
            }
        }

        let lower_date = lower_at.date_naive();
        let runs_leaf = period_leaf_name("horsies_task_runs", class_id, lower_date)
            .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?
            .as_str()
            .to_owned();
        let ends_leaf = period_leaf_name("horsies_task_run_ends", class_id, lower_date)
            .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?
            .as_str()
            .to_owned();
        leaves.push((class_id, runs_leaf, ends_leaf));
    }

    let classes = load_task_retention_classes_in_tx(tx, log, deadline).await?;
    for &(class_id, meta) in &classes {
        if matches!(meta, RetentionClassMeta::Forever) {
            let runs_leaf = class_partition_name("horsies_task_runs", class_id)
                .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?
                .as_str()
                .to_owned();
            let ends_leaf = class_partition_name("horsies_task_run_ends", class_id)
                .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?
                .as_str()
                .to_owned();
            leaves.push((class_id, runs_leaf, ends_leaf));
        }
    }

    // 2. Probe each candidate leaf inside a SAVEPOINT (42P01-safe).
    let leaf_range_empty = match (min_id, max_id_exclusive) {
        (Some(min), Some(max_ex)) => min >= max_ex,
        _ => false,
    };
    if !leaf_range_empty {
        for (class_id, runs_leaf, ends_leaf) in leaves {
            let sql = format!(
                "SELECT \
                     t.id, \
                     t.retention_class_id, \
                     t.task_name_id, \
                     tn.name AS task_name, \
                     t.fired_by, \
                     t.fire_command_id, \
                     t.skipped_before, \
                     t.sent_at, \
                     horsies_uuid_time(t.id) AS fire_time, \
                     q.state AS live_state, \
                     e.outcome AS end_outcome, \
                     e.ended_at AS ended_at \
                 FROM {runs_leaf} t \
                 JOIN horsies_task_names tn ON tn.task_name_id = t.task_name_id \
                 LEFT JOIN horsies_attempt_queue q ON q.task_run_id = t.id \
                 LEFT JOIN {ends_leaf} e \
                   ON e.task_run_id = t.id \
                  AND e.retention_class_id = t.retention_class_id \
                 WHERE t.origin = 2 \
                   AND t.schedule_name_id = $1 \
                   AND t.retention_class_id = $2 \
                   AND ($3::uuid IS NULL OR t.id >= $3) \
                   AND ($4::uuid IS NULL OR t.id < $4) \
                 ORDER BY t.id DESC \
                 LIMIT $5"
            );

            log.log_script(&SAVEPOINT_LEAF_PROBE);
            tx.run_script(&SAVEPOINT_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;

            let query_res = query_unnamed_in(
                tx,
                log,
                "schedules_list_fires_leaf",
                &sql,
                &[
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Int8,
                ],
                &[
                    &schedule_name_id,
                    &class_id,
                    &min_id,
                    &max_id_exclusive,
                    &limit_plus_one,
                ],
                deadline,
            )
            .await;

            match query_res {
                Ok(rows) => {
                    log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
                    tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                        .await
                        .map_err(BrokerError::from)?;

                    for row in rows {
                        let task_run_id: Uuid =
                            col_unnamed(&row, "schedules_list_fires_leaf", "id")?;
                        let retention_class_id: i16 =
                            col_unnamed(&row, "schedules_list_fires_leaf", "retention_class_id")?;
                        let task_name_id: i32 =
                            col_unnamed(&row, "schedules_list_fires_leaf", "task_name_id")?;
                        let task_name: String =
                            col_unnamed(&row, "schedules_list_fires_leaf", "task_name")?;
                        let fired_by_code: i16 =
                            col_unnamed(&row, "schedules_list_fires_leaf", "fired_by")?;
                        let fired_by =
                            ScheduleFiredBy::from_db_code(fired_by_code).ok_or_else(|| {
                                BrokerError::RowDecode(RowDecodeError::Shape {
                                    statement: "schedules_list_fires_leaf",
                                    reason: format!("unknown fired_by code {fired_by_code}"),
                                })
                            })?;
                        let fire_command_id: Option<Uuid> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "fire_command_id")?;
                        let skipped_before: i32 =
                            col_unnamed(&row, "schedules_list_fires_leaf", "skipped_before")?;
                        let sent_at: DateTime<Utc> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "sent_at")?;
                        let fire_time: DateTime<Utc> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "fire_time")?;
                        let live_state: Option<i16> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "live_state")?;
                        let end_outcome_raw: Option<i16> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "end_outcome")?;
                        let ended_at: Option<DateTime<Utc>> =
                            col_unnamed(&row, "schedules_list_fires_leaf", "ended_at")?;
                        let (state_code, end_outcome) =
                            derive_fire_run_state(live_state, end_outcome_raw)?;
                        merged.push(ScheduleFireEntry {
                            fire_time,
                            kind: ScheduleFireEntryKind::FiredRun {
                                task_run_id,
                                retention_class_id,
                                task_name_id,
                                task_name,
                                fired_by,
                                fire_command_id,
                                skipped_before,
                                sent_at,
                                state_code,
                                end_outcome,
                                ended_at,
                            },
                        });
                    }
                }
                Err(failure) if is_undefined_table(&failure) => {
                    log.log_script(&ROLLBACK_SAVEPOINT_LEAF_PROBE);
                    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_LEAF_PROBE, deadline)
                        .await
                        .map_err(BrokerError::from)?;
                    log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
                    tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
                        .await
                        .map_err(BrokerError::from)?;
                }
                Err(failure) => return Err(BrokerError::from(failure).into()),
            }
        }
    }

    // 3. Query refused fires from horsies_schedule_fire_refusals.
    let refusal_rows = query_in(
        tx,
        log,
        &LIST_SCHEDULE_FIRE_REFUSALS
            .bind()
            .value(&schedule_name_id)
            .value(&request.from)
            .value(&refusal_to_inclusive)
            .value(&refusal_before_exclusive)
            .value(&limit_plus_one)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    for row in &refusal_rows {
        let fire_time: DateTime<Utc> =
            column(row, &LIST_SCHEDULE_FIRE_REFUSALS, "fire_time").map_err(BrokerError::from)?;
        let refused_at: DateTime<Utc> =
            column(row, &LIST_SCHEDULE_FIRE_REFUSALS, "refused_at").map_err(BrokerError::from)?;
        let skipped_before: i32 = column(row, &LIST_SCHEDULE_FIRE_REFUSALS, "skipped_before")
            .map_err(BrokerError::from)?;
        let cause_code: i16 = column(row, &LIST_SCHEDULE_FIRE_REFUSALS, "refusal_cause")
            .map_err(BrokerError::from)?;
        let cause = ScheduleRefusalCause::from_db_code(cause_code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: LIST_SCHEDULE_FIRE_REFUSALS.name(),
                reason: format!("unknown schedule refusal_cause {cause_code}"),
            })
        })?;
        merged.push(ScheduleFireEntry {
            fire_time,
            kind: ScheduleFireEntryKind::Refused {
                cause,
                refused_at,
                skipped_before,
            },
        });
    }

    // 4. Sort merged stream by (fire_time DESC, entry_kind ASC, run_id DESC) and paginate.
    merged.sort_by_key(ScheduleFireEntry::sort_key);
    let has_more = merged.len() > request.size;
    merged.truncate(request.size);
    let next_cursor = if has_more {
        merged.last().map(ScheduleFireEntry::cursor)
    } else {
        None
    };

    Ok(ScheduleFiresPage {
        schedule_name_id,
        entries: merged,
        next_cursor,
        has_more,
    })
}
