//! Registry declarations and atomic worker registration against the PostgreSQL
//! registry tables. The [`refresh`] of a live worker writes its declaration
//! again when the worker that wrote the registry last is gone.
//!
//! Registration runs in a single transaction that acquires the exclusive
//! registry order advisory lock (`pg_advisory_xact_lock(1213354829, 0)`) first
//! and alone, locks affected `horsies_schedule_state` rows in ascending
//! schedule-name order before any other write, persists all declared registry
//! entities, verifies run-limit wait acyclicity via `horsies_limit_wait_cycle()`,
//! synchronizes code-owned schedules, and writes `horsies_cluster_settings`.
//! Any conflict or cycle refusal rolls back the entire transaction so no partial
//! registry state becomes visible.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, IsolationLevel, Transaction};
use uuid::Uuid;

use crate::broker::schedules::{prepare_schedule_definition, ScheduleDeadline, ScheduleTarget};
use crate::check::CheckProblemCode;
use crate::core::config::schedule::SchedulePattern;
use crate::core::defaults::MAX_STEPS_PER_SEGMENT_MAXIMUM;
use crate::core::value_codec::ValueCodec;
use crate::db::{error_scope, ErrorScope, RefusalCause, StatementFailure, UnknownOutcomeCause};
use crate::worker::scheduler::calculator::{
    canonical_pattern_text, initial_next_fire_at, parse_timezone,
};
use crate::workflow_engine::hooks::target_ids::{
    HookTargetKey, COUNT_HOOK_TARGETS_SQL, HOOK_TARGET_ROWS_MAXIMUM, INSERT_HOOK_TARGET_SQL,
    READ_TASK_HOOK_TARGET_SQL, READ_WORKFLOW_HOOK_TARGET_SQL,
};
use conflicts::{
    compare_run_limit_definition, compare_task_run_limit, compare_version_definition,
    compare_version_hooks, compare_version_wait_edges, compare_workflow_form,
    refuse_hook_target_rows_above_maximum, refuse_schedule_name_of_another_owner, stored_wait_edge,
    RunLimitDefinition, ScheduleOwner, TaskRunLimitBinding, VersionDefinition,
    READ_VERSION_WAIT_EDGES_SQL,
};
use permit_pools::{settle_permit_pools, DeclaredCap, PoolOwner};
use worker_configuration::ConfigurationColumns;
pub use worker_configuration::{
    ChildrenConfiguration, ModeConfiguration, StartedConfiguration, TurnConfiguration,
    TurnsConfiguration, WorkerConfiguration,
};

pub(crate) mod conflicts;
mod permit_pools;
pub(crate) mod refresh;
mod worker_configuration;

#[cfg(test)]
pub(crate) mod tests;

/// Advisory lock namespace key 1 for the exclusive registry order lock
/// (`0x4852534D`).
pub const REGISTRY_ORDER_LOCK_KEY1: i32 = 1_213_354_829;

/// Advisory lock namespace key 2 for the exclusive registry order lock.
pub const REGISTRY_ORDER_LOCK_KEY2: i32 = 0;

/// Reserved signal name automatically registered for every durable function
/// workflow (`buffer_limit = 1`) and forbidden on graph workflows.
pub const RESERVED_END_REQUEST_SIGNAL: &str = "horsies.end_request";

/// Fixed `buffer_limit` for [`RESERVED_END_REQUEST_SIGNAL`].
pub const END_REQUEST_BUFFER_LIMIT: i32 = 1;

/// Maximum number of entries allowed in each workflow definition role list
/// (`step_definitions`, `observed_definitions`, `sent_definitions`).
pub const WORKFLOW_DEFINITION_LIST_MAXIMUM: usize = 1_000;

/// Maximum number of run hooks on a single workflow version.
pub const HOOKS_PER_SUBJECT_MAXIMUM: usize = 8;

/// Upper bound on `horsies_run_limits.max_open`.
pub const RUN_LIMIT_MAXIMUM: i32 = 10_000;

/// Upper bound on `horsies_retention_classes.period_days` (50 years).
pub const RETENTION_PERIOD_MAXIMUM: i16 = 18_250;

/// Target leaf count per retention period (`leaf_days = max(1, ceil(days / 16))`).
pub const RETENTION_LEAVES_PER_PERIOD: i16 = 16;

/// Lower bound on `horsies_cluster_settings.stored_value_limit` (1 KiB).
pub const STORED_VALUE_MIN_BYTES: i64 = 1_024;

/// Upper bound on `horsies_cluster_settings.stored_value_limit` and schedule inputs (256 MiB).
pub use crate::core::defaults::STORED_VALUE_MAXIMUM;

/// Upper bound on `horsies_cluster_settings.batches_at_once`.
pub const BATCHES_AT_ONCE_MAXIMUM: i32 = 10_000;

/// Maximum number of counter stripes in one queue or cluster permit pool.
pub const MAX_PERMIT_STRIPES: i16 = 64;

pub use crate::core::defaults::QUEUE_NAME_MAX_BYTES;

/// Maximum UTF-8 byte length of general registry names: the bound of a
/// definition name.
pub const REGISTRY_NAME_MAX_BYTES: usize = crate::core::defaults::DEFINITION_NAME_MAX_BYTES;

/// Upper bound on `horsies_signal_names.buffer_limit`.
pub const MAX_SIGNAL_BUFFER_LIMIT: i32 = 10_000;

/// Upper bound on retention window settings in `horsies_cluster_settings`.
pub const MAX_CLUSTER_WINDOW_DAYS: i16 = 1_825;

/// Minimum priority value for queues, wake-ups, and schedule targets.
pub const MIN_PRIORITY: i16 = 1;

/// Maximum priority value for queues, wake-ups, and schedule targets.
pub const MAX_PRIORITY: i16 = 100;

/// Period of the registry refresh of a serving worker ([`refresh`],
/// `worker::from_manifest::registry_refresh`).
pub const REGISTRY_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Domain enums matching baseline schema codes
// ---------------------------------------------------------------------------

/// The execution mode declared on tasks, workflow versions and claim routes
/// (`execution_mode`): the one execution mode type of the core.
pub use crate::core::task::ExecutionMode;

/// The execution mode of a stored `execution_mode` code of a registry row.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a code outside
/// the three modes. Pure.
pub(crate) fn stored_execution_mode(code: i16) -> Result<ExecutionMode, RegistrationError> {
    ExecutionMode::from_db_code(code).ok_or(RegistrationError::StoredCodeUnexpected {
        column: "execution_mode",
        code,
    })
}

/// Kind of a registered task name (`horsies_task_names.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum TaskKind {
    Queued = 1,
    DatabaseStep = 2,
}

impl TaskKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, RegistrationError> {
        match code {
            1 => Ok(Self::Queued),
            2 => Ok(Self::DatabaseStep),
            other => Err(RegistrationError::StoredCodeUnexpected {
                column: "task kind",
                code: other,
            }),
        }
    }
}

/// Structural form of a registered workflow (`horsies_workflows.form`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum WorkflowForm {
    Graph = 1,
    DurableFunction = 2,
}

impl WorkflowForm {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, RegistrationError> {
        match code {
            1 => Ok(Self::Graph),
            2 => Ok(Self::DurableFunction),
            other => Err(RegistrationError::StoredCodeUnexpected {
                column: "workflow form",
                code: other,
            }),
        }
    }
}

/// Keying scope of a run limit binding (`run_limit_scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RunLimitScope {
    WholeLimit = 1,
    InputField = 2,
    CreatingRun = 3,
}

impl RunLimitScope {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, RegistrationError> {
        match code {
            1 => Ok(Self::WholeLimit),
            2 => Ok(Self::InputField),
            3 => Ok(Self::CreatingRun),
            other => Err(RegistrationError::StoredCodeUnexpected {
                column: "run_limit_scope",
                code: other,
            }),
        }
    }
}

/// Behavior when a run limit key has no free place (`horsies_run_limits.when_full`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RunLimitWhenFull {
    Wait = 1,
    Refuse = 2,
}

impl RunLimitWhenFull {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, RegistrationError> {
        match code {
            1 => Ok(Self::Wait),
            2 => Ok(Self::Refuse),
            other => Err(RegistrationError::StoredCodeUnexpected {
                column: "when_full",
                code: other,
            }),
        }
    }
}

/// The point from which the reuse delay of a run limit counts
/// (`horsies_run_limits.place_reuse_from`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum PlaceReuseStart {
    /// The take of the place: the delay is the least time from one take to the
    /// next, a rate.
    Take = 1,
    /// The end of the holder: the delay is the least time from the end of a run
    /// to the next take, a gap.
    HolderEnd = 2,
}

impl PlaceReuseStart {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    /// The start that the stored `code` names. `None`: no start has that code.
    pub const fn of_stored(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Take),
            2 => Some(Self::HolderEnd),
            _ => None,
        }
    }
}

/// When a place of a run limit that has a reuse delay is free again: `delay`
/// after the point that `counts_from` names, and not before its holder's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceReuse {
    /// Above 0, in whole microseconds.
    pub delay: Duration,
    pub counts_from: PlaceReuseStart,
}

impl PlaceReuse {
    /// A rate: `delay` from one take of a place to the next.
    pub const fn from_take(delay: Duration) -> Self {
        Self {
            delay,
            counts_from: PlaceReuseStart::Take,
        }
    }

    /// A gap: `delay` from the end of a holder to the next take of its place.
    pub const fn from_end(delay: Duration) -> Self {
        Self {
            delay,
            counts_from: PlaceReuseStart::HolderEnd,
        }
    }
}

/// Queue permit cap mode (`horsies_queues.permit_cap_kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum PermitCapKind {
    Uncapped = 1,
    Capped = 2,
}

impl PermitCapKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }
}

/// Owner kind of a permit pool (`horsies_queue_permit_pools.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum PermitPoolKind {
    Queue = 1,
    Cluster = 2,
}

impl PermitPoolKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }
}

/// Fact-table family of a retention class (`horsies_retention_classes.family`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RetentionFamily {
    Task = 1,
    Workflow = 2,
}

impl RetentionFamily {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, RegistrationError> {
        match code {
            1 => Ok(Self::Task),
            2 => Ok(Self::Workflow),
            other => Err(RegistrationError::StoredCodeUnexpected {
                column: "retention family",
                code: other,
            }),
        }
    }
}

/// Retention duration mode (`horsies_retention_classes.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RetentionKind {
    /// Whole-day retention period (`1..=18_250`), with leaf width `max(1, ceil(days / 16))`.
    Period { days: i16 },
    /// Permanent retention with a single partition leaf.
    Forever,
}

impl RetentionKind {
    pub const fn code(self) -> i16 {
        match self {
            Self::Period { .. } => 1,
            Self::Forever => 2,
        }
    }

    pub const fn period_days(self) -> Option<i16> {
        match self {
            Self::Period { days } => Some(days),
            Self::Forever => None,
        }
    }

    /// Computes `max(1, ceil(days / 16))` for a valid period, or `None` for `Forever`.
    pub fn leaf_days(self) -> Result<Option<i16>, RegistrationError> {
        match self {
            Self::Period { days } => {
                if !(1..=RETENTION_PERIOD_MAXIMUM).contains(&days) {
                    return Err(RegistrationError::InvalidDeclaration(format!(
                        "retention period_days {days} out of range 1..={RETENTION_PERIOD_MAXIMUM}"
                    )));
                }
                let leaf = (i32::from(days) + i32::from(RETENTION_LEAVES_PER_PERIOD) - 1)
                    / i32::from(RETENTION_LEAVES_PER_PERIOD);
                let leaf_i16 = i16::try_from(leaf.max(1)).map_err(|_| {
                    RegistrationError::InvalidDeclaration(format!(
                        "retention leaf_days overflow for period {days}"
                    ))
                })?;
                Ok(Some(leaf_i16))
            }
            Self::Forever => Ok(None),
        }
    }
}

/// One retention class identity (`(family, kind)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RetentionClassDeclaration {
    pub family: RetentionFamily,
    pub kind: RetentionKind,
}

/// The written deadline of a hook task run, as a hook declaration names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndHookDeadline {
    /// The hook task run's deadline is its subject's end time plus this length
    /// (`deadline_kind` 1; more than 0, whole microseconds).
    AfterEnd(Duration),
    /// The hook task run has no deadline (`deadline_kind` 2).
    NoDeadline,
}

/// Why a declared hook deadline or run deadline length cannot be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StoredLengthError {
    #[error("the length is not above zero")]
    NotPositive,
    #[error("the length is not a whole number of microseconds")]
    NotWholeMicroseconds,
    #[error("the length is above {maximum:?}")]
    AboveMaximum { maximum: Duration },
}

/// The stored microseconds of a positive length of at most `maximum`.
pub(crate) fn stored_length_micros(
    length: Duration,
    maximum: Duration,
) -> Result<i64, StoredLengthError> {
    if length.is_zero() {
        return Err(StoredLengthError::NotPositive);
    }
    if !length.subsec_nanos().is_multiple_of(1_000) {
        return Err(StoredLengthError::NotWholeMicroseconds);
    }
    if length > maximum {
        return Err(StoredLengthError::AboveMaximum { maximum });
    }
    i64::try_from(length.as_micros()).map_err(|_| StoredLengthError::AboveMaximum { maximum })
}

/// The length of a stored deadline of `micros` microseconds; `None` for one that
/// no definition stores: not above 0, or above [`DEADLINE_LENGTH_MAXIMUM`]. Pure.
fn stored_deadline_length(micros: i64) -> Option<Duration> {
    let length = Duration::from_micros(u64::try_from(micros).ok()?);
    (!length.is_zero() && length <= DEADLINE_LENGTH_MAXIMUM).then_some(length)
}

impl EndHookDeadline {
    /// The stored `(deadline_kind, deadline_length in microseconds)`.
    pub(crate) fn stored(self) -> Result<(i16, Option<i64>), StoredLengthError> {
        match self {
            Self::AfterEnd(length) => Ok((
                1,
                Some(stored_length_micros(length, DEADLINE_LENGTH_MAXIMUM)?),
            )),
            Self::NoDeadline => Ok((2, None)),
        }
    }

    /// The deadline of a stored `(deadline_kind, length in microseconds)`.
    pub(crate) fn from_stored(kind: i16, micros: Option<i64>) -> Result<Self, StoredDeadlineError> {
        match (kind, micros) {
            (1, Some(stored)) => stored_deadline_length(stored)
                .map(Self::AfterEnd)
                .ok_or(StoredDeadlineError { kind, micros }),
            (2, None) => Ok(Self::NoDeadline),
            (kind, micros) => Err(StoredDeadlineError { kind, micros }),
        }
    }

    /// The deadline instant of a hook task run whose subject ended at `ended_at`.
    pub(crate) fn instant_after(self, ended_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::NoDeadline => None,
            Self::AfterEnd(length) => Some(instant_after_length(ended_at, length)),
        }
    }
}

/// `start` plus `length`.
///
/// # Panics
///
/// When the sum leaves the `chrono` range: every declared length and every one
/// that a row gives is at most [`DEADLINE_LENGTH_MAXIMUM`], so this is a defect.
fn instant_after_length(start: DateTime<Utc>, length: Duration) -> DateTime<Utc> {
    let sum = chrono::Duration::from_std(length)
        .ok()
        .and_then(|delta| start.checked_add_signed(delta));
    match sum {
        Some(instant) => instant,
        None => panic!(
            "deadline length {length:?} after {start} leaves the time range; every stored \
             length is at most {DEADLINE_LENGTH_MAXIMUM:?}"
        ),
    }
}

/// The identity of one end hook target (`horsies_hook_targets`): what a hook
/// declaration names. Registration writes the targets of run hooks; the first
/// step that declares an end hook writes its target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HookTargetSpec {
    /// A queued task with its written deadline (`kind` 1).
    Task {
        task_name: String,
        deadline: EndHookDeadline,
    },
    /// A workflow version (`kind` 2).
    WorkflowVersion { workflow_name: String, version: i16 },
}

/// The run deadline of a workflow definition, written on its version row:
/// the deadline of every run that the engine starts of the version and of a
/// start that names no deadline of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunDeadline {
    /// The run's deadline is its due time plus this length (`run_deadline_kind`
    /// 1; more than 0, whole microseconds, at most
    /// [`DEADLINE_LENGTH_MAXIMUM`]).
    AfterDue(Duration),
    /// The run has no deadline (`run_deadline_kind` 2).
    NoDeadline,
}

/// The most steps that one segment of a durable function version records
/// before the run is quarantined `SEGMENT_FULL`: `1` to
/// [`MAX_STEPS_PER_SEGMENT_MAXIMUM`]. Only [`SegmentStepLimit::new`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentStepLimit(u32);

/// A segment step limit outside `1..=MAX_STEPS_PER_SEGMENT_MAXIMUM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("max_steps_per_segment {limit} is outside 1..={MAX_STEPS_PER_SEGMENT_MAXIMUM}")]
pub struct SegmentStepLimitOutOfRange {
    pub limit: u32,
}

impl SegmentStepLimit {
    /// The limit `limit`.
    ///
    /// Errors: [`SegmentStepLimitOutOfRange`] when it is 0 or above
    /// [`MAX_STEPS_PER_SEGMENT_MAXIMUM`].
    pub const fn new(limit: u32) -> Result<Self, SegmentStepLimitOutOfRange> {
        match limit != 0 && limit <= MAX_STEPS_PER_SEGMENT_MAXIMUM {
            true => Ok(Self(limit)),
            false => Err(SegmentStepLimitOutOfRange { limit }),
        }
    }

    /// The number of steps.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// The number of steps as the `integer` of the durable engine's options.
    /// Never wraps: the limit is at most [`MAX_STEPS_PER_SEGMENT_MAXIMUM`].
    pub const fn as_engine_limit(self) -> i32 {
        self.0 as i32
    }
}

/// The form of a workflow version declaration, with what only that form
/// carries. The core has no default segment limit: the client gives the limit
/// of every durable function version. A graph version has no segments and no
/// observed or sent runs, so a graph with a segment limit, a durable function
/// with none, and a graph with observed or sent runs cannot be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowVersionBody {
    /// A graph version: it has no segments.
    Graph,
    /// A durable function version.
    DurableFunction {
        /// The step limit of one segment. Not stored: the worker's child
        /// reads it from its own declaration of the version.
        segment_limit: SegmentStepLimit,
        /// The runs that the version waits on by reference
        /// (`WaitEdgeKind::Observed`).
        observed_definitions: Vec<WaitTarget>,
        /// The runs that the version starts and does not wait on (no wait
        /// edge).
        sent_definitions: Vec<WaitTarget>,
    },
}

impl WorkflowVersionBody {
    /// The form of the version.
    pub const fn form(&self) -> WorkflowForm {
        match self {
            Self::Graph => WorkflowForm::Graph,
            Self::DurableFunction { .. } => WorkflowForm::DurableFunction,
        }
    }
}

/// The death span that the workers of the tests register: longer than the
/// passes of a test take, unless the test moves the clock of its reaper.
#[cfg(test)]
pub(crate) const TEST_DEATH_SPAN: Duration = Duration::from_secs(30);

/// The settle span of a worker that a test registers.
#[cfg(test)]
pub(crate) const TEST_SETTLE_SPAN: Duration = Duration::from_secs(20);

/// The claim lease that the workers of the tests register: the default of a worker.
#[cfg(test)]
pub(crate) const TEST_CLAIM_LEASE: Duration = Duration::from_secs(60);

/// The step limit that the tests of the core give a durable function version.
#[cfg(test)]
pub(crate) const TEST_DURABLE_SEGMENT_STEPS: SegmentStepLimit =
    SegmentStepLimit(crate::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT);

/// The body that the tests of the core give a durable function version.
#[cfg(test)]
pub(crate) fn test_durable_body() -> WorkflowVersionBody {
    WorkflowVersionBody::DurableFunction {
        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    }
}

/// The longest deadline length that a definition stores (a hook deadline or a
/// run deadline): 100,000 years of 365.25 days. Reason: a deadline is a
/// `timestamptz` (last day 294276 AD) and the engine adds the length to a time
/// in `chrono` (last year 262143); with this maximum every start before the
/// year 160,000 stays inside both.
pub const DEADLINE_LENGTH_MAXIMUM: Duration = Duration::from_secs(100_000 * 31_557_600);

impl WorkflowRunDeadline {
    /// The stored `(run_deadline_kind, run_deadline_length in microseconds)`.
    pub(crate) fn stored(self) -> Result<(i16, Option<i64>), StoredLengthError> {
        match self {
            Self::AfterDue(length) => Ok((
                1,
                Some(stored_length_micros(length, DEADLINE_LENGTH_MAXIMUM)?),
            )),
            Self::NoDeadline => Ok((2, None)),
        }
    }

    /// The deadline of a stored `(run_deadline_kind, length in microseconds)`.
    pub(crate) fn from_stored(kind: i16, micros: Option<i64>) -> Result<Self, StoredDeadlineError> {
        match (kind, micros) {
            (1, Some(stored)) => stored_deadline_length(stored)
                .map(Self::AfterDue)
                .ok_or(StoredDeadlineError { kind, micros }),
            (2, None) => Ok(Self::NoDeadline),
            (kind, micros) => Err(StoredDeadlineError { kind, micros }),
        }
    }

    /// The deadline instant of a run due at `due_at`, or none.
    pub(crate) fn instant_after(self, due_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::NoDeadline => None,
            Self::AfterDue(length) => Some(instant_after_length(due_at, length)),
        }
    }
}

/// A stored deadline that no definition stores: its kind and its length do not
/// match the column CHECK, or its length is above [`DEADLINE_LENGTH_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("stored deadline kind {kind} with length {micros:?} µs")]
pub struct StoredDeadlineError {
    pub kind: i16,
    pub micros: Option<i64>,
}

/// Role of a static wait edge in `horsies_workflow_version_waits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum WaitEdgeKind {
    /// Created and awaited by the run (`step_definitions`).
    Step = 1,
    /// Observed or awaited by reference (`observed_definitions`).
    Observed = 2,
}

impl WaitEdgeKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }
}

/// Target definition referenced by a workflow version's role lists.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WaitTarget {
    Task(String),
    Workflow(String),
}

impl WaitTarget {
    pub const fn target_kind(&self) -> i16 {
        match self {
            Self::Task(_) => 1,
            Self::Workflow(_) => 2,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Task(name) | Self::Workflow(name) => name,
        }
    }
}

/// One static wait edge of a workflow version (`horsies_workflow_version_waits`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WaitEdgeSpec {
    pub edge_kind: WaitEdgeKind,
    pub target: WaitTarget,
}

// ---------------------------------------------------------------------------
// Declaration structs
// ---------------------------------------------------------------------------

/// Queue declaration for `horsies_queues` and its optional permit pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDeclaration {
    pub name: String,
    pub priority: i16,
    /// `None` registers an uncapped queue (`permit_cap_kind = 1`);
    /// `Some(limit)` registers a capped queue (`permit_cap_kind = 2`) and its permit pool.
    pub permit_limit: Option<i32>,
    /// Optional explicit stripe count (`1..=64` and `<= permit_limit`).
    /// Defaults to `min(64, permit_limit)` when `permit_limit` is `Some`.
    pub stripe_count: Option<i16>,
}

/// Run limit declaration for `horsies_run_limits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitDeclaration {
    pub name: String,
    /// Seed written on first registration only; live `max_open` is never overwritten.
    pub initial_max_open: i32,
    /// `None`: a place is free again at its holder's end.
    pub place_reuse: Option<PlaceReuse>,
    pub when_full: RunLimitWhenFull,
    /// The top-level input field that keys the limit; `Some` exactly when
    /// `scope` is [`RunLimitScope::InputField`]. Part of the limit's
    /// definition: a registration that finds another value is refused.
    pub key_field: Option<String>,
    /// The keying scope of the limit, the one scope of every binding of it.
    /// Part of the limit's definition: a registration that finds another
    /// value is refused, and so is a binding of another scope.
    pub scope: RunLimitScope,
}

/// Binding from a task name or workflow version to a run limit and keying scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitBinding {
    pub limit_name: String,
    pub scope: RunLimitScope,
}

/// Encoded task options paired with their 128-bit deduplication digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOptionsSpec {
    pub digest: Uuid,
    pub encoded: Vec<u8>,
}

impl TaskOptionsSpec {
    pub fn new(digest: Uuid, encoded: Vec<u8>) -> Self {
        Self { digest, encoded }
    }

    /// The stored options of the task options that a client declares: the
    /// boundary parser of a task's options. The text is the stored form that
    /// the worker reads (the retry policy, the timeout, the execution class,
    /// the cancel grace).
    ///
    /// Errors: every refusal of the declaration, in the order of
    /// [`crate::core::task::declared_options::check_declared_options`]. Pure.
    pub fn of_declared(
        declared: crate::core::task::declared_options::DeclaredTaskOptions,
    ) -> Result<Self, Vec<crate::core::task::declared_options::DeclaredOptionRefusal>> {
        let options = crate::core::task::declared_options::check_declared_options(declared)?;
        Ok(Self::from_encoded(
            options.stored_options_text().into_bytes(),
        ))
    }

    /// The stored options of the options that a client declares for a
    /// database step task: no execution class and no cancel grace.
    ///
    /// Errors: every refusal of the declaration, in the order of
    /// [`crate::core::task::declared_options::check_declared_database_step_options`].
    /// Pure.
    pub fn of_declared_database_step(
        declared: crate::core::task::declared_options::DeclaredDatabaseStepOptions,
    ) -> Result<Self, Vec<crate::core::task::declared_options::DeclaredOptionRefusal>> {
        let options =
            crate::core::task::declared_options::check_declared_database_step_options(declared)?;
        Ok(Self::from_encoded(
            options.stored_options_text().into_bytes(),
        ))
    }

    /// Derives a deterministic 128-bit digest from the encoded option bytes.
    pub fn from_encoded(encoded: Vec<u8>) -> Self {
        let hash = Sha256::digest(&encoded);
        let mut bytes = [0_u8; 16];
        bytes.copy_from_slice(&hash[..16]);
        Self {
            digest: Uuid::from_bytes(bytes),
            encoded,
        }
    }
}

/// Where a task runs and what it carries, by its kind. A queued task has a
/// queue and an execution mode and may be bound to a run limit; a database
/// step task has none of them, so the states of a queued task with no queue
/// and of a database step task with a queue, a mode or a run limit cannot be
/// written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPlacement {
    /// A task that a worker claims from a queue (`TaskKind::Queued`).
    Queued {
        queue_name: String,
        execution_mode: ExecutionMode,
        run_limit: Option<RunLimitBinding>,
        /// The task's resolved retention (its own value, or the app's
        /// `default_retention` as checked), or `None` when not set.
        retention: Option<RetentionKind>,
    },
    /// A task that runs inside the transaction of its workflow's wake-up
    /// (`TaskKind::DatabaseStep`).
    DatabaseStep,
}

/// Task declaration for `horsies_task_names`, `horsies_task_options`,
/// `horsies_claim_routes`, and `horsies_value_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskDeclaration {
    pub name: String,
    pub placement: TaskPlacement,
    pub options: TaskOptionsSpec,
    pub published_value_names: Vec<String>,
}

impl TaskDeclaration {
    /// The kind of the task, as `horsies_task_names.kind` stores it.
    pub const fn kind(&self) -> TaskKind {
        match self.placement {
            TaskPlacement::Queued { .. } => TaskKind::Queued,
            TaskPlacement::DatabaseStep => TaskKind::DatabaseStep,
        }
    }

    /// The queue of a queued task; none for a database step task.
    pub fn queue_name(&self) -> Option<&str> {
        match &self.placement {
            TaskPlacement::Queued { queue_name, .. } => Some(queue_name),
            TaskPlacement::DatabaseStep => None,
        }
    }

    /// The execution mode of a queued task; none for a database step task.
    pub const fn execution_mode(&self) -> Option<ExecutionMode> {
        match &self.placement {
            TaskPlacement::Queued { execution_mode, .. } => Some(*execution_mode),
            TaskPlacement::DatabaseStep => None,
        }
    }

    /// The run limit binding of a queued task; none for a task with no
    /// limit and for a database step task.
    pub const fn run_limit(&self) -> Option<&RunLimitBinding> {
        match &self.placement {
            TaskPlacement::Queued { run_limit, .. } => run_limit.as_ref(),
            TaskPlacement::DatabaseStep => None,
        }
    }
}

#[cfg(test)]
impl TaskDeclaration {
    /// Sets the run limit of a queued task. Panics for a database step task,
    /// which has none: a test that asks for it has a bug.
    pub(crate) fn set_run_limit(&mut self, binding: Option<RunLimitBinding>) {
        match &mut self.placement {
            TaskPlacement::Queued { run_limit, .. } => *run_limit = binding,
            TaskPlacement::DatabaseStep => panic!("a database step task has no run limit"),
        }
    }

    /// Sets the queue of a queued task. Panics for a database step task.
    pub(crate) fn set_queue_name(&mut self, queue: &str) {
        match &mut self.placement {
            TaskPlacement::Queued { queue_name, .. } => *queue_name = queue.to_owned(),
            TaskPlacement::DatabaseStep => panic!("a database step task has no queue"),
        }
    }

    /// Sets the execution mode of a queued task. Panics for a database step
    /// task.
    pub(crate) fn set_execution_mode(&mut self, mode: ExecutionMode) {
        match &mut self.placement {
            TaskPlacement::Queued { execution_mode, .. } => *execution_mode = mode,
            TaskPlacement::DatabaseStep => panic!("a database step task has no execution mode"),
        }
    }
}

/// Declared user signal on a workflow (`horsies_signal_names`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalDeclaration {
    pub name: String,
    pub buffer_limit: i32,
}

/// Workflow identity declaration for `horsies_workflows`, `horsies_signal_names`,
/// and `horsies_value_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowDeclaration {
    pub name: String,
    pub form: WorkflowForm,
    pub signals: Vec<SignalDeclaration>,
    pub published_value_names: Vec<String>,
}

/// Workflow version declaration for `horsies_workflow_versions`,
/// `horsies_hook_targets`, `horsies_workflow_version_waits`,
/// `horsies_claim_routes`, `horsies_route_priorities`, and
/// `horsies_worker_workflow_versions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowVersionDeclaration {
    pub workflow_name: String,
    pub version: i16,
    pub wake_up_queue: String,
    pub wake_up_priority: i16,
    pub execution_mode: ExecutionMode,
    pub run_limit: Option<RunLimitBinding>,
    /// The run deadline of the definition; part of the version's definition.
    pub run_deadline: WorkflowRunDeadline,
    /// The form of the version and what only that form carries.
    pub body: WorkflowVersionBody,
    pub run_hooks: Vec<HookTargetSpec>,
    pub step_definitions: Vec<WaitTarget>,
    /// The names of the signals that this version accepts (its workflow
    /// declares each). A durable function version also accepts the built-in
    /// end request, which the registration adds. Stored once with the
    /// version as `signal_name_ids`; a move of a run to a version that does
    /// not accept a signal that the run buffers is refused.
    pub signals: Vec<String>,
    /// The version's resolved retention (its own value, or the app's
    /// `default_retention` as checked), or `None` when not set.
    pub retention: Option<RetentionKind>,
}

#[cfg(test)]
impl WorkflowVersionDeclaration {
    /// The runs that the version waits on by reference, to change. Panics for
    /// a graph, which has none: a test that asks for it has a bug.
    pub(crate) fn observed_definitions_mut(&mut self) -> &mut Vec<WaitTarget> {
        match &mut self.body {
            WorkflowVersionBody::DurableFunction {
                observed_definitions,
                ..
            } => observed_definitions,
            WorkflowVersionBody::Graph => panic!("a graph version has no observed runs"),
        }
    }

    /// The runs that the version starts and does not wait on, to change.
    /// Panics for a graph.
    pub(crate) fn sent_definitions_mut(&mut self) -> &mut Vec<WaitTarget> {
        match &mut self.body {
            WorkflowVersionBody::DurableFunction {
                sent_definitions, ..
            } => sent_definitions,
            WorkflowVersionBody::Graph => panic!("a graph version has no sent runs"),
        }
    }
}

impl WorkflowVersionDeclaration {
    /// The runs that the version waits on by reference; none for a graph.
    pub fn observed_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            WorkflowVersionBody::Graph => &[],
            WorkflowVersionBody::DurableFunction {
                observed_definitions,
                ..
            } => observed_definitions,
        }
    }

    /// The runs that the version starts and does not wait on; none for a
    /// graph.
    pub fn sent_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            WorkflowVersionBody::Graph => &[],
            WorkflowVersionBody::DurableFunction {
                sent_definitions, ..
            } => sent_definitions,
        }
    }

    /// Returns the deduplicated static wait edges derived from `step_definitions`
    /// (`WaitEdgeKind::Step`) and `observed_definitions` (`WaitEdgeKind::Observed`).
    /// `sent_definitions` produce no wait edges.
    pub fn wait_edges(&self) -> Vec<WaitEdgeSpec> {
        wait_edges_of(&self.step_definitions, self.observed_definitions())
    }
}

/// The deduplicated static wait edges of a workflow version: one `Step` edge
/// for each target of `steps`, one `Observed` edge for each target of
/// `observed`, in their order. Pure.
pub(crate) fn wait_edges_of(steps: &[WaitTarget], observed: &[WaitTarget]) -> Vec<WaitEdgeSpec> {
    let mut edges = BTreeSet::new();
    for target in steps {
        edges.insert(WaitEdgeSpec {
            edge_kind: WaitEdgeKind::Step,
            target: target.clone(),
        });
    }
    for target in observed {
        edges.insert(WaitEdgeSpec {
            edge_kind: WaitEdgeKind::Observed,
            target: target.clone(),
        });
    }
    edges.into_iter().collect()
}

/// Target of a code-owned schedule (`horsies_schedule_definitions`), with the
/// retention kind of the runs it fires. The family of the retention class is
/// the family of the target, so a task schedule with a workflow retention
/// class and a workflow schedule with a task class cannot be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleTargetSpec {
    Task {
        task_name: String,
        priority: Option<i16>,
        deadline_after: Option<Duration>,
        retention: RetentionKind,
    },
    Workflow {
        workflow_name: String,
        /// The version that every fire starts (1 to 32,767): the version that
        /// the schedule declares, not the newest one at the fire.
        version: i16,
        retention: RetentionKind,
    },
}

/// The columns of `horsies_schedule_definitions` that a schedule target
/// writes: a task target sets the task, the priority and the deadline; a
/// workflow target sets the workflow and its declared version.
struct ScheduleTargetColumns {
    target_kind: i16,
    task_name_id: Option<i32>,
    workflow_id: Option<i32>,
    workflow_version: Option<i16>,
    priority: Option<i16>,
    deadline_after_us: Option<i64>,
}

/// Code-owned schedule declaration (`owner = 1`).
///
/// Holds only the v9 inputs that a client declares. During registration
/// ([`register_worker`]), the core resolves the retention class id, encodes
/// `input` with the app codec, computes the canonical pattern text,
/// `request_digest` and `config_hash`, and computes `next_fire_at` from the
/// database clock (`horsies.horsies_now()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeScheduleDeclaration {
    pub name: String,
    pub target: ScheduleTargetSpec,
    pub pattern: SchedulePattern,
    pub time_zone: String,
    pub catch_up: i32,
    /// Plain input bytes (UTF-8 JSON); encoded with the app codec during registration.
    pub input: Vec<u8>,
}

impl CodeScheduleDeclaration {
    /// The retention class of the runs that the schedule fires: the kind of
    /// the target, in the family of the target.
    pub const fn retention_class(&self) -> RetentionClassDeclaration {
        match &self.target {
            ScheduleTargetSpec::Task { retention, .. } => RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: *retention,
            },
            ScheduleTargetSpec::Workflow { retention, .. } => RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: *retention,
            },
        }
    }
}

/// The code schedules that one service owns, under the name of their set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleSetDeclaration {
    /// 1 to 255 bytes.
    pub name: String,
    /// Empty: the registration removes every schedule of the set.
    pub schedules: Vec<CodeScheduleDeclaration>,
}

/// The code schedules of an app. A registration writes and deletes only
/// schedules of its own set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeSchedules {
    /// The app owns no schedule set: its registration writes and deletes no
    /// schedule.
    NoSet,
    Set(ScheduleSetDeclaration),
}

impl CodeSchedules {
    /// The schedules of the set; none without a set. Pure.
    pub fn listed(&self) -> &[CodeScheduleDeclaration] {
        match self {
            Self::NoSet => &[],
            Self::Set(set) => &set.schedules,
        }
    }

    /// The schedules of the set `test-set`.
    #[cfg(test)]
    pub(crate) fn test_set(schedules: Vec<CodeScheduleDeclaration>) -> Self {
        Self::Set(ScheduleSetDeclaration {
            name: "test-set".to_owned(),
            schedules,
        })
    }

    /// The schedules of the set, to change them; it makes the empty set
    /// `test-set` when there is no set.
    #[cfg(test)]
    pub(crate) fn listed_mut(&mut self) -> &mut Vec<CodeScheduleDeclaration> {
        if *self == Self::NoSet {
            *self = Self::test_set(Vec::new());
        }
        match self {
            Self::Set(set) => &mut set.schedules,
            Self::NoSet => panic!("the set is made above"),
        }
    }
}

/// The cap of the running tasks of the whole cluster. The stripes of its
/// permit pool exist only inside the cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterCapDeclaration {
    pub limit: i32,
    /// Optional explicit stripe count for the cluster permit pool (`1..=64` and `<= limit`).
    /// Defaults to `min(64, limit)`.
    pub stripes: Option<i16>,
}

/// Cluster-wide settings written to `horsies_cluster_settings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSettingsDeclaration {
    pub stored_value_limit: i64,
    /// The cluster-wide cap, or none when the cluster has no cap.
    pub cluster_cap: Option<ClusterCapDeclaration>,
    pub worker_snapshot_days: i16,
    pub incident_record_days: i16,
    pub request_record_days: i16,
    pub batches_at_once: i32,
    /// The shared lock table entries that the live check keeps free for the
    /// applications of the server that are not horsies apps. The server
    /// checks read it; no column stores it.
    pub lock_entries_for_other_apps: u32,
}

impl ClusterSettingsDeclaration {
    /// The value of the `cluster_cap` column: the limit, or null without a cap.
    fn cluster_cap_limit(&self) -> Option<i32> {
        self.cluster_cap.map(|cap| cap.limit)
    }
}

/// Process identity for the worker row inserted into `horsies_workers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerIdentity {
    pub pid: i32,
    pub hostname: String,
    pub process_name: String,
    pub capabilities: Vec<u8>,
    /// How long the beat count of this worker may stand still before another
    /// worker declares it dead
    /// ([`WorkerLivenessTiming::death_span`](crate::worker::liveness::WorkerLivenessTiming::death_span)).
    pub death_span: Duration,
    /// How long after the declaration of its death the begun work of this worker
    /// stays with it
    /// ([`WorkerLivenessTiming::settle_span`](crate::worker::liveness::WorkerLivenessTiming::settle_span)).
    pub settle_span: Duration,
    /// How long a claimed wake-up that this worker never began stays claimed after
    /// the later of its claim and the last beat of the worker.
    pub claim_lease: Duration,
    /// What the worker started with. It is for the operator; no rule reads it.
    pub configuration: StartedConfiguration,
}

/// Complete registration payload submitted by a starting worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrationRequest {
    pub worker: WorkerIdentity,
    /// Declared worker prefetch buffer size. Must be 0 whenever a cluster cap is set.
    pub prefetch_buffer: u32,
    pub retention_classes: Vec<RetentionClassDeclaration>,
    pub error_codes: Vec<String>,
    pub queues: Vec<QueueDeclaration>,
    pub run_limits: Vec<RunLimitDeclaration>,
    pub tasks: Vec<TaskDeclaration>,
    pub workflows: Vec<WorkflowDeclaration>,
    pub workflow_versions: Vec<WorkflowVersionDeclaration>,
    pub code_schedules: CodeSchedules,
    pub cluster_settings: ClusterSettingsDeclaration,
}

// ---------------------------------------------------------------------------
// Results, findings, and errors
// ---------------------------------------------------------------------------

/// Non-fatal operational notice produced during worker registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistrationFinding {
    /// Live `horsies_run_limits.max_open` differs from the code's `initial_max_open`
    /// seed (expected after an operator `set_max_open` command).
    RunLimitLiveMaxOpenDiffersFromSeed {
        limit_name: String,
        live_max_open: i32,
        seed_max_open: i32,
    },
}

/// Database IDs resolved or created during [`register_worker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredIds {
    pub worker_id: i32,
    pub queues: HashMap<String, i16>,
    pub queue_permit_pools: HashMap<String, i16>,
    pub cluster_permit_pool: Option<i16>,
    pub retention_classes: HashMap<RetentionClassDeclaration, i16>,
    pub error_codes: HashMap<String, i32>,
    pub run_limits: HashMap<String, i32>,
    pub task_options: HashMap<Uuid, i32>,
    pub task_names: HashMap<String, i32>,
    pub workflows: HashMap<String, i32>,
    pub workflow_versions: HashMap<(String, i16), i32>,
    /// Every attempt route of the declared queues: the routes that the tasks of
    /// this declaration name, and the routes that only an earlier one named.
    pub attempt_routes: HashMap<(i16, ExecutionMode), i32>,
    pub wake_up_routes: HashMap<(i16, i32, ExecutionMode), i32>,
    pub signal_names: HashMap<(String, String), i32>,
    pub task_value_names: HashMap<(String, String), i32>,
    pub workflow_value_names: HashMap<(String, String), i32>,
    pub hook_targets: HashMap<HookTargetSpec, i32>,
    pub schedule_names: HashMap<String, i32>,
    pub findings: Vec<RegistrationFinding>,
}

impl RegisteredIds {
    /// The ids of the worker `worker_id` before any other row of its
    /// declaration is written. Pure.
    fn of_worker(worker_id: i32) -> Self {
        Self {
            worker_id,
            queues: HashMap::new(),
            queue_permit_pools: HashMap::new(),
            cluster_permit_pool: None,
            retention_classes: HashMap::new(),
            error_codes: HashMap::new(),
            run_limits: HashMap::new(),
            task_options: HashMap::new(),
            task_names: HashMap::new(),
            workflows: HashMap::new(),
            workflow_versions: HashMap::new(),
            attempt_routes: HashMap::new(),
            wake_up_routes: HashMap::new(),
            signal_names: HashMap::new(),
            task_value_names: HashMap::new(),
            workflow_value_names: HashMap::new(),
            hook_targets: HashMap::new(),
            schedule_names: HashMap::new(),
            findings: Vec::new(),
        }
    }
}

/// A limit is keyed by an input field exactly when its scope is
/// [`RunLimitScope::InputField`].
fn validate_scope_matches_key_field(limit: &RunLimitDeclaration) -> Result<(), RegistrationError> {
    match (limit.scope, &limit.key_field) {
        (RunLimitScope::InputField, Some(_))
        | (RunLimitScope::WholeLimit | RunLimitScope::CreatingRun, None) => Ok(()),
        (RunLimitScope::InputField, None) => Err(RegistrationError::InvalidDeclaration(format!(
            "run limit `{}` has scope InputField and no key field",
            limit.name
        ))),
        (RunLimitScope::WholeLimit | RunLimitScope::CreatingRun, Some(field)) => {
            Err(RegistrationError::InvalidDeclaration(format!(
                "run limit `{}` has scope {:?} and the key field `{field}`",
                limit.name, limit.scope
            )))
        }
    }
}

/// Typed errors and refusals returned by registry registration, refresh, and read operations.
#[derive(Debug, thiserror::Error)]
pub enum RegistrationError {
    #[error(
        "database schema version {found} is newer than this build ({client}); \
         the database serves builds of schema version {minimum_compatible} and newer"
    )]
    SchemaIncompatible {
        found: i64,
        client: i64,
        minimum_compatible: i64,
    },

    #[error(
        "run limit `{limit_name}` definition conflict on `{field}`: stored {stored}, declared {declared}"
    )]
    RunLimitDefinitionConflict {
        limit_name: String,
        field: &'static str,
        stored: String,
        declared: String,
    },

    #[error(
        "task `{task_name}` run limit conflict: stored ({stored_limit_id:?}, {stored_scope:?}), declared ({declared_limit_id:?}, {declared_scope:?})"
    )]
    TaskRunLimitConflict {
        task_name: String,
        stored_limit_id: Option<i32>,
        stored_scope: Option<RunLimitScope>,
        declared_limit_id: Option<i32>,
        declared_scope: Option<RunLimitScope>,
    },

    #[error(
        "{owner} binds run limit `{limit_name}` with scope {binding_scope:?}, but the limit has scope {limit_scope:?}"
    )]
    /// A binding whose scope differs from the scope of its limit. In the
    /// client API the binding's scope comes from its `RunLimit` declaration,
    /// so this is two declarations of one limit that disagree: the API answers
    /// it as `RUN_LIMIT_DEFINITION_CONFLICT` with the field `scope`.
    RunLimitBindingScopeConflict {
        /// The task or workflow version that holds the binding.
        owner: String,
        limit_name: String,
        limit_scope: RunLimitScope,
        binding_scope: RunLimitScope,
    },

    #[error("workflow `{workflow_name}` form conflict: stored {stored:?}, declared {declared:?}")]
    WorkflowFormConflict {
        workflow_name: String,
        stored: WorkflowForm,
        declared: WorkflowForm,
    },

    #[error(
        "workflow `{workflow_name}` version {version} definition conflict on `{field}`: {detail}"
    )]
    VersionDefinitionConflict {
        workflow_name: String,
        version: i16,
        field: &'static str,
        detail: String,
    },

    #[error("workflow `{workflow_name}` declares reserved signal name `{signal_name}`")]
    ReservedSignalName {
        workflow_name: String,
        signal_name: String,
    },

    #[error(
        "graph workflow `{workflow_name}` cannot register reserved signal `{RESERVED_END_REQUEST_SIGNAL}`"
    )]
    SignalOnGraphWorkflow { workflow_name: String },

    #[error(
        "the run limits of these definitions wait for each other, together with the workflow \
         versions that another live worker serves: {cycle}"
    )]
    RunLimitWaitCycle { cycle: String },

    #[error("code schedule `{name}` conflicts with a data-owned schedule of the same name")]
    ScheduleNameOwnedByData { name: String },

    #[error(
        "code schedule `{name}` of the schedule set `{declared_set}` belongs to the schedule set `{owner_set}`"
    )]
    ScheduleNameOwnedByOtherSet {
        name: String,
        declared_set: String,
        owner_set: String,
    },

    #[error("worker prefetch buffer cannot be enabled while a cluster cap is configured")]
    ClusterCapWithPrefetch,

    #[error("invalid registration declaration: {0}")]
    InvalidDeclaration(String),

    /// A refresh by a worker that has no `horsies_workers` row.
    #[error("worker {worker_id} is not registered; it takes no registry row over")]
    WorkerNotRegistered { worker_id: i32 },

    /// A refresh by a worker that is not live (`dead_at` or `stopped_at`
    /// set): it takes no registry row over.
    #[error(
        "worker {worker_id} is not live (declared dead or stopped); it takes no registry row over"
    )]
    WorkerNotLive { worker_id: i32 },

    /// The new run hook targets of the registration would make more end hook
    /// target rows than [`HOOK_TARGET_ROWS_MAXIMUM`]; the registration rolled
    /// back. The check problem `END_HOOK_TARGET_MAXIMUM_REACHED`.
    #[error(
        "END_HOOK_TARGET_MAXIMUM_REACHED: the run hooks of the registration make {rows} end hook \
         target rows; the maximum is {HOOK_TARGET_ROWS_MAXIMUM}"
    )]
    EndHookTargetMaximumReached { rows: i64 },

    /// A run hook names a task or a workflow version whose run limit is keyed
    /// by an input field: a hook run's input is its subject's end, resolved
    /// after the start, so no key exists at the start. The check problem
    /// `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`.
    #[error(
        "RUN_LIMIT_KEY_ON_END_HOOK_TARGET: run hook target {target:?} has a run limit keyed by an \
         input field"
    )]
    EndHookTargetRunLimitKeyedByInputField { target: HookTargetSpec },

    /// A statement of the registration failed. The transaction committed
    /// nothing, unless the failure says the outcome is unknown.
    #[error("database error during registry operation: {0}")]
    Statement(StatementFailure),

    /// A column of the registry holds a code outside its closed set.
    #[error("the registry column `{column}` holds the unknown code {code}")]
    StoredCodeUnexpected { column: &'static str, code: i16 },

    /// The host name of the worker process is empty or longer than the
    /// registry stores.
    #[error("the worker host name has {bytes} bytes; the registry stores 1 to {maximum}")]
    HostNameInvalid { bytes: usize, maximum: usize },

    /// A registry table has no free id left.
    #[error("{table}.{column} has no free id left (next={next})")]
    RegistryIdRangeExhausted {
        table: String,
        column: String,
        next: i64,
    },

    /// A task or a workflow version names a queue that no worker registered.
    #[error("referenced queue `{queue_name}` is not registered")]
    QueueNotRegistered { queue_name: String },

    /// A queued task or a workflow version names no registered retention class.
    #[error("retention class for {owner} is not registered: {detail}")]
    RetentionClassNotRegistered { owner: String, detail: String },

    /// The registry refused a declaration that a rule of the client check
    /// refuses first: a client that passed the check never writes it. At
    /// `serve` it is the defect `WorkerSettingsRefusedAfterCheck`.
    #[error("the check rule {} refuses this declaration first: {detail}", crate::catalog::CodeEnum::wire_value(.rule))]
    RefusedByCheckRule {
        rule: CheckProblemCode,
        detail: String,
    },

    /// The registration code broke one of its own invariants.
    #[error("the registration broke an invariant: {0}")]
    InvariantBroken(RegistryInvariant),
}

/// The invariants of the registration code that a value of the registry
/// types cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RegistryInvariant {
    /// A queue permit pool was asked for with no queue id.
    #[error("a queue permit pool requires a queue id")]
    PermitPoolWithoutQueue,
    /// A value name was asked for with an owner kind other than a task or a
    /// workflow.
    #[error("the value owner kind {code} is neither a task nor a workflow")]
    ValueOwnerKindUnknown { code: i16 },
}

/// The name that a statement of the registration transaction has in a
/// [`StatementFailure`]: the transaction runs its statements on one
/// connection of the caller, outside the pool's statement runner.
const REGISTRY_STATEMENT: &str = "registry transaction";

impl From<tokio_postgres::Error> for RegistrationError {
    /// A server ERROR is a refusal (nothing committed); any other driver
    /// failure leaves the outcome unknown, because the commit may have run.
    fn from(error: tokio_postgres::Error) -> Self {
        let failure = match error.as_db_error().cloned() {
            Some(server) => match error_scope(&server) {
                ErrorScope::Statement => StatementFailure::StatementRefused {
                    statement: REGISTRY_STATEMENT,
                    cause: RefusalCause::Server(Box::new(server)),
                },
                ErrorScope::Session => StatementFailure::OutcomeUnknown {
                    statement: REGISTRY_STATEMENT,
                    cause: UnknownOutcomeCause::SessionTerminated(Box::new(server)),
                },
            },
            None => StatementFailure::OutcomeUnknown {
                statement: REGISTRY_STATEMENT,
                cause: UnknownOutcomeCause::ConnectionLost(error),
            },
        };
        Self::Statement(failure)
    }
}

impl From<StatementFailure> for RegistrationError {
    fn from(error: StatementFailure) -> Self {
        Self::Statement(error)
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Atomically registers a worker and all of its declared registries in a single
/// transaction guarded by the exclusive registry order advisory lock.
pub async fn register_worker(
    client: &mut Client,
    req: &RegistrationRequest,
) -> Result<RegisteredIds, RegistrationError> {
    register_worker_with_codec(client, req, None).await
}

/// Atomically registers a worker and all of its declared registries in a single
/// transaction, encoding code schedule inputs with `codec` when present.
pub(crate) async fn register_worker_with_codec(
    client: &mut Client,
    req: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegisteredIds, RegistrationError> {
    validate_registration_request(req)?;

    // After its wait for the registry lock the registration reads what the writer before it
    // committed, so each statement needs a snapshot of its own.
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    match register_worker_in_tx(&tx, req, codec).await {
        Ok(ids) => {
            tx.commit().await?;
            Ok(ids)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

// ---------------------------------------------------------------------------
// Pure validation and permit-stripe distribution
// ---------------------------------------------------------------------------

fn validate_non_empty_text(
    label: &str,
    value: &str,
    max_bytes: usize,
) -> Result<(), RegistrationError> {
    let len = value.len();
    if len == 0 || len > max_bytes {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "{label} byte length {len} out of range 1..={max_bytes}"
        )));
    }
    Ok(())
}

fn validate_priority(label: &str, priority: i16) -> Result<(), RegistrationError> {
    if !(MIN_PRIORITY..=MAX_PRIORITY).contains(&priority) {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "{label} priority {priority} out of range {MIN_PRIORITY}..={MAX_PRIORITY}"
        )));
    }
    Ok(())
}

fn duration_to_micros(label: &str, duration: Duration) -> Result<i64, RegistrationError> {
    if duration.is_zero() {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "{label} must be greater than zero"
        )));
    }
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "{label} must have whole-microsecond precision"
        )));
    }
    i64::try_from(duration.as_micros()).map_err(|_| {
        RegistrationError::InvalidDeclaration(format!("{label} microseconds overflow i64"))
    })
}

fn resolve_stripe_count(
    label: &str,
    permit_limit: i32,
    configured: Option<i16>,
) -> Result<i16, RegistrationError> {
    if permit_limit < 1 {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "{label} permit_limit {permit_limit} must be >= 1"
        )));
    }
    match configured {
        Some(k) => {
            if !(1..=MAX_PERMIT_STRIPES).contains(&k) || i32::from(k) > permit_limit {
                return Err(RegistrationError::InvalidDeclaration(format!(
                    "{label} stripe_count {k} must be in 1..={MAX_PERMIT_STRIPES} and <= permit_limit ({permit_limit})"
                )));
            }
            Ok(k)
        }
        None => {
            let capped = permit_limit.min(i32::from(MAX_PERMIT_STRIPES));
            i16::try_from(capped).map_err(|_| {
                RegistrationError::InvalidDeclaration(format!(
                    "{label} default stripe_count overflow"
                ))
            })
        }
    }
}

/// Distributes `permit_limit` permits evenly across `stripe_count` stripes (1-indexed)
/// such that every stripe has capacity >= 1 and `sum(capacities) == permit_limit`.
fn distribute_permits(permit_limit: i32, stripe_count: i16) -> Vec<(i16, i32)> {
    let k = i32::from(stripe_count);
    let base = permit_limit / k;
    let rem = permit_limit % k;
    (1..=stripe_count)
        .map(|stripe| {
            let cap = base + if i32::from(stripe) <= rem { 1 } else { 0 };
            (stripe, cap)
        })
        .collect()
}

fn validate_cluster_settings(
    settings: &ClusterSettingsDeclaration,
) -> Result<(), RegistrationError> {
    if !(STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as i64)
        .contains(&settings.stored_value_limit)
    {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "stored_value_limit {} out of range {STORED_VALUE_MIN_BYTES}..={STORED_VALUE_MAXIMUM}",
            settings.stored_value_limit
        )));
    }
    if let Some(cap) = settings.cluster_cap {
        let _ = resolve_stripe_count("cluster_cap", cap.limit, cap.stripes)?;
    }
    for (name, days) in [
        ("worker_snapshot_days", settings.worker_snapshot_days),
        ("incident_record_days", settings.incident_record_days),
        ("request_record_days", settings.request_record_days),
    ] {
        if !(1..=MAX_CLUSTER_WINDOW_DAYS).contains(&days) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "{name} {days} out of range 1..={MAX_CLUSTER_WINDOW_DAYS}"
            )));
        }
    }
    if !(0..=BATCHES_AT_ONCE_MAXIMUM).contains(&settings.batches_at_once) {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "batches_at_once {} out of range 0..={BATCHES_AT_ONCE_MAXIMUM}",
            settings.batches_at_once
        )));
    }
    Ok(())
}

fn validate_task_declaration(task: &TaskDeclaration) -> Result<(), RegistrationError> {
    validate_non_empty_text("task name", &task.name, REGISTRY_NAME_MAX_BYTES)?;
    match &task.placement {
        TaskPlacement::Queued { queue_name, .. } => {
            validate_non_empty_text("task queue_name", queue_name, QUEUE_NAME_MAX_BYTES)?;
        }
        TaskPlacement::DatabaseStep => {}
    }
    if let Some(binding) = task.run_limit() {
        validate_non_empty_text(
            "task run_limit name",
            &binding.limit_name,
            REGISTRY_NAME_MAX_BYTES,
        )?;
    }
    for value_name in &task.published_value_names {
        validate_non_empty_text("task value name", value_name, REGISTRY_NAME_MAX_BYTES)?;
    }
    Ok(())
}

fn validate_registration_request(req: &RegistrationRequest) -> Result<(), RegistrationError> {
    if req.prefetch_buffer > 0 && req.cluster_settings.cluster_cap.is_some() {
        return Err(RegistrationError::ClusterCapWithPrefetch);
    }

    let host_name_bytes = req.worker.hostname.len();
    if host_name_bytes == 0 || host_name_bytes > REGISTRY_NAME_MAX_BYTES {
        return Err(RegistrationError::HostNameInvalid {
            bytes: host_name_bytes,
            maximum: REGISTRY_NAME_MAX_BYTES,
        });
    }
    validate_non_empty_text(
        "worker process_name",
        &req.worker.process_name,
        REGISTRY_NAME_MAX_BYTES,
    )?;
    validate_cluster_settings(&req.cluster_settings)?;

    for rc in &req.retention_classes {
        let _ = rc.kind.leaf_days()?;
    }

    for code in &req.error_codes {
        if let Err(refusal) = crate::core::task::error::ErrorCodeText::parse(code) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "error code {code:?}: {refusal}"
            )));
        }
    }

    let mut queue_names = HashSet::new();
    for q in &req.queues {
        validate_non_empty_text("queue name", &q.name, QUEUE_NAME_MAX_BYTES)?;
        validate_priority("queue", q.priority)?;
        match q.permit_limit {
            Some(limit) => {
                let _ = resolve_stripe_count("queue", limit, q.stripe_count)?;
            }
            None => {
                if q.stripe_count.is_some() {
                    return Err(RegistrationError::InvalidDeclaration(format!(
                        "uncapped queue `{}` cannot specify stripe_count",
                        q.name
                    )));
                }
            }
        }
        if !queue_names.insert(q.name.as_str()) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "duplicate queue declaration `{}`",
                q.name
            )));
        }
    }

    let mut limit_names = HashSet::new();
    for limit in &req.run_limits {
        validate_non_empty_text("run limit name", &limit.name, REGISTRY_NAME_MAX_BYTES)?;
        if let Some(field) = &limit.key_field {
            validate_non_empty_text("run limit key field", field, REGISTRY_NAME_MAX_BYTES)?;
        }
        validate_scope_matches_key_field(limit)?;
        if !(1..=RUN_LIMIT_MAXIMUM).contains(&limit.initial_max_open) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "run limit `{}` initial_max_open {} out of range 1..={RUN_LIMIT_MAXIMUM}",
                limit.name, limit.initial_max_open
            )));
        }
        if let Some(reuse) = limit.place_reuse {
            let _ = duration_to_micros("place_reuse_delay", reuse.delay)?;
        }
        if !limit_names.insert(limit.name.as_str()) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "duplicate run limit declaration `{}`",
                limit.name
            )));
        }
    }

    let mut task_names = HashSet::new();
    for task in &req.tasks {
        validate_task_declaration(task)?;
        if !task_names.insert(task.name.as_str()) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "duplicate task declaration `{}`",
                task.name
            )));
        }
    }

    let mut workflow_forms = HashMap::new();
    for wf in &req.workflows {
        validate_non_empty_text("workflow name", &wf.name, REGISTRY_NAME_MAX_BYTES)?;
        if let Some(first_form) = workflow_forms.insert(wf.name.as_str(), wf.form) {
            return Err(workflow_listed_twice(&wf.name, first_form, wf.form));
        }
        let mut sig_names = HashSet::new();
        for sig in &wf.signals {
            validate_non_empty_text("signal name", &sig.name, REGISTRY_NAME_MAX_BYTES)?;
            if sig.name == RESERVED_END_REQUEST_SIGNAL {
                return match wf.form {
                    WorkflowForm::Graph => Err(RegistrationError::SignalOnGraphWorkflow {
                        workflow_name: wf.name.clone(),
                    }),
                    WorkflowForm::DurableFunction => Err(RegistrationError::ReservedSignalName {
                        workflow_name: wf.name.clone(),
                        signal_name: sig.name.clone(),
                    }),
                };
            }
            if !(1..=MAX_SIGNAL_BUFFER_LIMIT).contains(&sig.buffer_limit) {
                return Err(RegistrationError::InvalidDeclaration(format!(
                    "signal `{}` on workflow `{}` buffer_limit {} out of range 1..={MAX_SIGNAL_BUFFER_LIMIT}",
                    sig.name, wf.name, sig.buffer_limit
                )));
            }
            if !sig_names.insert(sig.name.as_str()) {
                return Err(RegistrationError::InvalidDeclaration(format!(
                    "duplicate signal `{}` on workflow `{}`",
                    sig.name, wf.name
                )));
            }
        }
        for value_name in &wf.published_value_names {
            validate_non_empty_text("workflow value name", value_name, REGISTRY_NAME_MAX_BYTES)?;
        }
    }

    let mut version_keys = HashSet::new();
    for wv in &req.workflow_versions {
        validate_non_empty_text(
            "workflow version workflow_name",
            &wv.workflow_name,
            REGISTRY_NAME_MAX_BYTES,
        )?;
        if wv.version < 1 {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "workflow `{}` version {} must be >= 1",
                wv.workflow_name, wv.version
            )));
        }
        validate_non_empty_text("wake_up_queue", &wv.wake_up_queue, QUEUE_NAME_MAX_BYTES)?;
        validate_priority("wake_up", wv.wake_up_priority)?;
        if let Some(binding) = &wv.run_limit {
            validate_non_empty_text(
                "workflow version run_limit name",
                &binding.limit_name,
                REGISTRY_NAME_MAX_BYTES,
            )?;
        }
        if wv.run_hooks.len() > HOOKS_PER_SUBJECT_MAXIMUM {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "workflow `{}` version {} declares {} run hooks (maximum {HOOKS_PER_SUBJECT_MAXIMUM})",
                wv.workflow_name,
                wv.version,
                wv.run_hooks.len()
            )));
        }
        if let Err(cause) = wv.run_deadline.stored() {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "workflow `{}` version {} run deadline: {cause}",
                wv.workflow_name, wv.version
            )));
        }
        for hook in &wv.run_hooks {
            match hook {
                HookTargetSpec::Task {
                    task_name,
                    deadline,
                } => {
                    validate_non_empty_text("hook task_name", task_name, REGISTRY_NAME_MAX_BYTES)?;
                    if let Err(cause) = deadline.stored() {
                        return Err(RegistrationError::InvalidDeclaration(format!(
                            "hook task `{task_name}` deadline: {cause}"
                        )));
                    }
                }
                HookTargetSpec::WorkflowVersion {
                    workflow_name,
                    version,
                } => {
                    validate_non_empty_text(
                        "hook workflow_name",
                        workflow_name,
                        REGISTRY_NAME_MAX_BYTES,
                    )?;
                    if *version < 1 {
                        return Err(RegistrationError::InvalidDeclaration(format!(
                            "hook workflow `{workflow_name}` version {version} must be >= 1"
                        )));
                    }
                }
            }
        }
        for (list_name, list) in [
            ("step_definitions", wv.step_definitions.as_slice()),
            ("observed_definitions", wv.observed_definitions()),
            ("sent_definitions", wv.sent_definitions()),
        ] {
            if list.len() > WORKFLOW_DEFINITION_LIST_MAXIMUM {
                return Err(RegistrationError::InvalidDeclaration(format!(
                    "workflow `{}` version {} `{list_name}` has {} entries (maximum {WORKFLOW_DEFINITION_LIST_MAXIMUM})",
                    wv.workflow_name,
                    wv.version,
                    list.len()
                )));
            }
            for target in list {
                validate_non_empty_text(
                    "wait target name",
                    target.name(),
                    REGISTRY_NAME_MAX_BYTES,
                )?;
            }
        }
        validate_version_signals(wv)?;
        if !version_keys.insert((wv.workflow_name.as_str(), wv.version)) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "duplicate workflow version declaration (`{}`, {})",
                wv.workflow_name, wv.version
            )));
        }
    }

    if let CodeSchedules::Set(set) = &req.code_schedules {
        validate_non_empty_text("schedule set name", &set.name, REGISTRY_NAME_MAX_BYTES)?;
    }
    let mut schedule_names = HashSet::new();
    for sched in req.code_schedules.listed() {
        validate_non_empty_text("schedule name", &sched.name, REGISTRY_NAME_MAX_BYTES)?;
        // The stored form has 1 to `STORED_PATTERN_MAX_BYTES` bytes.
        canonical_pattern_text(&sched.pattern)
            .map(drop)
            .map_err(|err| {
                RegistrationError::InvalidDeclaration(format!(
                    "schedule `{}` invalid pattern: {err}",
                    sched.name
                ))
            })?;
        validate_non_empty_text(
            "schedule time_zone",
            &sched.time_zone,
            crate::worker::scheduler::calculator::SCHEDULE_TIMEZONE_MAX_BYTES,
        )?;
        parse_timezone(&sched.time_zone).map_err(|err| {
            RegistrationError::InvalidDeclaration(format!(
                "schedule `{}` invalid time_zone `{}`: {err}",
                sched.name, sched.time_zone
            ))
        })?;
        if sched.catch_up < 1 {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "schedule `{}` catch_up {} must be >= 1",
                sched.name, sched.catch_up
            )));
        }
        let input_len = i64::try_from(sched.input.len()).unwrap_or(i64::MAX);
        if input_len > STORED_VALUE_MAXIMUM as i64 {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "schedule `{}` input size {} exceeds {STORED_VALUE_MAXIMUM}",
                sched.name, input_len
            )));
        }
        let _ = sched.retention_class().kind.leaf_days()?;
        match &sched.target {
            ScheduleTargetSpec::Task {
                task_name,
                priority,
                deadline_after,
                ..
            } => {
                validate_non_empty_text("schedule task_name", task_name, REGISTRY_NAME_MAX_BYTES)?;
                if let Some(priority) = priority {
                    if !(MIN_PRIORITY..=MAX_PRIORITY).contains(priority) {
                        return Err(RegistrationError::RefusedByCheckRule {
                            rule: CheckProblemCode::ValueOutOfBound,
                            detail: format!(
                                "schedule `{}` priority {priority} is outside \
                                 {MIN_PRIORITY}..={MAX_PRIORITY}",
                                sched.name
                            ),
                        });
                    }
                }
                if let Some(d) = deadline_after {
                    let _ = duration_to_micros("schedule deadline_after", *d)?;
                }
            }
            ScheduleTargetSpec::Workflow {
                workflow_name,
                version,
                ..
            } => {
                validate_non_empty_text(
                    "schedule workflow_name",
                    workflow_name,
                    REGISTRY_NAME_MAX_BYTES,
                )?;
                if *version < 1 {
                    return Err(RegistrationError::RefusedByCheckRule {
                        rule: CheckProblemCode::ValueOutOfBound,
                        detail: format!(
                            "schedule `{}` workflow version {version} is outside 1..=32767",
                            sched.name
                        ),
                    });
                }
            }
        }
        if !schedule_names.insert(sched.name.as_str()) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "duplicate code schedule declaration `{}`",
                sched.name
            )));
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Internal registration transaction helpers
// ---------------------------------------------------------------------------

async fn acquire_schema_registration_lock_shared(
    tx: &Transaction<'_>,
) -> Result<(), RegistrationError> {
    let lock_ns = crate::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;
    tx.execute(
        "SELECT pg_advisory_xact_lock_shared($1::integer, 0)",
        &[&lock_ns],
    )
    .await?;
    Ok(())
}

async fn check_schema_compatible_under_lock(
    tx: &Transaction<'_>,
    client: i64,
) -> Result<(), RegistrationError> {
    let row = tx
        .query_one(
            "SELECT COALESCE(MAX(version), 0)::bigint, \
                    COALESCE(MAX(min_compatible_version), 0)::bigint \
             FROM horsies.horsies_migrations",
            &[],
        )
        .await?;
    let found: i64 = row.get(0);
    let minimum_compatible: i64 = row.get(1);
    if minimum_compatible > client {
        return Err(RegistrationError::SchemaIncompatible {
            found,
            client,
            minimum_compatible,
        });
    }
    Ok(())
}

async fn acquire_registry_order_lock(tx: &Transaction<'_>) -> Result<(), RegistrationError> {
    tx.execute(
        "SELECT pg_advisory_xact_lock($1, $2)",
        &[&REGISTRY_ORDER_LOCK_KEY1, &REGISTRY_ORDER_LOCK_KEY2],
    )
    .await?;
    Ok(())
}

async fn next_smallint_id(
    tx: &Transaction<'_>,
    table: &str,
    column: &str,
) -> Result<i16, RegistrationError> {
    let sql = format!("SELECT COALESCE(MAX({column})::integer, 0) + 1 FROM horsies.{table}");
    let next: i32 = tx.query_one(&sql, &[]).await?.get(0);
    i16::try_from(next).map_err(|_| RegistrationError::RegistryIdRangeExhausted {
        table: table.to_owned(),
        column: column.to_owned(),
        next: i64::from(next),
    })
}

async fn next_int_id(
    tx: &Transaction<'_>,
    table: &str,
    column: &str,
) -> Result<i32, RegistrationError> {
    let sql = format!("SELECT COALESCE(MAX({column})::bigint, 0) + 1 FROM horsies.{table}");
    let next: i64 = tx.query_one(&sql, &[]).await?.get(0);
    i32::try_from(next).map_err(|_| RegistrationError::RegistryIdRangeExhausted {
        table: table.to_owned(),
        column: column.to_owned(),
        next,
    })
}

async fn ensure_retention_class(
    tx: &Transaction<'_>,
    decl: RetentionClassDeclaration,
    cache: &mut HashMap<RetentionClassDeclaration, i16>,
) -> Result<i16, RegistrationError> {
    if let Some(&id) = cache.get(&decl) {
        return Ok(id);
    }
    let family = decl.family.as_i16();
    let existing = match decl.kind {
        RetentionKind::Period { days } => {
            tx.query_opt(
                "SELECT retention_class_id \
                 FROM horsies.horsies_retention_classes \
                 WHERE family = $1 AND kind = 1 AND period_days = $2",
                &[&family, &days],
            )
            .await?
        }
        RetentionKind::Forever => {
            tx.query_opt(
                "SELECT retention_class_id \
                 FROM horsies.horsies_retention_classes \
                 WHERE family = $1 AND kind = 2",
                &[&family],
            )
            .await?
        }
    };
    let id = match existing {
        Some(row) => row.get(0),
        None => {
            let new_id =
                next_smallint_id(tx, "horsies_retention_classes", "retention_class_id").await?;
            let kind_code = decl.kind.code();
            let period_days = decl.kind.period_days();
            let leaf_days = decl.kind.leaf_days()?;
            tx.execute(
                "INSERT INTO horsies.horsies_retention_classes \
                     (retention_class_id, family, kind, period_days, leaf_days) \
                 VALUES ($1, $2, $3, $4, $5)",
                &[&new_id, &family, &kind_code, &period_days, &leaf_days],
            )
            .await?;
            new_id
        }
    };
    cache.insert(decl, id);
    Ok(id)
}

/// Step 5 of a registration: makes sure that each retention class exists, and
/// keeps their ids in `ids`.
async fn ensure_retention_classes_in_tx(
    tx: &Transaction<'_>,
    classes: &[RetentionClassDeclaration],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    for &class in classes {
        let _ = ensure_retention_class(tx, class, &mut ids.retention_classes).await?;
    }
    Ok(())
}

/// Registers `classes` alone, with no worker and no definition, in the order given:
/// a later registration finds them with these ids.
#[cfg(test)]
pub(crate) async fn register_retention_classes_alone(
    client: &mut Client,
    classes: &[RetentionClassDeclaration],
) -> Result<(), RegistrationError> {
    let tx = client.transaction().await?;
    let mut ids = HashMap::new();
    for &class in classes {
        let _id = ensure_retention_class(&tx, class, &mut ids).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn ensure_task_options(
    tx: &Transaction<'_>,
    spec: &TaskOptionsSpec,
    cache: &mut HashMap<Uuid, i32>,
) -> Result<i32, RegistrationError> {
    if let Some(&id) = cache.get(&spec.digest) {
        return Ok(id);
    }
    let existing = tx
        .query_opt(
            "SELECT options_id FROM horsies.horsies_task_options WHERE options_digest = $1",
            &[&spec.digest],
        )
        .await?;
    let id = match existing {
        Some(row) => row.get(0),
        None => {
            let new_id = next_int_id(tx, "horsies_task_options", "options_id").await?;
            tx.execute(
                "INSERT INTO horsies.horsies_task_options (options_id, options_digest, options) \
                 VALUES ($1, $2, $3)",
                &[&new_id, &spec.digest, &spec.encoded],
            )
            .await?;
            new_id
        }
    };
    cache.insert(spec.digest, id);
    Ok(id)
}

async fn ensure_attempt_route(
    tx: &Transaction<'_>,
    queue_id: i16,
    mode: ExecutionMode,
    cache: &mut HashMap<(i16, ExecutionMode), i32>,
) -> Result<i32, RegistrationError> {
    if let Some(&id) = cache.get(&(queue_id, mode)) {
        return Ok(id);
    }
    let mode_code = mode.to_db_code();
    let existing = tx
        .query_opt(
            "SELECT route_id \
             FROM horsies.horsies_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
            &[&queue_id, &mode_code],
        )
        .await?;
    let id = match existing {
        Some(row) => row.get(0),
        None => {
            let new_id = next_int_id(tx, "horsies_claim_routes", "route_id").await?;
            tx.execute(
                "INSERT INTO horsies.horsies_claim_routes \
                     (route_id, workflow_version_id, queue_id, kind, execution_mode) \
                 VALUES ($1, NULL, $2, 1, $3)",
                &[&new_id, &queue_id, &mode_code],
            )
            .await?;
            new_id
        }
    };
    cache.insert((queue_id, mode), id);
    Ok(id)
}

async fn ensure_wake_up_route(
    tx: &Transaction<'_>,
    queue_id: i16,
    workflow_version_id: i32,
    mode: ExecutionMode,
    priority: i16,
    cache: &mut HashMap<(i16, i32, ExecutionMode), i32>,
) -> Result<i32, RegistrationError> {
    let key = (queue_id, workflow_version_id, mode);
    let route_id = if let Some(&id) = cache.get(&key) {
        id
    } else {
        let mode_code = mode.to_db_code();
        let existing = tx
            .query_opt(
                "SELECT route_id \
                 FROM horsies.horsies_claim_routes \
                 WHERE kind = 2 AND queue_id = $1 AND workflow_version_id = $2 AND execution_mode = $3",
                &[&queue_id, &workflow_version_id, &mode_code],
            )
            .await?;
        let id = match existing {
            Some(row) => row.get(0),
            None => {
                let new_id = next_int_id(tx, "horsies_claim_routes", "route_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_claim_routes \
                         (route_id, workflow_version_id, queue_id, kind, execution_mode) \
                     VALUES ($1, $2, $3, 2, $4)",
                    &[&new_id, &workflow_version_id, &queue_id, &mode_code],
                )
                .await?;
                new_id
            }
        };
        cache.insert(key, id);
        id
    };

    tx.execute(
        "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
         VALUES ($1, $2) \
         ON CONFLICT (route_id, priority) DO NOTHING",
        &[&route_id, &priority],
    )
    .await?;

    Ok(route_id)
}

async fn lookup_queue_id(
    tx: &Transaction<'_>,
    queue_name: &str,
    cache: &HashMap<String, i16>,
) -> Result<i16, RegistrationError> {
    if let Some(&id) = cache.get(queue_name) {
        return Ok(id);
    }
    let Some(row) = tx
        .query_opt(
            "SELECT queue_id FROM horsies.horsies_queues WHERE name = $1",
            &[&queue_name],
        )
        .await?
    else {
        return Err(RegistrationError::QueueNotRegistered {
            queue_name: queue_name.to_owned(),
        });
    };
    Ok(row.get(0))
}

async fn lookup_run_limit_id(
    tx: &Transaction<'_>,
    limit_name: &str,
    cache: &HashMap<String, i32>,
) -> Result<i32, RegistrationError> {
    if let Some(&id) = cache.get(limit_name) {
        return Ok(id);
    }
    let Some(row) = tx
        .query_opt(
            "SELECT run_limit_id FROM horsies.horsies_run_limits WHERE name = $1",
            &[&limit_name],
        )
        .await?
    else {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "referenced run limit `{limit_name}` is not registered"
        )));
    };
    Ok(row.get(0))
}

/// Refuses a binding whose scope differs from the scope of its limit.
///
/// Errors: [`RegistrationError::RunLimitBindingScopeConflict`]; a database
/// error. Writes nothing.
async fn ensure_binding_scope_is_limit_scope(
    tx: &Transaction<'_>,
    owner: &str,
    binding: &RunLimitBinding,
    run_limit_id: i32,
) -> Result<(), RegistrationError> {
    let row = tx
        .query_one(
            "SELECT scope FROM horsies.horsies_run_limits WHERE run_limit_id = $1",
            &[&run_limit_id],
        )
        .await?;
    let limit_scope = RunLimitScope::from_i16(row.get(0))?;
    match limit_scope == binding.scope {
        true => Ok(()),
        false => Err(RegistrationError::RunLimitBindingScopeConflict {
            owner: owner.to_owned(),
            limit_name: binding.limit_name.clone(),
            limit_scope,
            binding_scope: binding.scope,
        }),
    }
}

async fn lookup_task_info(
    tx: &Transaction<'_>,
    task_name: &str,
) -> Result<(i32, TaskKind), RegistrationError> {
    let Some(row) = tx
        .query_opt(
            "SELECT task_name_id, kind FROM horsies.horsies_task_names WHERE name = $1",
            &[&task_name],
        )
        .await?
    else {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "referenced task `{task_name}` is not registered"
        )));
    };
    let id: i32 = row.get(0);
    let kind = TaskKind::from_i16(row.get(1))?;
    Ok((id, kind))
}

async fn lookup_workflow_info(
    tx: &Transaction<'_>,
    workflow_name: &str,
) -> Result<(i32, WorkflowForm), RegistrationError> {
    let Some(row) = tx
        .query_opt(
            "SELECT workflow_id, form FROM horsies.horsies_workflows WHERE name = $1",
            &[&workflow_name],
        )
        .await?
    else {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "referenced workflow `{workflow_name}` is not registered"
        )));
    };
    let id: i32 = row.get(0);
    let form = WorkflowForm::from_i16(row.get(1))?;
    Ok((id, form))
}

async fn lookup_workflow_version_id(
    tx: &Transaction<'_>,
    workflow_name: &str,
    version: i16,
    cache: &HashMap<(String, i16), i32>,
) -> Result<i32, RegistrationError> {
    if let Some(&id) = cache.get(&(workflow_name.to_owned(), version)) {
        return Ok(id);
    }
    let Some(row) = tx
        .query_opt(
            "SELECT wv.workflow_version_id \
             FROM horsies.horsies_workflow_versions AS wv \
             JOIN horsies.horsies_workflows AS w ON w.workflow_id = wv.workflow_id \
             WHERE w.name = $1 AND wv.version = $2",
            &[&workflow_name, &version],
        )
        .await?
    else {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "referenced workflow version (`{workflow_name}`, {version}) is not registered"
        )));
    };
    Ok(row.get(0))
}

/// Checks the signal names of one version declaration: each 1 to
/// `REGISTRY_NAME_MAX_BYTES` bytes, not the reserved end request name (the
/// registration adds it to a durable function version), no name twice, and
/// at most `WORKFLOW_DEFINITION_LIST_MAXIMUM` names (the bound of a version's
/// definition lists). Pure.
fn validate_version_signals(wv: &WorkflowVersionDeclaration) -> Result<(), RegistrationError> {
    if wv.signals.len() > WORKFLOW_DEFINITION_LIST_MAXIMUM {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "workflow `{}` version {} `signals` has {} entries (maximum {WORKFLOW_DEFINITION_LIST_MAXIMUM})",
            wv.workflow_name,
            wv.version,
            wv.signals.len()
        )));
    }
    let mut seen = HashSet::new();
    for name in &wv.signals {
        validate_non_empty_text("version signal name", name, REGISTRY_NAME_MAX_BYTES)?;
        if name == RESERVED_END_REQUEST_SIGNAL {
            return Err(RegistrationError::ReservedSignalName {
                workflow_name: wv.workflow_name.clone(),
                signal_name: name.clone(),
            });
        }
        if !seen.insert(name.as_str()) {
            return Err(RegistrationError::InvalidDeclaration(format!(
                "workflow `{}` version {} names signal `{name}` twice",
                wv.workflow_name, wv.version
            )));
        }
    }
    Ok(())
}

/// Checks that the form of the version `wv` is the form of its workflow.
/// A client that passed the check never writes a version of another form than
/// its workflow: `WORKFLOW_FORM_MISMATCH` refuses it. Pure.
fn check_version_form(
    wv: &WorkflowVersionDeclaration,
    form: WorkflowForm,
) -> Result<(), RegistrationError> {
    let version_form = wv.body.form();
    match version_form == form {
        true => Ok(()),
        false => Err(RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::WorkflowFormMismatch,
            detail: format!(
                "workflow `{}` is a {form:?} and its version {} is a {version_form:?}",
                wv.workflow_name, wv.version
            ),
        }),
    }
}

/// The refusal of two workflow declarations that carry one name: the same
/// form is `WORKFLOW_NAME_REPEATED`, another form is `WORKFLOW_FORM_MISMATCH`.
/// Pure.
fn workflow_listed_twice(
    name: &str,
    first_form: WorkflowForm,
    second_form: WorkflowForm,
) -> RegistrationError {
    let rule = match first_form == second_form {
        true => CheckProblemCode::WorkflowNameRepeated,
        false => CheckProblemCode::WorkflowFormMismatch,
    };
    RegistrationError::RefusedByCheckRule {
        rule,
        detail: format!("workflow `{name}` is declared as {first_form:?} and as {second_form:?}"),
    }
}

/// The signal name ids that one workflow version accepts, ascending: the
/// rows of its declared signal names and, for a durable function, of the
/// built-in end request. `None`: the version accepts no signal. Reads only;
/// the signal name rows of the request's workflows are written before.
///
/// Errors: `InvalidDeclaration` when the version names a signal that its
/// workflow does not declare; a failed statement.
async fn version_signal_name_ids(
    tx: &Transaction<'_>,
    wv: &WorkflowVersionDeclaration,
    workflow_id: i32,
    form: WorkflowForm,
) -> Result<Option<Vec<i32>>, RegistrationError> {
    let mut names: Vec<&str> = wv.signals.iter().map(String::as_str).collect();
    match form {
        WorkflowForm::DurableFunction => names.push(RESERVED_END_REQUEST_SIGNAL),
        WorkflowForm::Graph => {}
    }
    if names.is_empty() {
        return Ok(None);
    }
    let rows = tx
        .query(
            "SELECT signal_name_id, name FROM horsies.horsies_signal_names \
             WHERE workflow_id = $1 AND name = ANY($2::text[]) \
             ORDER BY signal_name_id",
            &[&workflow_id, &names],
        )
        .await?;
    let found: HashSet<String> = rows.iter().map(|row| row.get::<_, String>(1)).collect();
    if let Some(missing) = names.iter().find(|name| !found.contains(**name)) {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "workflow `{}` version {} accepts signal `{missing}`, which its workflow does not \
             declare",
            wv.workflow_name, wv.version
        )));
    }
    Ok(Some(rows.iter().map(|row| row.get::<_, i32>(0)).collect()))
}

async fn ensure_signal_name(
    tx: &Transaction<'_>,
    workflow_id: i32,
    signal_name: &str,
    buffer_limit: i32,
    update_existing: bool,
) -> Result<i32, RegistrationError> {
    let existing = tx
        .query_opt(
            "SELECT signal_name_id, buffer_limit \
             FROM horsies.horsies_signal_names \
             WHERE workflow_id = $1 AND name = $2",
            &[&workflow_id, &signal_name],
        )
        .await?;
    match existing {
        Some(row) => {
            let id: i32 = row.get(0);
            let stored_limit: i32 = row.get(1);
            if update_existing && stored_limit != buffer_limit {
                tx.execute(
                    "UPDATE horsies.horsies_signal_names SET buffer_limit = $2 WHERE signal_name_id = $1",
                    &[&id, &buffer_limit],
                )
                .await?;
            }
            Ok(id)
        }
        None => {
            let new_id = next_int_id(tx, "horsies_signal_names", "signal_name_id").await?;
            tx.execute(
                "INSERT INTO horsies.horsies_signal_names (signal_name_id, workflow_id, buffer_limit, name) \
                 VALUES ($1, $2, $3, $4)",
                &[&new_id, &workflow_id, &buffer_limit, &signal_name],
            )
            .await?;
            Ok(new_id)
        }
    }
}

async fn ensure_value_name(
    tx: &Transaction<'_>,
    owner_kind: i16,
    workflow_id: Option<i32>,
    task_name_id: Option<i32>,
    name: &str,
) -> Result<i32, RegistrationError> {
    let existing = match owner_kind {
        1 => {
            tx.query_opt(
                "SELECT value_name_id \
                 FROM horsies.horsies_value_names \
                 WHERE owner_kind = 1 AND workflow_id IS NULL AND task_name_id = $1 AND name = $2",
                &[&task_name_id, &name],
            )
            .await?
        }
        2 => {
            tx.query_opt(
                "SELECT value_name_id \
                 FROM horsies.horsies_value_names \
                 WHERE owner_kind = 2 AND workflow_id = $1 AND task_name_id IS NULL AND name = $2",
                &[&workflow_id, &name],
            )
            .await?
        }
        other => {
            return Err(RegistrationError::InvariantBroken(
                RegistryInvariant::ValueOwnerKindUnknown { code: other },
            ));
        }
    };
    match existing {
        Some(row) => Ok(row.get(0)),
        None => {
            let new_id = next_int_id(tx, "horsies_value_names", "value_name_id").await?;
            tx.execute(
                "INSERT INTO horsies.horsies_value_names \
                     (value_name_id, workflow_id, task_name_id, owner_kind, name) \
                 VALUES ($1, $2, $3, $4, $5)",
                &[&new_id, &workflow_id, &task_name_id, &owner_kind, &name],
            )
            .await?;
            Ok(new_id)
        }
    }
}

/// The key of a run hook target: its task (a queued task) or its version, with
/// the stored deadline.
async fn hook_target_key(
    tx: &Transaction<'_>,
    spec: &HookTargetSpec,
    workflow_version_cache: &HashMap<(String, i16), i32>,
) -> Result<HookTargetKey, RegistrationError> {
    match spec {
        HookTargetSpec::Task {
            task_name,
            deadline,
        } => {
            let (task_name_id, task_kind) = lookup_task_info(tx, task_name).await?;
            if task_kind != TaskKind::Queued {
                return Err(RegistrationError::RefusedByCheckRule {
                    rule: CheckProblemCode::EndHookTargetNotQueuedTask,
                    detail: format!("hook target task `{task_name}` must be a queued task"),
                });
            }
            let stored = deadline.stored().map_err(|cause| {
                RegistrationError::InvalidDeclaration(format!(
                    "hook task `{task_name}` deadline: {cause}"
                ))
            })?;
            Ok(HookTargetKey::task(task_name_id, stored))
        }
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => {
            let version_id =
                lookup_workflow_version_id(tx, workflow_name, *version, workflow_version_cache)
                    .await?;
            Ok(HookTargetKey::workflow_version(version_id))
        }
    }
}

/// What the read of a run hook target by its identity found.
struct RunHookTargetRow {
    /// The id of the target row, when it exists.
    hook_target_id: Option<i32>,
    /// The scope of the run limit of the target's task or version, when it
    /// has one.
    run_limit_scope: Option<RunLimitScope>,
}

/// The id of a run hook target row, read by its identity, with the run limit
/// scope of its task or version.
async fn read_hook_target_id(
    tx: &Transaction<'_>,
    key: &HookTargetKey,
    spec: &HookTargetSpec,
) -> Result<RunHookTargetRow, RegistrationError> {
    let row = match spec {
        HookTargetSpec::Task { task_name, .. } => {
            tx.query_opt(
                READ_TASK_HOOK_TARGET_SQL,
                &[task_name, &key.deadline_kind, &key.deadline_micros],
            )
            .await?
        }
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => {
            tx.query_opt(READ_WORKFLOW_HOOK_TARGET_SQL, &[workflow_name, version])
                .await?
        }
    };
    let Some(found) = row else {
        panic!("run hook target {spec:?} has no task or version row after its key was read");
    };
    let scope: Option<i16> = found.try_get("run_limit_scope")?;
    Ok(RunHookTargetRow {
        hook_target_id: found.try_get("hook_target_id")?,
        run_limit_scope: scope.map(RunLimitScope::from_i16).transpose()?,
    })
}

/// Writes the target rows of the run hooks of every declared version that do
/// not exist, in ascending key (the order of every writer of targets), and
/// keeps the id of each in `hook_cache`.
async fn ensure_hook_targets(
    tx: &Transaction<'_>,
    versions: &[WorkflowVersionDeclaration],
    workflow_version_cache: &HashMap<(String, i16), i32>,
    hook_cache: &mut HashMap<HookTargetSpec, i32>,
) -> Result<(), RegistrationError> {
    let mut keyed: BTreeMap<HookTargetKey, HookTargetSpec> = BTreeMap::new();
    for spec in versions.iter().flat_map(|wv| wv.run_hooks.iter()) {
        let key = hook_target_key(tx, spec, workflow_version_cache).await?;
        let _replaced = keyed.insert(key, spec.clone());
    }
    let mut inserted_any = false;
    for (key, spec) in &keyed {
        let found = read_hook_target_id(tx, key, spec).await?;
        if matches!(found.run_limit_scope, Some(RunLimitScope::InputField)) {
            return Err(RegistrationError::EndHookTargetRunLimitKeyedByInputField {
                target: spec.clone(),
            });
        }
        if found.hook_target_id.is_none() {
            let _inserted = tx
                .execute(
                    INSERT_HOOK_TARGET_SQL,
                    &[
                        &key.task_name_id,
                        &key.workflow_version_id,
                        &key.deadline_micros,
                        &key.kind,
                        &key.deadline_kind,
                    ],
                )
                .await?;
            inserted_any = true;
        }
        let Some(id) = read_hook_target_id(tx, key, spec).await?.hook_target_id else {
            panic!("hook target {spec:?} has no row after its insert in the registration");
        };
        let _replaced = hook_cache.insert(spec.clone(), id);
    }
    if inserted_any {
        refuse_hook_target_rows_over_maximum(tx).await?;
    }
    Ok(())
}

/// Counts the end hook target rows after the registration's inserts, under the
/// registry order lock that the registration took first (so the count is
/// exact), and refuses a count over [`HOOK_TARGET_ROWS_MAXIMUM`].
async fn refuse_hook_target_rows_over_maximum(
    tx: &Transaction<'_>,
) -> Result<(), RegistrationError> {
    let rows: i64 = tx
        .query_one(COUNT_HOOK_TARGETS_SQL, &[])
        .await?
        .try_get(0)?;
    refuse_hook_target_rows_above_maximum(rows)
}

struct RegisteredVersionPass1 {
    workflow_version_id: i32,
    wake_up_queue_id: i16,
    is_new: bool,
    existing_hook_target_ids: Option<Vec<i32>>,
}

/// Who writes a declaration into the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeclarationWriter {
    /// A worker that starts. A code schedule that comes back into the registry
    /// fires from now on.
    StartingWorker,
    /// A live worker that declared the same at its start. A code schedule that
    /// comes back kept its next fire time: the fire times since then were
    /// missed, and `catch_up` decides about them.
    LiveWorker,
}

async fn register_worker_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegisteredIds, RegistrationError> {
    lock_registry_in_tx(tx).await?;
    lock_code_schedules_in_tx(tx, &req.code_schedules).await?;
    seed_registry_singletons_in_tx(tx).await?;
    let worker_id = insert_worker_row_in_tx(tx, &req.worker).await?;
    let writer = DeclarationWriter::StartingWorker;
    let mut ids = write_declaration_in_tx(tx, req, worker_id, writer, codec).await?;
    read_attempt_routes_of_queues_in_tx(tx, &mut ids).await?;
    Ok(ids)
}

/// Adds every attempt route of the queues of `ids` to `ids`. A task run keeps
/// the route of the declaration that it was sent with, and a later declaration
/// can give its task another mode or another queue. The worker serves its
/// queues, so it claims the runs that wait on such a route too. Reads only.
///
/// Errors: [`RegistrationError::Statement`];
/// [`RegistrationError::StoredCodeUnexpected`] for a stored mode that is no mode.
async fn read_attempt_routes_of_queues_in_tx(
    tx: &Transaction<'_>,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let queue_ids: Vec<i16> = ids.queues.values().copied().collect();
    let routes = tx
        .query(
            "SELECT queue_id, execution_mode, route_id \
             FROM horsies.horsies_claim_routes \
             WHERE kind = 1 AND queue_id = ANY($1::smallint[])",
            &[&queue_ids],
        )
        .await?;
    for route in &routes {
        let queue_id: i16 = route.try_get("queue_id")?;
        let mode = stored_execution_mode(route.try_get("execution_mode")?)?;
        let route_id: i32 = route.try_get("route_id")?;
        let _known = ids.attempt_routes.insert((queue_id, mode), route_id);
    }
    Ok(())
}

/// Takes the locks of a write of the registry, for the rest of the
/// transaction.
///
/// Errors: [`RegistrationError::SchemaIncompatible`] when the schema of the
/// database is too new for this build; [`RegistrationError::Statement`].
async fn lock_registry_in_tx(tx: &Transaction<'_>) -> Result<(), RegistrationError> {
    // 0. Take the shared schema-registration lock first (before the exclusive
    //    registry order lock) and re-check horsies_migrations so no older
    //    worker can register while a breaking migration runs or after it
    //    commits. Worker beats never take this lock.
    let schema_version: i64 = crate::broker::migrations::expected_schema_version();
    acquire_schema_registration_lock_shared(tx).await?;
    check_schema_compatible_under_lock(tx, schema_version).await?;

    // 1. Acquire the exclusive registry order lock first and alone.
    acquire_registry_order_lock(tx).await
}

/// Locks the state rows of the code schedules whose definitions a declaration
/// of `code_schedules` writes or deletes: the ones of its set and the ones that
/// it names. Locks nothing without a set.
///
/// Errors: [`RegistrationError::ScheduleNameOwnedByData`] for a declared name
/// that a data schedule has; [`RegistrationError::ScheduleNameOwnedByOtherSet`]
/// for a declared name that a schedule of another set has;
/// [`RegistrationError::Statement`].
async fn lock_code_schedules_in_tx(
    tx: &Transaction<'_>,
    code_schedules: &CodeSchedules,
) -> Result<(), RegistrationError> {
    let CodeSchedules::Set(set) = code_schedules else {
        return Ok(());
    };
    // 2. Lock the state rows of the schedules of the set and of any schedule named by this
    //    registration in ascending name order before any write, honoring the transaction lock order.
    let target_schedule_names: Vec<&str> = set.schedules.iter().map(|s| s.name.as_str()).collect();
    let _locked_states = tx
        .query(
            "SELECT s.schedule_name_id, n.name \
             FROM horsies.horsies_schedule_state AS s \
             JOIN horsies.horsies_schedule_names AS n ON n.schedule_name_id = s.schedule_name_id \
             LEFT JOIN horsies.horsies_schedule_definitions AS d ON d.schedule_name_id = s.schedule_name_id \
             WHERE d.schedule_set = $2 OR n.name = ANY($1::text[]) \
             ORDER BY n.name ASC \
             FOR UPDATE OF s",
            &[&target_schedule_names, &set.name],
        )
        .await?;

    // Fail fast if data (owner = 2) or another set owns a declared name.
    let conflict_row = tx
        .query_opt(
            "SELECT n.name, d.owner, d.schedule_set \
             FROM horsies.horsies_schedule_definitions AS d \
             JOIN horsies.horsies_schedule_names AS n ON n.schedule_name_id = d.schedule_name_id \
             WHERE d.schedule_set IS DISTINCT FROM $2 AND n.name = ANY($1::text[]) \
             ORDER BY n.name ASC \
             LIMIT 1",
            &[&target_schedule_names, &set.name],
        )
        .await?;
    match conflict_row {
        Some(row) => refuse_schedule_name_of_another_owner(
            row.get(0),
            &set.name,
            &ScheduleOwner::of_stored(row.get(1), row.get(2))?,
        ),
        None => Ok(()),
    }
}

/// Writes the bookkeeping rows of the database that the first registration
/// makes.
async fn seed_registry_singletons_in_tx(tx: &Transaction<'_>) -> Result<(), RegistrationError> {
    // 3. Seed singleton bookkeeping rows once on first registration.
    tx.execute(
        "INSERT INTO horsies.horsies_sweep_marks (deleted_below, record_kind) \
         VALUES ('-infinity'::timestamptz, 1), ('-infinity'::timestamptz, 2) \
         ON CONFLICT (record_kind) DO NOTHING",
        &[],
    )
    .await?;
    tx.execute(
        "INSERT INTO horsies.horsies_feed_counter (next_position, dropped_below) \
         VALUES (1, 1) \
         ON CONFLICT ((true)) DO NOTHING",
        &[],
    )
    .await?;
    Ok(())
}

/// Inserts the row of the worker process and gives its id.
pub(crate) async fn insert_worker_row_in_tx(
    tx: &Transaction<'_>,
    worker: &WorkerIdentity,
) -> Result<i32, RegistrationError> {
    // 4. Allocate worker_id and insert the worker process row. The row records the schema version of
    // this build: an installer refuses a migration that this version cannot serve while the worker lives.
    let schema_version: i64 = crate::broker::migrations::expected_schema_version();
    // A span past the range of the column holds for ever, as the largest one does.
    let death_span_micros = i64::try_from(worker.death_span.as_micros()).unwrap_or(i64::MAX);
    let settle_span_micros = i64::try_from(worker.settle_span.as_micros()).unwrap_or(i64::MAX);
    let claim_lease_micros = i64::try_from(worker.claim_lease.as_micros()).unwrap_or(i64::MAX);
    let configuration = ConfigurationColumns::of(&worker.configuration);
    let mut values: Vec<&(dyn ToSql + Sync)> = vec![
        &worker.pid,
        &worker.hostname,
        &worker.process_name,
        &worker.capabilities,
        &schema_version,
        &death_span_micros,
        &claim_lease_micros,
        &settle_span_micros,
    ];
    values.extend(configuration.values());
    let worker_id: i32 = tx
        .query_one(
            "INSERT INTO horsies.horsies_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, capabilities, \
                 schema_version, death_span, claim_lease, settle_span, \
                 beat_interval, self_stop_after, drain_timeout, turn_linger, turn_time_slice, \
                 turn_time_limit, turn_crash_limit, claims_past_seats, connections, \
                 isolated_children, isolated_connections, isolated_replaced_after_tasks, \
                 isolated_replaced_above_bytes, shared_async_children, shared_async_seats, \
                 shared_async_connections, shared_async_replaced_after_tasks, \
                 shared_async_replaced_above_bytes, shared_thread_children, shared_thread_seats, \
                 shared_thread_connections, shared_thread_replaced_after_tasks, \
                 shared_thread_replaced_above_bytes \
             ) VALUES ( \
                 nextval('horsies.horsies_worker_id')::integer, 0, horsies.horsies_now(), horsies.horsies_now(), \
                 NULL, NULL, NULL, NULL, $1, $2, $3, $4, $5, \
                 $6::bigint * interval '1 microsecond', $7::bigint * interval '1 microsecond', \
                 $8::bigint * interval '1 microsecond', \
                 $9::bigint * interval '1 microsecond', $10::bigint * interval '1 microsecond', \
                 $11::bigint * interval '1 microsecond', $12::bigint * interval '1 microsecond', \
                 $13::bigint * interval '1 microsecond', $14::bigint * interval '1 microsecond', \
                 $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31 \
             ) \
             RETURNING worker_id",
            &values,
        )
        .await?
        .get(0);
    Ok(worker_id)
}

/// Writes the whole declaration of `req` as the worker `worker_id`, whose row
/// exists: afterwards the registry holds the queues with their caps, the task
/// names, the signal bounds, the code schedules and the cluster settings of
/// `req`, and `horsies_cluster_settings.registered_by` names the worker. The
/// definition of a code schedule that `req` does not list is deleted; its state
/// row stays. Does not commit.
///
/// Errors: [`RegistrationError`]; the caller rolls back.
async fn write_declaration_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    worker_id: i32,
    writer: DeclarationWriter,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegisteredIds, RegistrationError> {
    let mut ids = RegisteredIds::of_worker(worker_id);
    write_queues_and_limits_in_tx(tx, req, &mut ids).await?;
    let tasks: Vec<&TaskDeclaration> = req.tasks.iter().collect();
    write_tasks_in_tx(tx, &tasks, &mut ids).await?;
    write_workflows_and_schedules_in_tx(tx, req, writer, codec, &mut ids).await?;
    Ok(ids)
}

/// Steps 5 to 8 of a registration: the retention classes, the error codes, the
/// queues and the run limits of `req`.
async fn write_queues_and_limits_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    ensure_retention_classes_in_tx(tx, &req.retention_classes, ids).await?;

    // 6. Error codes.
    for code in &req.error_codes {
        if ids.error_codes.contains_key(code) {
            continue;
        }
        let existing = tx
            .query_opt(
                "SELECT error_code_id FROM horsies.horsies_error_codes WHERE code = $1",
                &[code],
            )
            .await?;
        let error_code_id = match existing {
            Some(row) => row.get(0),
            None => {
                let new_id = next_int_id(tx, "horsies_error_codes", "error_code_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_error_codes (error_code_id, code) VALUES ($1, $2)",
                    &[&new_id, code],
                )
                .await?;
                new_id
            }
        };
        ids.error_codes.insert(code.clone(), error_code_id);
    }

    // 7. Queues.
    for q in &req.queues {
        let permit_cap_kind = match q.permit_limit {
            Some(_) => PermitCapKind::Capped,
            None => PermitCapKind::Uncapped,
        };
        let cap_kind_code = permit_cap_kind.as_i16();
        let existing = tx
            .query_opt(
                "SELECT queue_id, priority, permit_cap_kind FROM horsies.horsies_queues WHERE name = $1",
                &[&q.name],
            )
            .await?;
        let queue_id = match existing {
            Some(row) => {
                let qid: i16 = row.get(0);
                let old_priority: i16 = row.get(1);
                let old_cap_kind: i16 = row.get(2);
                if old_priority != q.priority || old_cap_kind != cap_kind_code {
                    tx.execute(
                        "UPDATE horsies.horsies_queues \
                         SET priority = $2, permit_cap_kind = $3 \
                         WHERE queue_id = $1",
                        &[&qid, &q.priority, &cap_kind_code],
                    )
                    .await?;
                }
                qid
            }
            None => {
                let new_id = next_smallint_id(tx, "horsies_queues", "queue_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_queues (queue_id, priority, permit_cap_kind, name) \
                     VALUES ($1, $2, $3, $4)",
                    &[&new_id, &q.priority, &cap_kind_code, &q.name],
                )
                .await?;
                new_id
            }
        };
        ids.queues.insert(q.name.clone(), queue_id);
    }

    // 8. Run limits (refuse place_reuse / when_full changes; never overwrite max_open).
    for limit in &req.run_limits {
        let declared_reuse_us: Option<i64> = match limit.place_reuse {
            Some(reuse) => Some(duration_to_micros("place_reuse_delay", reuse.delay)?),
            None => None,
        };
        let declared_reuse_from = limit.place_reuse.map(|reuse| reuse.counts_from.as_i16());
        let declared_when_full = limit.when_full.as_i16();

        let existing = tx
            .query_opt(
                "SELECT run_limit_id, \
                        max_open, \
                        CASE \
                            WHEN place_reuse_after IS NULL THEN NULL \
                            ELSE ROUND(EXTRACT(EPOCH FROM place_reuse_after) * 1000000)::bigint \
                        END AS place_reuse_after_us, \
                        when_full, \
                        key_field, \
                        scope, \
                        place_reuse_from \
                 FROM horsies.horsies_run_limits \
                 WHERE name = $1",
                &[&limit.name],
            )
            .await?;

        let run_limit_id = match existing {
            Some(row) => {
                let id: i32 = row.get(0);
                let live_max_open: i32 = row.get(1);
                let stored_reuse_us: Option<i64> = row.get(2);
                let stored_when_full: i16 = row.get(3);
                let stored_key_field: Option<String> = row.get(4);
                let stored_scope = RunLimitScope::from_i16(row.get(5))?;

                compare_run_limit_definition(
                    &limit.name,
                    &RunLimitDefinition {
                        reuse_micros: stored_reuse_us,
                        reuse_from_code: row.get(6),
                        when_full_code: stored_when_full,
                        key_field: stored_key_field,
                        scope: stored_scope,
                    },
                    &RunLimitDefinition::declared(limit, declared_reuse_us),
                )?;
                if live_max_open != limit.initial_max_open {
                    ids.findings
                        .push(RegistrationFinding::RunLimitLiveMaxOpenDiffersFromSeed {
                            limit_name: limit.name.clone(),
                            live_max_open,
                            seed_max_open: limit.initial_max_open,
                        });
                }
                id
            }
            None => {
                let new_id = next_int_id(tx, "horsies_run_limits", "run_limit_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_run_limits ( \
                         run_limit_id, max_open, initial_max_open, place_reuse_after, when_full, name, \
                         key_field, scope, place_reuse_from \
                     ) VALUES ( \
                         $1, $2, $2, \
                         CASE WHEN $3::bigint IS NULL THEN NULL \
                              ELSE ($3::bigint || ' microseconds')::interval \
                         END, \
                         $4, $5, $6, $7, $8 \
                     )",
                    &[
                        &new_id,
                        &limit.initial_max_open,
                        &declared_reuse_us,
                        &declared_when_full,
                        &limit.name,
                        &limit.key_field,
                        &limit.scope.as_i16(),
                        &declared_reuse_from,
                    ],
                )
                .await?;
                new_id
            }
        };
        ids.run_limits.insert(limit.name.clone(), run_limit_id);
    }
    Ok(())
}

/// Step 9 of a registration: writes the rows of `tasks` with the worker of `ids`
/// as their registrant. The queues and the run limits that they name are
/// registered, and `ids` holds their retention classes.
async fn write_tasks_in_tx(
    tx: &Transaction<'_>,
    tasks: &[&TaskDeclaration],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let worker_id = ids.worker_id;
    // 9. Task options, task names, attempt routes, and task published value names.
    for task in tasks {
        let options_id = ensure_task_options(tx, &task.options, &mut ids.task_options).await?;
        let queue_id = match task.queue_name() {
            Some(qname) => Some(lookup_queue_id(tx, qname, &ids.queues).await?),
            None => None,
        };
        let (run_limit_id, run_limit_scope) = match task.run_limit() {
            Some(binding) => {
                let limit_id =
                    lookup_run_limit_id(tx, &binding.limit_name, &ids.run_limits).await?;
                ensure_binding_scope_is_limit_scope(
                    tx,
                    &format!("task `{}`", task.name),
                    binding,
                    limit_id,
                )
                .await?;
                (Some(limit_id), Some(binding.scope.as_i16()))
            }
            None => (None, None),
        };
        let kind_code = task.kind().as_i16();
        let mode_code = task.execution_mode().map(ExecutionMode::to_db_code);
        let retention_class_id = match &task.placement {
            TaskPlacement::Queued { retention, .. } => Some(resolve_declared_retention_class(
                &format!("task `{}`", task.name),
                RetentionFamily::Task,
                *retention,
                &ids.retention_classes,
            )?),
            TaskPlacement::DatabaseStep => None,
        };

        let existing = tx
            .query_opt(
                "SELECT task_name_id, run_limit_id, run_limit_scope \
                 FROM horsies.horsies_task_names \
                 WHERE name = $1",
                &[&task.name],
            )
            .await?;

        let task_name_id = match existing {
            Some(row) => {
                let existing_id: i32 = row.get(0);
                let stored_limit_id: Option<i32> = row.get(1);
                let stored_scope_raw: Option<i16> = row.get(2);
                compare_task_run_limit(
                    &task.name,
                    TaskRunLimitBinding {
                        limit_id: stored_limit_id,
                        scope_code: stored_scope_raw,
                    },
                    TaskRunLimitBinding {
                        limit_id: run_limit_id,
                        scope_code: run_limit_scope,
                    },
                )?;
                tx.execute(
                    "UPDATE horsies.horsies_task_names \
                     SET options_id = $2, \
                         registered_by = $3, \
                         queue_id = $4, \
                         kind = $5, \
                         execution_mode = $6, \
                         retention_class_id = $7 \
                     WHERE task_name_id = $1",
                    &[
                        &existing_id,
                        &options_id,
                        &worker_id,
                        &queue_id,
                        &kind_code,
                        &mode_code,
                        &retention_class_id,
                    ],
                )
                .await?;
                existing_id
            }
            None => {
                let new_id = next_int_id(tx, "horsies_task_names", "task_name_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_task_names ( \
                         task_name_id, options_id, registered_by, run_limit_id, \
                         queue_id, kind, execution_mode, run_limit_scope, name, \
                         retention_class_id \
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                    &[
                        &new_id,
                        &options_id,
                        &worker_id,
                        &run_limit_id,
                        &queue_id,
                        &kind_code,
                        &mode_code,
                        &run_limit_scope,
                        &task.name,
                        &retention_class_id,
                    ],
                )
                .await?;
                new_id
            }
        };
        ids.task_names.insert(task.name.clone(), task_name_id);

        if let (Some(qid), Some(mode)) = (queue_id, task.execution_mode()) {
            let _ = ensure_attempt_route(tx, qid, mode, &mut ids.attempt_routes).await?;
            if mode != ExecutionMode::Isolated {
                let _ =
                    ensure_attempt_route(tx, qid, ExecutionMode::Isolated, &mut ids.attempt_routes)
                        .await?;
            }
        }

        for value_name in &task.published_value_names {
            let key = (task.name.clone(), value_name.clone());
            if ids.task_value_names.contains_key(&key) {
                continue;
            }
            let value_id = ensure_value_name(tx, 1, None, Some(task_name_id), value_name).await?;
            ids.task_value_names.insert(key, value_id);
        }
    }
    Ok(())
}

/// Steps 10 to 17 of a registration: the workflows with their signals and
/// versions, the code schedules, the cluster settings and the permit pools of
/// `req`. The rows of its tasks are written.
async fn write_workflows_and_schedules_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    writer: DeclarationWriter,
    codec: Option<&dyn ValueCodec>,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let worker_id = ids.worker_id;
    // 10. Workflows, signal names, and workflow published value names.
    for wf in &req.workflows {
        let form_code = wf.form.as_i16();
        let existing = tx
            .query_opt(
                "SELECT workflow_id, form FROM horsies.horsies_workflows WHERE name = $1",
                &[&wf.name],
            )
            .await?;
        let workflow_id = match existing {
            Some(row) => {
                let id: i32 = row.get(0);
                compare_workflow_form(&wf.name, WorkflowForm::from_i16(row.get(1))?, wf.form)?;
                id
            }
            None => {
                let new_id = next_int_id(tx, "horsies_workflows", "workflow_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_workflows (workflow_id, form, name) VALUES ($1, $2, $3)",
                    &[&new_id, &form_code, &wf.name],
                )
                .await?;
                new_id
            }
        };
        ids.workflows.insert(wf.name.clone(), workflow_id);

        match wf.form {
            WorkflowForm::DurableFunction => {
                let end_req_id = ensure_signal_name(
                    tx,
                    workflow_id,
                    RESERVED_END_REQUEST_SIGNAL,
                    END_REQUEST_BUFFER_LIMIT,
                    false,
                )
                .await?;
                ids.signal_names.insert(
                    (wf.name.clone(), RESERVED_END_REQUEST_SIGNAL.to_owned()),
                    end_req_id,
                );
            }
            WorkflowForm::Graph => {
                let reserved_present = tx
                    .query_opt(
                        "SELECT signal_name_id \
                         FROM horsies.horsies_signal_names \
                         WHERE workflow_id = $1 AND name = $2",
                        &[&workflow_id, &RESERVED_END_REQUEST_SIGNAL],
                    )
                    .await?;
                if reserved_present.is_some() {
                    return Err(RegistrationError::SignalOnGraphWorkflow {
                        workflow_name: wf.name.clone(),
                    });
                }
            }
        }

        for sig in &wf.signals {
            let sig_id =
                ensure_signal_name(tx, workflow_id, &sig.name, sig.buffer_limit, true).await?;
            ids.signal_names
                .insert((wf.name.clone(), sig.name.clone()), sig_id);
        }

        for value_name in &wf.published_value_names {
            let key = (wf.name.clone(), value_name.clone());
            if ids.workflow_value_names.contains_key(&key) {
                continue;
            }
            let value_id = ensure_value_name(tx, 2, Some(workflow_id), None, value_name).await?;
            ids.workflow_value_names.insert(key, value_id);
        }
    }

    // 11. Workflow versions Pass 1: resolve/insert version rows (new rows start with
    //     hook_target_ids = NULL so forward/mutual hook targets satisfy the FK).
    let mut version_states: Vec<RegisteredVersionPass1> =
        Vec::with_capacity(req.workflow_versions.len());
    for wv in &req.workflow_versions {
        let (workflow_id, workflow_form) = lookup_workflow_info(tx, &wv.workflow_name).await?;
        check_version_form(wv, workflow_form)?;
        let wake_up_queue_id = lookup_queue_id(tx, &wv.wake_up_queue, &ids.queues).await?;
        let (run_limit_id, run_limit_scope) = match &wv.run_limit {
            Some(binding) => {
                let limit_id =
                    lookup_run_limit_id(tx, &binding.limit_name, &ids.run_limits).await?;
                ensure_binding_scope_is_limit_scope(
                    tx,
                    &format!("workflow `{}` version {}", wv.workflow_name, wv.version),
                    binding,
                    limit_id,
                )
                .await?;
                (Some(limit_id), Some(binding.scope.as_i16()))
            }
            None => (None, None),
        };
        let mode_code = wv.execution_mode.to_db_code();
        let (run_deadline_kind, run_deadline_micros) = wv
            .run_deadline
            .stored()
            .map_err(|cause| RegistrationError::InvalidDeclaration(cause.to_string()))?;
        let signal_name_ids = version_signal_name_ids(tx, wv, workflow_id, workflow_form).await?;
        let retention_class_id = resolve_declared_retention_class(
            &format!("workflow `{}` version {}", wv.workflow_name, wv.version),
            RetentionFamily::Workflow,
            wv.retention,
            &ids.retention_classes,
        )?;

        let existing = tx
            .query_opt(
                "SELECT workflow_version_id, run_limit_id, wake_up_queue_id, \
                        wake_up_priority, execution_mode, run_limit_scope, hook_target_ids, \
                        run_deadline_kind, \
                        (EXTRACT(EPOCH FROM run_deadline_length) * 1000000)::int8, \
                        signal_name_ids \
                 FROM horsies.horsies_workflow_versions \
                 WHERE workflow_id = $1 AND version = $2",
                &[&workflow_id, &wv.version],
            )
            .await?;

        let state = match existing {
            Some(row) => {
                let workflow_version_id: i32 = row.get(0);
                let stored_limit_id: Option<i32> = row.get(1);
                let stored_queue_id: i16 = row.get(2);
                let stored_priority: i16 = row.get(3);
                let stored_mode: i16 = row.get(4);
                let stored_scope: Option<i16> = row.get(5);
                let stored_hooks: Option<Vec<i32>> = row.get(6);
                let stored_deadline: (i16, Option<i64>) = (row.get(7), row.get(8));
                let stored_signal_ids: Option<Vec<i32>> = row.get(9);

                compare_version_definition(
                    &wv.workflow_name,
                    wv.version,
                    &VersionDefinition {
                        wake_up_queue_id: stored_queue_id,
                        wake_up_priority: stored_priority,
                        execution_mode_code: stored_mode,
                        run_limit: TaskRunLimitBinding {
                            limit_id: stored_limit_id,
                            scope_code: stored_scope,
                        },
                        run_deadline: stored_deadline,
                        signal_name_ids: stored_signal_ids,
                    },
                    &VersionDefinition {
                        wake_up_queue_id,
                        wake_up_priority: wv.wake_up_priority,
                        execution_mode_code: mode_code,
                        run_limit: TaskRunLimitBinding {
                            limit_id: run_limit_id,
                            scope_code: run_limit_scope,
                        },
                        run_deadline: (run_deadline_kind, run_deadline_micros),
                        signal_name_ids: signal_name_ids.clone(),
                    },
                )?;
                tx.execute(
                    "UPDATE horsies.horsies_workflow_versions \
                     SET retention_class_id = $2 \
                     WHERE workflow_version_id = $1",
                    &[&workflow_version_id, &retention_class_id],
                )
                .await?;

                RegisteredVersionPass1 {
                    workflow_version_id,
                    wake_up_queue_id,
                    is_new: false,
                    existing_hook_target_ids: stored_hooks,
                }
            }
            None => {
                let new_id =
                    next_int_id(tx, "horsies_workflow_versions", "workflow_version_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_workflow_versions ( \
                         workflow_version_id, workflow_id, run_deadline_length, run_limit_id, \
                         wake_up_queue_id, wake_up_priority, version, execution_mode, \
                         run_limit_scope, run_deadline_kind, hook_target_ids, signal_name_ids, \
                         registered_at, retention_class_id \
                     ) VALUES ($1, $2, $9::int8 * interval '1 microsecond', $3, $4, $5, $6, $7, \
                               $8, $10, NULL, $11, horsies.horsies_now(), $12)",
                    &[
                        &new_id,
                        &workflow_id,
                        &run_limit_id,
                        &wake_up_queue_id,
                        &wv.wake_up_priority,
                        &wv.version,
                        &mode_code,
                        &run_limit_scope,
                        &run_deadline_micros,
                        &run_deadline_kind,
                        &signal_name_ids,
                        &retention_class_id,
                    ],
                )
                .await?;
                RegisteredVersionPass1 {
                    workflow_version_id: new_id,
                    wake_up_queue_id,
                    is_new: true,
                    existing_hook_target_ids: None,
                }
            }
        };

        ids.workflow_versions.insert(
            (wv.workflow_name.clone(), wv.version),
            state.workflow_version_id,
        );
        version_states.push(state);
    }

    // 12. Workflow versions Pass 2: write the hook targets (ascending key), then attach or
    //     verify hook_target_ids.
    ensure_hook_targets(
        tx,
        &req.workflow_versions,
        &ids.workflow_versions,
        &mut ids.hook_targets,
    )
    .await?;
    for (wv, state) in req.workflow_versions.iter().zip(version_states.iter()) {
        let mut resolved_hook_ids = Vec::with_capacity(wv.run_hooks.len());
        for hook in &wv.run_hooks {
            let Some(hook_id) = ids.hook_targets.get(hook).copied() else {
                panic!("run hook target {hook:?} was not written before its version");
            };
            resolved_hook_ids.push(hook_id);
        }
        let resolved_opt = if resolved_hook_ids.is_empty() {
            None
        } else {
            Some(resolved_hook_ids)
        };

        if state.is_new {
            if let Some(ref hook_ids) = resolved_opt {
                tx.execute(
                    "UPDATE horsies.horsies_workflow_versions \
                     SET hook_target_ids = $2 \
                     WHERE workflow_version_id = $1",
                    &[&state.workflow_version_id, hook_ids],
                )
                .await?;
            }
        } else {
            compare_version_hooks(
                &wv.workflow_name,
                wv.version,
                state.existing_hook_target_ids.as_deref(),
                resolved_opt.as_deref(),
            )?;
        }
    }

    // 13. Workflow versions Pass 3: wake-up routes + route priorities, wait edges,
    //     and worker-served version memberships.
    let mut served_version_ids = BTreeSet::new();
    for (wv, state) in req.workflow_versions.iter().zip(version_states.iter()) {
        let _ = ensure_wake_up_route(
            tx,
            state.wake_up_queue_id,
            state.workflow_version_id,
            wv.execution_mode,
            wv.wake_up_priority,
            &mut ids.wake_up_routes,
        )
        .await?;
        if wv.execution_mode != ExecutionMode::Isolated {
            let _ = ensure_wake_up_route(
                tx,
                state.wake_up_queue_id,
                state.workflow_version_id,
                ExecutionMode::Isolated,
                wv.wake_up_priority,
                &mut ids.wake_up_routes,
            )
            .await?;
        }

        // Resolve declared wait edges (deduplicated, ordered by primary key).
        let mut declared_edges: BTreeSet<(i16, i16, i32)> = BTreeSet::new();
        for edge in wv.wait_edges() {
            let target_id = match &edge.target {
                WaitTarget::Task(name) => lookup_task_info(tx, name).await?.0,
                WaitTarget::Workflow(name) => lookup_workflow_info(tx, name).await?.0,
            };
            declared_edges.insert((
                edge.edge_kind.as_i16(),
                edge.target.target_kind(),
                target_id,
            ));
        }

        if state.is_new {
            for &(edge_kind, target_kind, target_id) in &declared_edges {
                let lowest_target_version: Option<i16> = if edge_kind == 1 && target_kind == 2 {
                    let max_ver: i16 = tx
                        .query_one(
                            "SELECT COALESCE(MAX(version), 1::smallint) \
                             FROM horsies.horsies_workflow_versions \
                             WHERE workflow_id = $1",
                            &[&target_id],
                        )
                        .await?
                        .get(0);
                    Some(max_ver)
                } else {
                    None
                };
                tx.execute(
                    "INSERT INTO horsies.horsies_workflow_version_waits ( \
                         workflow_version_id, target_id, edge_kind, target_kind, \
                         lowest_target_version \
                     ) VALUES ($1, $2, $3, $4, $5)",
                    &[
                        &state.workflow_version_id,
                        &target_id,
                        &edge_kind,
                        &target_kind,
                        &lowest_target_version,
                    ],
                )
                .await?;
            }
        } else {
            let rows = tx
                .query(
                    READ_VERSION_WAIT_EDGES_SQL,
                    &[&vec![state.workflow_version_id]],
                )
                .await?;
            let stored_edges = rows
                .iter()
                .map(|row| {
                    stored_wait_edge(
                        row.try_get("edge_kind")?,
                        row.try_get("target_kind")?,
                        row.try_get("target")?,
                    )
                })
                .collect::<Result<BTreeSet<WaitEdgeSpec>, RegistrationError>>()?;
            compare_version_wait_edges(
                &wv.workflow_name,
                wv.version,
                &stored_edges,
                &wv.wait_edges().into_iter().collect(),
            )?;
        }

        served_version_ids.insert(state.workflow_version_id);
    }

    for workflow_version_id in served_version_ids {
        tx.execute(
            "INSERT INTO horsies.horsies_worker_workflow_versions (workflow_version_id, worker_id) \
             VALUES ($1, $2) \
             ON CONFLICT (workflow_version_id, worker_id) DO NOTHING",
            &[&workflow_version_id, &worker_id],
        )
        .await?;
    }

    // 14. Verify run-limit wait acyclicity across the versions that a worker serves.
    let cycle: Option<String> = tx
        .query_one("SELECT horsies.horsies_limit_wait_cycle()", &[])
        .await?
        .get(0);
    if let Some(cycle) = cycle {
        return Err(RegistrationError::RunLimitWaitCycle { cycle });
    }

    // 15. Code-owned schedules: upsert the declared set, delete the definitions of the schedules of
    //     this set that it lists no more, while preserving their horsies_schedule_names and
    //     horsies_schedule_state rows. The schedules of another set are never written.
    let (set_name, listed_schedules) = match &req.code_schedules {
        CodeSchedules::NoSet => (None, [].as_slice()),
        CodeSchedules::Set(set) => (Some(set.name.as_str()), set.schedules.as_slice()),
    };
    let db_now: Option<DateTime<Utc>> = match listed_schedules.is_empty() {
        true => None,
        // The time of this read, after the lock waits of the transaction: no first fire time is
        // from before their end.
        false => Some(
            tx.query_one("SELECT horsies.horsies_clock_timestamp()", &[])
                .await?
                .get(0),
        ),
    };
    let mut listed_schedule_ids: Vec<i32> = Vec::with_capacity(listed_schedules.len());
    for sched in listed_schedules {
        let retention_class_id =
            ensure_retention_class(tx, sched.retention_class(), &mut ids.retention_classes).await?;

        let existing_name = tx
            .query_opt(
                "SELECT schedule_name_id FROM horsies.horsies_schedule_names WHERE name = $1",
                &[&sched.name],
            )
            .await?;
        let schedule_name_id = match existing_name {
            Some(row) => row.get(0),
            None => {
                let new_id = next_int_id(tx, "horsies_schedule_names", "schedule_name_id").await?;
                tx.execute(
                    "INSERT INTO horsies.horsies_schedule_names (schedule_name_id, name) VALUES ($1, $2)",
                    &[&new_id, &sched.name],
                )
                .await?;
                new_id
            }
        };

        let stored_definition = tx
            .query_opt(
                "SELECT owner, schedule_set FROM horsies.horsies_schedule_definitions \
                 WHERE schedule_name_id = $1",
                &[&schedule_name_id],
            )
            .await?;
        if let (Some(owner_row), Some(set_name)) = (&stored_definition, set_name) {
            let owner = ScheduleOwner::of_stored(owner_row.get(0), owner_row.get(1))?;
            refuse_schedule_name_of_another_owner(&sched.name, set_name, &owner)?;
        }

        let (
            ScheduleTargetColumns {
                target_kind,
                task_name_id,
                workflow_id,
                workflow_version,
                priority,
                deadline_after_us,
            },
            schedule_target,
        ) = match &sched.target {
            ScheduleTargetSpec::Task {
                task_name,
                priority,
                deadline_after,
                ..
            } => {
                let (tid, tkind) = lookup_task_info(tx, task_name).await?;
                if tkind != TaskKind::Queued {
                    return Err(RegistrationError::RefusedByCheckRule {
                        rule: CheckProblemCode::ScheduleTargetNotQueuedTask,
                        detail: format!(
                            "schedule `{}` task target `{task_name}` must be a queued task",
                            sched.name
                        ),
                    });
                }
                let (deadline_us, deadline_spec) = match deadline_after {
                    Some(d) => {
                        let us = duration_to_micros("schedule deadline_after", *d)?;
                        let spec = ScheduleDeadline::new(*d).map_err(|err| {
                            RegistrationError::InvalidDeclaration(format!(
                                "schedule `{}` invalid deadline_after: {err}",
                                sched.name
                            ))
                        })?;
                        (Some(us), Some(spec))
                    }
                    None => (None, None),
                };
                (
                    ScheduleTargetColumns {
                        target_kind: 1,
                        task_name_id: Some(tid),
                        workflow_id: None,
                        workflow_version: None,
                        priority: *priority,
                        deadline_after_us: deadline_us,
                    },
                    ScheduleTarget::Task {
                        task_name: task_name.clone(),
                        priority: *priority,
                        deadline_after: deadline_spec,
                    },
                )
            }
            ScheduleTargetSpec::Workflow {
                workflow_name,
                version,
                ..
            } => {
                let (wid, _) = lookup_workflow_info(tx, workflow_name).await?;
                (
                    ScheduleTargetColumns {
                        target_kind: 2,
                        task_name_id: None,
                        workflow_id: Some(wid),
                        workflow_version: Some(*version),
                        priority: None,
                        deadline_after_us: None,
                    },
                    ScheduleTarget::Workflow {
                        workflow_name: workflow_name.clone(),
                        version: *version,
                    },
                )
            }
        };

        let prepared = prepare_schedule_definition(
            &sched.name,
            &sched.pattern,
            &sched.time_zone,
            &schedule_target,
            &sched.input,
            retention_class_id,
            sched.catch_up,
            codec,
        )
        .map_err(|err| {
            RegistrationError::InvalidDeclaration(format!("schedule `{}`: {err}", sched.name))
        })?;

        let now = db_now.expect("code_schedules is non-empty when db_now is read");
        let next_fire_at = initial_next_fire_at(&prepared.pattern, now, &prepared.timezone)
            .map_err(|err| {
                RegistrationError::InvalidDeclaration(format!(
                    "schedule `{}` invalid time_zone `{}`: {err}",
                    sched.name, sched.time_zone
                ))
            })?
            .ok_or_else(|| {
                RegistrationError::InvalidDeclaration(format!(
                    "schedule `{}` has no computable next fire time",
                    sched.name
                ))
            })?;

        tx.execute(
            "INSERT INTO horsies.horsies_schedule_definitions ( \
                 schedule_name_id, command_id, request_digest, created_at, deadline_after, \
                 task_name_id, workflow_id, workflow_version, catch_up, priority, \
                 retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set \
             ) VALUES ( \
                 $1, NULL, $2, horsies.horsies_now(), \
                 CASE WHEN $3::bigint IS NULL THEN NULL \
                      ELSE ($3::bigint || ' microseconds')::interval \
                 END, \
                 $4, $5, $6, $7, $8, $9, \
                 1, $10, $11, $12, $13, $14 \
             ) \
             ON CONFLICT (schedule_name_id) DO UPDATE SET \
                 request_digest = EXCLUDED.request_digest, \
                 deadline_after = EXCLUDED.deadline_after, \
                 task_name_id = EXCLUDED.task_name_id, \
                 workflow_id = EXCLUDED.workflow_id, \
                 workflow_version = EXCLUDED.workflow_version, \
                 catch_up = EXCLUDED.catch_up, \
                 priority = EXCLUDED.priority, \
                 retention_class_id = EXCLUDED.retention_class_id, \
                 target_kind = EXCLUDED.target_kind, \
                 input = EXCLUDED.input, \
                 pattern = EXCLUDED.pattern, \
                 time_zone = EXCLUDED.time_zone \
             WHERE horsies_schedule_definitions.schedule_set = EXCLUDED.schedule_set",
            &[
                &schedule_name_id,
                &prepared.request_digest,
                &deadline_after_us,
                &task_name_id,
                &workflow_id,
                &workflow_version,
                &sched.catch_up,
                &priority,
                &retention_class_id,
                &target_kind,
                &prepared.encoded_input,
                &prepared.pattern_text,
                &prepared.timezone,
                &set_name,
            ],
        )
        .await?;

        let config_hash_slice: &[u8] = &prepared.config_hash;
        let existing_state = tx
            .query_opt(
                "SELECT config_hash FROM horsies.horsies_schedule_state WHERE schedule_name_id = $1",
                &[&schedule_name_id],
            )
            .await?;
        match existing_state {
            None => {
                tx.execute(
                    "INSERT INTO horsies.horsies_schedule_state ( \
                         schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at, \
                         last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, \
                         firing_state, config_hash, updated_at, fire_deferred \
                     ) VALUES ( \
                         $1, $2, NULL, NULL, NULL, \
                         NULL, NULL, 0, 0, \
                         1, $3, horsies.horsies_now(), false \
                     )",
                    &[&schedule_name_id, &next_fire_at, &config_hash_slice],
                )
                .await?;
            }
            Some(row) => {
                let stored_hash: Vec<u8> = row.get(0);
                let comes_back_at_a_start = match (writer, &stored_definition) {
                    (DeclarationWriter::StartingWorker, None) => true,
                    (DeclarationWriter::StartingWorker, Some(_))
                    | (DeclarationWriter::LiveWorker, None | Some(_)) => false,
                };
                if comes_back_at_a_start || stored_hash.as_slice() != config_hash_slice {
                    tx.execute(
                        "UPDATE horsies.horsies_schedule_state \
                         SET next_fire_at = $2, config_hash = $3, updated_at = horsies.horsies_now(), \
                             fire_deferred = false \
                         WHERE schedule_name_id = $1",
                        &[&schedule_name_id, &next_fire_at, &config_hash_slice],
                    )
                    .await?;
                }
            }
        }

        ids.schedule_names
            .insert(sched.name.clone(), schedule_name_id);
        listed_schedule_ids.push(schedule_name_id);
    }

    if let Some(set_name) = set_name {
        tx.execute(
            "DELETE FROM horsies.horsies_schedule_definitions AS d \
             WHERE d.schedule_set = $2 \
               AND d.schedule_name_id <> ALL($1::int4[])",
            &[&listed_schedule_ids, &set_name],
        )
        .await?;
    }

    // 16. Singleton cluster settings (newest registration wins).
    tx.execute(
        "INSERT INTO horsies.horsies_cluster_settings ( \
             registered_at, stored_value_limit, registered_by, cluster_cap, \
             worker_snapshot_days, incident_record_days, request_record_days, batches_at_once \
         ) VALUES ( \
             horsies.horsies_now(), $1, $2, $3, $4, $5, $6, $7 \
         ) \
         ON CONFLICT ((true)) DO UPDATE SET \
             registered_at = EXCLUDED.registered_at, \
             stored_value_limit = EXCLUDED.stored_value_limit, \
             registered_by = EXCLUDED.registered_by, \
             cluster_cap = EXCLUDED.cluster_cap, \
             worker_snapshot_days = EXCLUDED.worker_snapshot_days, \
             incident_record_days = EXCLUDED.incident_record_days, \
             request_record_days = EXCLUDED.request_record_days, \
             batches_at_once = EXCLUDED.batches_at_once",
        &[
            &req.cluster_settings.stored_value_limit,
            &worker_id,
            &req.cluster_settings.cluster_cap_limit(),
            &req.cluster_settings.worker_snapshot_days,
            &req.cluster_settings.incident_record_days,
            &req.cluster_settings.request_record_days,
            &req.cluster_settings.batches_at_once,
        ],
    )
    .await?;

    // 17. The permit pools of the queues and of the cluster, last: the claims and the ends of a
    //     changed pool wait for the commit, and a new pool counts the entries that run now.
    register_permit_pools(tx, req, ids).await
}

/// Writes the permit pools of the declared queues and of the cluster, and
/// keeps their ids in `ids`.
async fn register_permit_pools(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let mut declared =
        BTreeMap::from([(PoolOwner::Cluster, cluster_cap_of(&req.cluster_settings)?)]);
    for queue in &req.queues {
        let queue_id = lookup_queue_id(tx, &queue.name, &ids.queues).await?;
        let cap = DeclaredCap::of(queue.permit_limit, queue.stripe_count)?;
        let _none = declared.insert(PoolOwner::Queue { queue_id }, cap);
    }
    let pool_ids = settle_permit_pools(tx, &declared).await?;
    ids.cluster_permit_pool = pool_ids.get(&PoolOwner::Cluster).copied();
    for (name, &queue_id) in &ids.queues {
        if let Some(&pool_id) = pool_ids.get(&PoolOwner::Queue { queue_id }) {
            let _none = ids.queue_permit_pools.insert(name.clone(), pool_id);
        }
    }
    Ok(())
}

/// The declared cap of the cluster.
fn cluster_cap_of(settings: &ClusterSettingsDeclaration) -> Result<DeclaredCap, RegistrationError> {
    DeclaredCap::of(
        settings.cluster_cap.map(|cap| cap.limit),
        settings.cluster_cap.and_then(|cap| cap.stripes),
    )
}

fn resolve_declared_retention_class(
    owner: &str,
    family: RetentionFamily,
    retention: Option<RetentionKind>,
    registered: &HashMap<RetentionClassDeclaration, i16>,
) -> Result<i16, RegistrationError> {
    let Some(kind) = retention else {
        return Err(RegistrationError::RetentionClassNotRegistered {
            owner: owner.to_owned(),
            detail: "no retention class declared".to_owned(),
        });
    };
    let declaration = RetentionClassDeclaration { family, kind };
    registered.get(&declaration).copied().ok_or_else(|| {
        RegistrationError::RetentionClassNotRegistered {
            owner: owner.to_owned(),
            detail: format!("{kind:?} is not in the worker's retention classes"),
        }
    })
}
