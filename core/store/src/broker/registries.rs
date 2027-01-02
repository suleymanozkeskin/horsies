//! Registry declarations and atomic worker registration against the PostgreSQL
//! registry tables. The [`refresh`] of a live worker writes its declaration
//! again when the worker that wrote the registry last is gone.
//!
//! Registration runs in a single transaction that acquires the exclusive
//! registry order advisory lock (`pg_advisory_xact_lock(1213354829, 0)`) first
//! and alone, locks affected `perennial_schedule_state` rows in ascending
//! schedule-name order before any other write, persists all declared registry
//! entities, verifies run-limit wait acyclicity via `perennial_limit_wait_cycle()`,
//! synchronizes code-owned schedules, and writes `perennial_cluster_settings`.
//! Any conflict or cycle refusal rolls back the entire transaction so no partial
//! registry state becomes visible.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, IsolationLevel, Transaction};
use uuid::Uuid;

use crate::workflow_engine::hooks::target_ids::{
    HookTargetKey, COUNT_HOOK_TARGETS_SQL, HOOK_TARGET_ROWS_MAXIMUM, INSERT_HOOK_TARGET_SQL,
    READ_TASK_HOOK_TARGET_SQL, READ_WORKFLOW_HOOK_TARGET_SQL,
};
use code_schedules::{lock_code_schedules_in_tx, write_code_schedules_in_tx};
use conflicts::{
    compare_run_limit_definition, compare_task_run_limit, compare_version_definition,
    compare_version_hooks, compare_version_wait_edges, compare_workflow_form,
    refuse_hook_target_rows_above_maximum, RunLimitDefinition, TaskRunLimitBinding,
    VersionDefinition,
};
use perennial_core_db::db::{
    error_scope, ErrorScope, RefusalCause, StatementFailure, UnknownOutcomeCause,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_model::core::schedule_times::{canonical_pattern_text, parse_timezone};
use perennial_core_model::core::value_codec::ValueCodec;
use permit_pools::{change_stored_pools, make_new_pools, DeclaredCap, PoolOwner, PoolsToChange};
use worker_configuration::ConfigurationColumns;
pub use worker_configuration::{
    ChildrenConfiguration, ModeConfiguration, StartedConfiguration, TurnConfiguration,
    TurnsConfiguration, WorkerConfiguration,
};

use perennial_core_model::core::declarations::wait_edges_of;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_model::core::declarations::{test_durable_body, TEST_DURABLE_SEGMENT_STEPS};
/// The declarations that a registration reads.
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, CodeScheduleDeclaration, CodeSchedules,
    EndHookDeadline, HookTargetSpec, PlaceReuse, PlaceReuseStart, QueueDeclaration,
    RetentionClassDeclaration, RetentionClassId, RetentionFamily, RetentionKind,
    RetentionPeriodOutOfRange, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, ScheduleSetDeclaration, ScheduleTargetSpec, SignalDeclaration,
    StoredDeadlineError, SuspectedTasks, TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
    UnknownStoredCode, WaitEdgeSpec, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration, BATCHES_AT_ONCE_MAXIMUM,
    DEADLINE_LENGTH_MAXIMUM, FIRST_ID_OF_LONG_PERIODS, MAX_CLUSTER_WINDOW_DAYS, MAX_PRIORITY,
    MAX_SIGNAL_BUFFER_LIMIT, MIN_PRIORITY, RESERVED_END_REQUEST_SIGNAL, RETENTION_PERIOD_MAXIMUM,
    RUN_LIMIT_MAXIMUM, STORED_VALUE_MIN_BYTES,
};

mod batched_rows;
pub mod code_schedules;
pub mod conflicts;
pub mod permit_pools;
pub mod refresh;
mod worker_configuration;

#[cfg(test)]
pub(crate) mod tests;

/// Advisory lock namespace key 1 for the exclusive registry order lock
/// (`0x4852534D`).
pub const REGISTRY_ORDER_LOCK_KEY1: i32 = 1_213_354_829;

/// Advisory lock namespace key 2 for the exclusive registry order lock.
pub const REGISTRY_ORDER_LOCK_KEY2: i32 = 0;

/// Fixed `buffer_limit` for [`RESERVED_END_REQUEST_SIGNAL`].
pub const END_REQUEST_BUFFER_LIMIT: i32 = 1;

/// Maximum number of entries allowed in each workflow definition role list
/// (`step_definitions`, `observed_definitions`, `sent_definitions`).
pub const WORKFLOW_DEFINITION_LIST_MAXIMUM: usize = 1_000;

/// Maximum number of run hooks on a single workflow version.
pub const HOOKS_PER_SUBJECT_MAXIMUM: usize = 8;

/// Upper bound on `perennial_cluster_settings.stored_value_limit` and schedule inputs (255 MiB).
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;

/// Maximum number of counter stripes in one queue or cluster permit pool.
pub const MAX_PERMIT_STRIPES: i16 = 64;

use perennial_core_model::core::defaults::QUEUE_NAME_MAX_BYTES;

/// Maximum UTF-8 byte length of general registry names: the bound of a
/// definition name.
pub const REGISTRY_NAME_MAX_BYTES: usize =
    perennial_core_model::core::defaults::DEFINITION_NAME_MAX_BYTES;

/// Period of the registry refresh of a serving worker ([`refresh`],
/// `worker::from_manifest::registry_refresh`).
pub const REGISTRY_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Domain enums matching baseline schema codes
// ---------------------------------------------------------------------------

/// The execution mode declared on tasks, workflow versions and claim routes
/// (`execution_mode`): the one execution mode type of the core.
use perennial_core_model::core::task::ExecutionMode;

/// The execution mode of a stored `execution_mode` code of a registry row.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a code outside
/// the three modes. Pure.
pub fn stored_execution_mode(code: i16) -> Result<ExecutionMode, RegistrationError> {
    ExecutionMode::from_db_code(code).ok_or(RegistrationError::StoredCodeUnexpected {
        column: "execution_mode",
        code,
    })
}

/// Queue permit cap mode (`perennial_queues.permit_cap_kind`).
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

/// Owner kind of a permit pool (`perennial_queue_permit_pools.kind`).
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

/// The death span that the workers of the tests register: longer than the
/// passes of a test take, unless the test moves the clock of its reaper.
#[cfg(any(test, feature = "test-support"))]
pub const TEST_DEATH_SPAN: Duration = Duration::from_secs(30);

/// The settle span of a worker that a test registers.
#[cfg(any(test, feature = "test-support"))]
pub const TEST_SETTLE_SPAN: Duration = Duration::from_secs(20);

/// The claim lease that the workers of the tests register: the default of a worker.
#[cfg(any(test, feature = "test-support"))]
pub const TEST_CLAIM_LEASE: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------------------
// Registration input
// ---------------------------------------------------------------------------

/// Process identity for the worker row inserted into `perennial_workers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerIdentity {
    pub pid: i32,
    pub hostname: String,
    pub process_name: String,
    pub capabilities: Vec<u8>,
    /// How long the beat count of this worker may stand still before another
    /// worker declares it dead
    /// ([`WorkerLivenessTiming::death_span`](perennial_core_worker::worker::liveness::WorkerLivenessTiming::death_span)).
    pub death_span: Duration,
    /// How long after the declaration of its death the begun work of this worker
    /// stays with it
    /// ([`WorkerLivenessTiming::settle_span`](perennial_core_worker::worker::liveness::WorkerLivenessTiming::settle_span)).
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
    /// Live `perennial_run_limits.max_open` differs from the code's `initial_max_open`
    /// seed (expected after an operator `set_max_open` command).
    RunLimitLiveMaxOpenDiffersFromSeed {
        limit_name: String,
        live_max_open: i32,
        seed_max_open: i32,
    },
}

/// One registration of a worker process. The number alone does not name it: a failover can
/// lose a registration, and the new primary then gives its number to another process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerRegistration {
    pub worker_id: i32,
    /// `perennial_workers.booted_at`: when the worker registered.
    pub booted_at: DateTime<Utc>,
}

/// What a registration gives the process that registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredWorker {
    pub booted_at: DateTime<Utc>,
    pub ids: RegisteredIds,
}

impl RegisteredWorker {
    /// The registration that the process has now. Pure.
    pub const fn registration(&self) -> WorkerRegistration {
        WorkerRegistration {
            worker_id: self.ids.worker_id,
            booted_at: self.booted_at,
        }
    }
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

    /// The stored form of a schedule input is above the stored value limit that the
    /// definitions declare. The check of the client refuses it first when the app has no
    /// value codec: only the registration knows the bytes that a codec gives.
    #[error(
        "the stored input of code schedule `{name}` is {actual_bytes} bytes, above the stored \
         value limit of {limit_bytes} bytes"
    )]
    ScheduleInputOverLimit {
        name: String,
        actual_bytes: usize,
        limit_bytes: usize,
    },

    #[error("worker prefetch buffer cannot be enabled while a cluster cap is configured")]
    ClusterCapWithPrefetch,

    #[error("invalid registration declaration: {0}")]
    InvalidDeclaration(String),

    /// A refresh by a worker that has no `perennial_workers` row.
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
    #[error("the check rule {} refuses this declaration first: {detail}", perennial_core_model::catalog::CodeEnum::wire_value(.rule))]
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

impl From<UnknownStoredCode> for RegistrationError {
    fn from(unknown: UnknownStoredCode) -> Self {
        let UnknownStoredCode { column, code } = unknown;
        Self::StoredCodeUnexpected { column, code }
    }
}

impl From<RetentionPeriodOutOfRange> for RegistrationError {
    fn from(refused: RetentionPeriodOutOfRange) -> Self {
        Self::InvalidDeclaration(refused.to_string())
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
    Ok(register_worker_with_codec(client, req, None).await?.ids)
}

/// Atomically registers a worker and all of its declared registries in a single
/// transaction, encoding code schedule inputs with `codec` when present.
pub async fn register_worker_with_codec(
    client: &mut Client,
    req: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegisteredWorker, RegistrationError> {
    validate_registration_request(req)?;

    // After its wait for the registry lock the registration reads what the writer before it
    // committed, so each statement needs a snapshot of its own.
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    match register_worker_in_tx(&tx, req, codec).await {
        Ok(registered) => {
            tx.commit().await?;
            Ok(registered)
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
    let limit_bytes = settings.stored_value_limit.bytes();
    if !(STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM as i64).contains(&limit_bytes) {
        return Err(RegistrationError::InvalidDeclaration(format!(
            "stored_value_limit {limit_bytes} out of range \
             {STORED_VALUE_MIN_BYTES}..={STORED_VALUE_MAXIMUM}"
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
        if let Err(refusal) = perennial_core_model::core::task::error::ErrorCodeText::parse(code) {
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
            perennial_core_model::core::schedule_times::SCHEDULE_TIMEZONE_MAX_BYTES,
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
                    let _ = duration_to_micros("schedule start_within", *d)?;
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
    let lock_ns = perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;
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
             FROM perennial.perennial_migrations",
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
    let sql = format!("SELECT COALESCE(MAX({column})::integer, 0) + 1 FROM perennial.{table}");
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
    let sql = format!("SELECT COALESCE(MAX({column})::bigint, 0) + 1 FROM perennial.{table}");
    let next: i64 = tx.query_one(&sql, &[]).await?.get(0);
    i32::try_from(next).map_err(|_| RegistrationError::RegistryIdRangeExhausted {
        table: table.to_owned(),
        column: column.to_owned(),
        next,
    })
}

/// The next free id of the retention classes with a long period.
///
/// Errors: [`RegistrationError::RegistryIdRangeExhausted`] when none is left;
/// [`RegistrationError::Statement`].
async fn next_id_of_long_periods(tx: &Transaction<'_>) -> Result<i16, RegistrationError> {
    let (table, column) = ("perennial_retention_classes", "retention_class_id");
    let next = next_smallint_id(tx, table, column).await?;
    Ok(next.max(FIRST_ID_OF_LONG_PERIODS))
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
                 FROM perennial.perennial_retention_classes \
                 WHERE family = $1 AND kind = 1 AND period_days = $2",
                &[&family, &days],
            )
            .await?
        }
        RetentionKind::Forever => {
            tx.query_opt(
                "SELECT retention_class_id \
                 FROM perennial.perennial_retention_classes \
                 WHERE family = $1 AND kind = 2",
                &[&family],
            )
            .await?
        }
    };
    let id = match existing {
        Some(row) => row.get(0),
        None => {
            let new_id = match decl.id_of_a_new_class()? {
                RetentionClassId::OfTheClass(id) => id,
                RetentionClassId::NextOfLongPeriods => next_id_of_long_periods(tx).await?,
            };
            let kind_code = decl.kind.code();
            let period_days = decl.kind.period_days();
            let leaf_days = decl.kind.leaf_days()?;
            tx.execute(
                "INSERT INTO perennial.perennial_retention_classes \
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
#[cfg(any(test, feature = "test-support"))]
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
            "SELECT queue_id FROM perennial.perennial_queues WHERE name = $1",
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
            "SELECT run_limit_id FROM perennial.perennial_run_limits WHERE name = $1",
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

/// With [`SuspectedTasks::KeepShared`], locks every row of the task names in the order of
/// their ids, before the first write of one of them. An incident and the end of an attempt
/// lock these rows in the same order and read the setting after it, so none of them puts a
/// task on test beside this registration or after it. Nothing with
/// [`SuspectedTasks::TestAlone`]: that registration locks the rows of its own tasks.
async fn lock_task_names_of_suspicions(
    tx: &Transaction<'_>,
    suspected_tasks: SuspectedTasks,
) -> Result<(), RegistrationError> {
    match suspected_tasks {
        SuspectedTasks::TestAlone => Ok(()),
        SuspectedTasks::KeepShared => {
            let _locked = tx
                .execute(
                    "SELECT 1 FROM perennial.perennial_task_names \
                     ORDER BY task_name_id FOR NO KEY UPDATE",
                    &[],
                )
                .await?;
            Ok(())
        }
    }
}

/// With [`SuspectedTasks::KeepShared`], the tasks on test and the tasks that the
/// engine found share a process again. A task that an operator set alone stays.
/// Nothing with [`SuspectedTasks::TestAlone`]. The caller holds the rows
/// ([`lock_task_names_of_suspicions`]).
async fn forget_suspicions(
    tx: &Transaction<'_>,
    suspected_tasks: SuspectedTasks,
) -> Result<(), RegistrationError> {
    match suspected_tasks {
        SuspectedTasks::TestAlone => Ok(()),
        SuspectedTasks::KeepShared => {
            let _forgotten = tx
                .execute(
                    "UPDATE perennial.perennial_task_names \
                     SET placement = 1, tests_owed = 0, incident_streak = 0, \
                         runs_without_crash = 0, found_by = NULL, \
                         found_in_task_run_id = NULL, placed_at = NULL \
                     WHERE placement IN (2, 3) OR (placement = 1 AND incident_streak > 0)",
                    &[],
                )
                .await?;
            Ok(())
        }
    }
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
            "SELECT scope FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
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
            "SELECT task_name_id, kind FROM perennial.perennial_task_names WHERE name = $1",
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
            "SELECT workflow_id, form FROM perennial.perennial_workflows WHERE name = $1",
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
             FROM perennial.perennial_workflow_versions AS wv \
             JOIN perennial.perennial_workflows AS w ON w.workflow_id = wv.workflow_id \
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
            "SELECT signal_name_id, name FROM perennial.perennial_signal_names \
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

/// The registry row of one signal name of the workflow `workflow_id`: read,
/// inserted when it is absent, and brought to `signal` when it differs.
async fn ensure_signal_name(
    tx: &Transaction<'_>,
    workflow_id: i32,
    signal: &SignalDeclaration,
) -> Result<i32, RegistrationError> {
    let rule = signal.match_key_rule.stored_code();
    let existing = tx
        .query_opt(
            "SELECT signal_name_id, buffer_limit, match_key_rule \
             FROM perennial.perennial_signal_names \
             WHERE workflow_id = $1 AND name = $2",
            &[&workflow_id, &signal.name],
        )
        .await?;
    match existing {
        Some(row) => {
            let id: i32 = row.get(0);
            let stored: (i32, i16) = (row.get(1), row.get(2));
            if stored != (signal.buffer_limit, rule) {
                tx.execute(
                    "UPDATE perennial.perennial_signal_names SET buffer_limit = $2, match_key_rule = $3 \
                     WHERE signal_name_id = $1",
                    &[&id, &signal.buffer_limit, &rule],
                )
                .await?;
            }
            Ok(id)
        }
        None => {
            let new_id = next_int_id(tx, "perennial_signal_names", "signal_name_id").await?;
            tx.execute(
                "INSERT INTO perennial.perennial_signal_names \
                 (signal_name_id, workflow_id, buffer_limit, match_key_rule, name) \
                 VALUES ($1, $2, $3, $4, $5)",
                &[
                    &new_id,
                    &workflow_id,
                    &signal.buffer_limit,
                    &rule,
                    &signal.name,
                ],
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
                 FROM perennial.perennial_value_names \
                 WHERE owner_kind = 1 AND workflow_id IS NULL AND task_name_id = $1 AND name = $2",
                &[&task_name_id, &name],
            )
            .await?
        }
        2 => {
            tx.query_opt(
                "SELECT value_name_id \
                 FROM perennial.perennial_value_names \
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
            let new_id = next_int_id(tx, "perennial_value_names", "value_name_id").await?;
            tx.execute(
                "INSERT INTO perennial.perennial_value_names \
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

/// What a write of a declaration does with its code schedules.
#[derive(Clone, Copy)]
enum SchedulesOfDeclaration<'a> {
    /// A starting worker writes them with the rest: a refused schedule refuses
    /// the start.
    WithTheRest { codec: Option<&'a dyn ValueCodec> },
    /// A refresh writes them in a transaction of their own: a refused schedule
    /// stops nothing else.
    LeftOut,
}

async fn register_worker_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegisteredWorker, RegistrationError> {
    lock_registry_in_tx(tx).await?;
    lock_code_schedules_in_tx(tx, &req.code_schedules).await?;
    seed_registry_singletons_in_tx(tx).await?;
    let WorkerRegistration {
        worker_id,
        booted_at,
    } = insert_worker_row_in_tx(tx, &req.worker).await?;
    let schedules = SchedulesOfDeclaration::WithTheRest { codec };
    let mut ids = write_declaration_in_tx(tx, req, worker_id, schedules).await?;
    read_attempt_routes_of_queues_in_tx(tx, &mut ids).await?;
    Ok(RegisteredWorker { booted_at, ids })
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
        .query(ATTEMPT_ROUTES_OF_QUEUES_SQL, &[&queue_ids])
        .await?;
    keep_attempt_routes(&routes, ids)
}

/// Every attempt route of the queues `$1`.
const ATTEMPT_ROUTES_OF_QUEUES_SQL: &str = "SELECT queue_id, execution_mode, route_id \
     FROM perennial.perennial_claim_routes \
     WHERE kind = 1 AND queue_id = ANY($1::smallint[])";

/// Keeps the rows of [`ATTEMPT_ROUTES_OF_QUEUES_SQL`] in `ids`.
///
/// Errors: [`RegistrationError::StoredCodeUnexpected`] for a stored mode that is
/// no mode.
fn keep_attempt_routes(
    routes: &[tokio_postgres::Row],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    for route in routes {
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
    //    registry order lock) and re-check perennial_migrations so no older
    //    worker can register while a breaking migration runs or after it
    //    commits. Worker beats never take this lock.
    let schema_version: i64 = crate::broker::migrations::expected_schema_version();
    acquire_schema_registration_lock_shared(tx).await?;
    check_schema_compatible_under_lock(tx, schema_version).await?;

    // 1. Acquire the exclusive registry order lock first and alone.
    acquire_registry_order_lock(tx).await
}

/// Writes the bookkeeping rows of the database that the first registration
/// makes.
async fn seed_registry_singletons_in_tx(tx: &Transaction<'_>) -> Result<(), RegistrationError> {
    // 3. Seed singleton bookkeeping rows once on first registration.
    tx.execute(
        "INSERT INTO perennial.perennial_sweep_marks (deleted_below, record_kind) \
         VALUES ('-infinity'::timestamptz, 1), ('-infinity'::timestamptz, 2) \
         ON CONFLICT (record_kind) DO NOTHING",
        &[],
    )
    .await?;
    tx.execute(
        "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) \
         VALUES (1, 1, 0, '{}', '-infinity') \
         ON CONFLICT ((true)) DO NOTHING",
        &[],
    )
    .await?;
    Ok(())
}

/// Inserts the row of the worker process and gives its id and start time.
pub(crate) async fn insert_worker_row_in_tx(
    tx: &Transaction<'_>,
    worker: &WorkerIdentity,
) -> Result<WorkerRegistration, RegistrationError> {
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
    let row = tx
        .query_one(
            "INSERT INTO perennial.perennial_workers ( \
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
                 pg_catalog.nextval('perennial.perennial_worker_id'::regclass)::integer, 0, perennial.perennial_now(), perennial.perennial_now(), \
                 NULL, NULL, NULL, NULL, $1, $2, $3, $4, $5, \
                 $6::bigint::float8 * interval '1 microsecond', $7::bigint::float8 * interval '1 microsecond', \
                 $8::bigint::float8 * interval '1 microsecond', \
                 $9::bigint::float8 * interval '1 microsecond', $10::bigint::float8 * interval '1 microsecond', \
                 $11::bigint::float8 * interval '1 microsecond', $12::bigint::float8 * interval '1 microsecond', \
                 $13::bigint::float8 * interval '1 microsecond', $14::bigint::float8 * interval '1 microsecond', \
                 $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31 \
             ) \
             RETURNING worker_id, booted_at",
            &values,
        )
        .await?;
    Ok(WorkerRegistration {
        worker_id: row.try_get("worker_id")?,
        booted_at: row.try_get("booted_at")?,
    })
}

/// Writes the whole declaration of `req` as the worker `worker_id`, whose row
/// exists: afterwards the registry holds the queues with their caps, the task
/// names, the signal bounds and the cluster settings of `req`, and
/// `perennial_cluster_settings.registered_by` names the worker. It holds the code
/// schedules of `req` too, unless `schedules` leaves them out: the definition of
/// a schedule of the set that `req` does not list is deleted; its state row
/// stays. Does not commit.
///
/// Errors: [`RegistrationError`]; the caller rolls back.
async fn write_declaration_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    worker_id: i32,
    schedules: SchedulesOfDeclaration<'_>,
) -> Result<RegisteredIds, RegistrationError> {
    let mut ids = RegisteredIds::of_worker(worker_id);
    write_queues_and_limits_in_tx(tx, req, &mut ids).await?;
    // Before the first lock of a task name: a new pool locks the entries that run, and every
    // other transaction locks its entries before its task names.
    let pools = make_pools_of_new_caps(tx, req, &ids).await?;
    lock_task_names_of_suspicions(tx, req.cluster_settings.suspected_tasks).await?;
    let tasks: Vec<&TaskDeclaration> = req.tasks.iter().collect();
    write_tasks_in_tx(tx, &tasks, &mut ids).await?;
    write_workflows_and_schedules_in_tx(tx, req, schedules, &mut ids).await?;
    // 17. The stored permit pools, last: the claims and the ends of a changed pool wait for the
    //     commit.
    change_permit_pools(tx, pools, &mut ids).await?;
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
    batched_rows::ensure_error_codes(tx, &req.error_codes, ids).await?;

    // 7. Queues.
    for q in &req.queues {
        let permit_cap_kind = match q.permit_limit {
            Some(_) => PermitCapKind::Capped,
            None => PermitCapKind::Uncapped,
        };
        let cap_kind_code = permit_cap_kind.as_i16();
        let existing = tx
            .query_opt(
                "SELECT queue_id, priority, permit_cap_kind FROM perennial.perennial_queues WHERE name = $1",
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
                        "UPDATE perennial.perennial_queues \
                         SET priority = $2, permit_cap_kind = $3 \
                         WHERE queue_id = $1",
                        &[&qid, &q.priority, &cap_kind_code],
                    )
                    .await?;
                }
                qid
            }
            None => {
                let new_id = next_smallint_id(tx, "perennial_queues", "queue_id").await?;
                tx.execute(
                    "INSERT INTO perennial.perennial_queues (queue_id, priority, permit_cap_kind, name) \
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
                            ELSE ROUND(EXTRACT(EPOCH FROM place_reuse_after) * 1000000::numeric)::bigint \
                        END AS place_reuse_after_us, \
                        when_full, \
                        key_field, \
                        scope, \
                        place_reuse_from \
                 FROM perennial.perennial_run_limits \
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
                let new_id = next_int_id(tx, "perennial_run_limits", "run_limit_id").await?;
                tx.execute(
                    "INSERT INTO perennial.perennial_run_limits ( \
                         run_limit_id, max_open, initial_max_open, place_reuse_after, when_full, name, \
                         key_field, scope, place_reuse_from \
                     ) VALUES ( \
                         $1, $2, $2, \
                         CASE WHEN $3::bigint IS NULL THEN NULL \
                              ELSE ($3::bigint::text || ' microseconds')::interval \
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
/// registered, and `ids` holds their retention classes. The caller stores the digest
/// of the registry after it.
async fn write_tasks_in_tx(
    tx: &Transaction<'_>,
    tasks: &[&TaskDeclaration],
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    // 9. Task options, task names, attempt routes, and task published value names.
    if tasks.is_empty() {
        return Ok(());
    }
    batched_rows::ensure_task_options(tx, tasks, ids).await?;
    let stored = batched_rows::read_stored_tasks(tx, tasks).await?;
    let mut rows = Vec::with_capacity(tasks.len());
    let mut routes = Vec::new();
    for task in tasks {
        let row = task_row_of(tx, task, ids).await?;
        if let Some(known) = stored.get(&task.name) {
            compare_task_run_limit(&task.name, known.run_limit, row.run_limit)?;
        }
        if let (Some(queue_id), Some(mode)) = (row.queue_id, task.execution_mode()) {
            routes.push((queue_id, mode));
            routes.push((queue_id, ExecutionMode::Isolated));
        }
        rows.push(row);
    }
    batched_rows::write_task_rows(tx, &rows, &stored, ids).await?;
    batched_rows::ensure_attempt_routes(tx, &routes, ids).await?;

    for task in tasks {
        let task_name_id = ids.task_names[&task.name];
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

/// The row that the declaration `task` gives. Its options are stored already.
/// Reads a queue or a run limit only when `ids` does not hold it.
///
/// Errors: the queue or the run limit is not registered, the binding has another
/// scope than its limit, or the retention class is not declared.
async fn task_row_of<'a>(
    tx: &Transaction<'_>,
    task: &'a TaskDeclaration,
    ids: &RegisteredIds,
) -> Result<batched_rows::TaskRow<'a>, RegistrationError> {
    let queue_id = match task.queue_name() {
        Some(queue) => Some(lookup_queue_id(tx, queue, &ids.queues).await?),
        None => None,
    };
    let run_limit = match task.run_limit() {
        Some(binding) => {
            let limit_id = lookup_run_limit_id(tx, &binding.limit_name, &ids.run_limits).await?;
            let owner = format!("task `{}`", task.name);
            ensure_binding_scope_is_limit_scope(tx, &owner, binding, limit_id).await?;
            TaskRunLimitBinding {
                limit_id: Some(limit_id),
                scope_code: Some(binding.scope.as_i16()),
            }
        }
        None => TaskRunLimitBinding {
            limit_id: None,
            scope_code: None,
        },
    };
    let retention_class_id = match &task.placement {
        TaskPlacement::Queued { retention, .. } => Some(resolve_declared_retention_class(
            &format!("task `{}`", task.name),
            RetentionFamily::Task,
            *retention,
            &ids.retention_classes,
        )?),
        TaskPlacement::DatabaseStep => None,
    };
    Ok(batched_rows::TaskRow {
        name: &task.name,
        options_id: ids.task_options[&task.options.digest],
        run_limit,
        queue_id,
        kind_code: task.kind().as_i16(),
        mode_code: task.execution_mode().map(ExecutionMode::to_db_code),
        retention_class_id,
    })
}

/// Steps 10 to 17 of a registration: the workflows with their signals and
/// versions, the code schedules unless `schedules` leaves them out, the cluster
/// settings and the permit pools of `req`. The rows of its tasks are written.
async fn write_workflows_and_schedules_in_tx(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    schedules: SchedulesOfDeclaration<'_>,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let worker_id = ids.worker_id;
    // 10. Workflows, signal names, and workflow published value names.
    for wf in &req.workflows {
        let form_code = wf.form.as_i16();
        let existing = tx
            .query_opt(
                "SELECT workflow_id, form FROM perennial.perennial_workflows WHERE name = $1",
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
                let new_id = next_int_id(tx, "perennial_workflows", "workflow_id").await?;
                tx.execute(
                    "INSERT INTO perennial.perennial_workflows (workflow_id, form, name) VALUES ($1, $2, $3)",
                    &[&new_id, &form_code, &wf.name],
                )
                .await?;
                new_id
            }
        };
        ids.workflows.insert(wf.name.clone(), workflow_id);

        match wf.form {
            WorkflowForm::DurableFunction => {
                let end_request = SignalDeclaration {
                    name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
                    buffer_limit: END_REQUEST_BUFFER_LIMIT,
                    match_key_rule: MatchKeyRule::NotTaken,
                };
                let end_req_id = ensure_signal_name(tx, workflow_id, &end_request).await?;
                ids.signal_names.insert(
                    (wf.name.clone(), RESERVED_END_REQUEST_SIGNAL.to_owned()),
                    end_req_id,
                );
            }
            WorkflowForm::Graph => {
                let reserved_present = tx
                    .query_opt(
                        "SELECT signal_name_id \
                         FROM perennial.perennial_signal_names \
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
            let sig_id = ensure_signal_name(tx, workflow_id, sig).await?;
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
    let written: HashMap<&str, (i32, WorkflowForm)> = req
        .workflows
        .iter()
        .map(|wf| (wf.name.as_str(), (ids.workflows[&wf.name], wf.form)))
        .collect();
    let mut version_states: Vec<RegisteredVersionPass1> =
        Vec::with_capacity(req.workflow_versions.len());
    for wv in &req.workflow_versions {
        let (workflow_id, workflow_form) = match written.get(wv.workflow_name.as_str()) {
            Some(&row) => row,
            None => lookup_workflow_info(tx, &wv.workflow_name).await?,
        };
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
                        (EXTRACT(EPOCH FROM run_deadline_length) * 1000000::numeric)::int8, \
                        signal_name_ids \
                 FROM perennial.perennial_workflow_versions \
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
                    "UPDATE perennial.perennial_workflow_versions \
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
                    next_int_id(tx, "perennial_workflow_versions", "workflow_version_id").await?;
                tx.execute(
                    "INSERT INTO perennial.perennial_workflow_versions ( \
                         workflow_version_id, workflow_id, run_deadline_length, run_limit_id, \
                         wake_up_queue_id, wake_up_priority, version, execution_mode, \
                         run_limit_scope, run_deadline_kind, hook_target_ids, signal_name_ids, \
                         registered_at, retention_class_id \
                     ) VALUES ($1, $2, $9::int8::float8 * interval '1 microsecond', $3, $4, $5, $6, $7, \
                               $8, $10, NULL, $11, perennial.perennial_now(), $12)",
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
                    "UPDATE perennial.perennial_workflow_versions \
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
    let wait_targets = batched_rows::WaitTargetIds::read(tx, &req.workflow_versions, ids).await?;
    let mut new_edges = batched_rows::NewWaitEdges::default();
    let routes: Vec<batched_rows::WakeUpRoute> = req
        .workflow_versions
        .iter()
        .zip(&version_states)
        .flat_map(|(wv, state)| {
            let modes = match wv.execution_mode {
                ExecutionMode::Isolated => vec![ExecutionMode::Isolated],
                shared @ (ExecutionMode::SharedAsync | ExecutionMode::SharedThread) => {
                    vec![shared, ExecutionMode::Isolated]
                }
            };
            modes.into_iter().map(|mode| batched_rows::WakeUpRoute {
                queue_id: state.wake_up_queue_id,
                workflow_version_id: state.workflow_version_id,
                mode,
                priority: wv.wake_up_priority,
            })
        })
        .collect();
    batched_rows::ensure_wake_up_routes(tx, &routes, ids).await?;
    let standing: Vec<i32> = version_states
        .iter()
        .filter(|state| !state.is_new)
        .map(|state| state.workflow_version_id)
        .collect();
    let mut standing_edges = batched_rows::read_wait_edges(tx, &standing).await?;
    for (wv, state) in req.workflow_versions.iter().zip(version_states.iter()) {
        let declared_edges = wv.wait_edges();
        if state.is_new {
            new_edges.add(
                state.workflow_version_id,
                &declared_edges,
                &wait_targets,
                ids,
            )?;
        } else {
            for edge in &declared_edges {
                let _registered = wait_targets.id_of(&edge.target, ids)?;
            }
            let stored_edges = standing_edges
                .remove(&state.workflow_version_id)
                .unwrap_or_default();
            compare_version_wait_edges(
                &wv.workflow_name,
                wv.version,
                &stored_edges,
                &declared_edges.into_iter().collect(),
            )?;
        }

        served_version_ids.insert(state.workflow_version_id);
    }
    new_edges.write(tx).await?;

    if !served_version_ids.is_empty() {
        let served: Vec<i32> = served_version_ids.into_iter().collect();
        tx.execute(
            "INSERT INTO perennial.perennial_worker_workflow_versions (workflow_version_id, worker_id) \
             SELECT workflow_version_id, $2 \
             FROM pg_catalog.unnest($1::integer[]) AS served (workflow_version_id) \
             ON CONFLICT (workflow_version_id, worker_id) DO NOTHING",
            &[&served, &worker_id],
        )
        .await?;
    }

    // 14. Verify run-limit wait acyclicity across the versions that a worker serves.
    let cycle: Option<String> = tx
        .query_one("SELECT perennial.perennial_limit_wait_cycle()", &[])
        .await?
        .get(0);
    if let Some(cycle) = cycle {
        return Err(RegistrationError::RunLimitWaitCycle { cycle });
    }

    // 15. Code-owned schedules, after the rows of their targets.
    match schedules {
        SchedulesOfDeclaration::WithTheRest { codec } => {
            let writer = DeclarationWriter::StartingWorker;
            let limit = req.cluster_settings.stored_value_limit;
            write_code_schedules_in_tx(tx, &req.code_schedules, writer, (codec, limit), ids)
                .await?;
        }
        SchedulesOfDeclaration::LeftOut => {}
    }

    // 16. Singleton cluster settings (newest registration wins), with the digest of the registry:
    //     no step after this one writes a row that the digest covers.
    batched_rows::ensure_priorities_of_task_routes(tx).await?;
    tx.execute(
        "INSERT INTO perennial.perennial_cluster_settings ( \
             registered_at, stored_value_limit, registered_by, cluster_cap, \
             worker_snapshot_days, incident_record_days, request_record_days, batches_at_once, \
             suspected_tasks, stored_value_limit_kind, registry_digest \
         ) VALUES ( \
             perennial.perennial_now(), $1, $2, $3, $4, $5, $6, $7, $8, $9, \
             perennial.perennial_registry_digest() \
         ) \
         ON CONFLICT ((true)) DO UPDATE SET \
             registered_at = EXCLUDED.registered_at, \
             stored_value_limit = EXCLUDED.stored_value_limit, \
             registered_by = EXCLUDED.registered_by, \
             cluster_cap = EXCLUDED.cluster_cap, \
             worker_snapshot_days = EXCLUDED.worker_snapshot_days, \
             incident_record_days = EXCLUDED.incident_record_days, \
             request_record_days = EXCLUDED.request_record_days, \
             batches_at_once = EXCLUDED.batches_at_once, \
             suspected_tasks = EXCLUDED.suspected_tasks, \
             stored_value_limit_kind = EXCLUDED.stored_value_limit_kind, \
             registry_digest = EXCLUDED.registry_digest",
        &[
            &req.cluster_settings.stored_value_limit.stored_bytes(),
            &worker_id,
            &req.cluster_settings.cluster_cap_limit(),
            &req.cluster_settings.worker_snapshot_days,
            &req.cluster_settings.incident_record_days,
            &req.cluster_settings.request_record_days,
            &req.cluster_settings.batches_at_once,
            &req.cluster_settings.suspected_tasks.to_db_code(),
            &req.cluster_settings.stored_value_limit.stored_kind(),
        ],
    )
    .await?;
    forget_suspicions(tx, req.cluster_settings.suspected_tasks).await
}

/// Makes the permit pools of the declared queues and of the cluster that have a cap and no
/// pool yet ([`make_new_pools`]).
async fn make_pools_of_new_caps(
    tx: &Transaction<'_>,
    req: &RegistrationRequest,
    ids: &RegisteredIds,
) -> Result<PoolsToChange, RegistrationError> {
    let mut declared =
        BTreeMap::from([(PoolOwner::Cluster, cluster_cap_of(&req.cluster_settings)?)]);
    for queue in &req.queues {
        let queue_id = lookup_queue_id(tx, &queue.name, &ids.queues).await?;
        let cap = DeclaredCap::of(queue.permit_limit, queue.stripe_count)?;
        let _none = declared.insert(PoolOwner::Queue { queue_id }, cap);
    }
    make_new_pools(tx, &declared).await
}

/// Gives the stored permit pools their declared caps ([`change_stored_pools`]), and keeps the
/// ids of all pools in `ids`.
async fn change_permit_pools(
    tx: &Transaction<'_>,
    pools: PoolsToChange,
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let pool_ids = change_stored_pools(tx, pools).await?;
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
