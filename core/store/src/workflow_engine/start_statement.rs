//! Atomic root workflow start and start-batch execution against PostgreSQL.
//!
//! Executes in a single synchronous `READ COMMITTED` transaction obeying the
//! locked advisory and row lock hierarchy:
//! 1. Read database clock (`perennial_now()`) and `perennial_cluster_settings`.
//! 2. Validate sizes, clock skew (for [`StartMode::Fresh`]), timings, and
//!    workflow-family retention classes (`family = 2`).
//! 3. Load `perennial_workflows`, `perennial_workflow_versions`,
//!    `perennial_run_limits`, and declared wake-up `perennial_claim_routes`
//!    (`kind = 2`, `execution_mode = wv.execution_mode`).
//! 4. Acquire advisory locks in strict namespace and ascending key order:
//!    - `LOCK_NS_ROOT_START_ID` (`1213354826`), ascending `perennial_workflow_run_lock_key(id)`
//!    - `LOCK_NS_ID_RANGE` (`1213354825`) via `perennial_id_range_admit(integer[])`
//!    - `LOCK_NS_LIMIT_KEY` (`1213354828`), ascending `perennial_run_limit_lock_key(limit_id, key_digest)`
//!      for immediate limited items (delayed limited items take no limit key lock
//!      and enter state 7).
//! 5. Upsert `perennial_route_priorities` in ascending `(route_id, priority)`
//!    order BEFORE locking any `perennial_idempotency_keys` row.
//! 6. Claim or resolve `perennial_idempotency_keys` (`subject_kind = 2`) in
//!    ascending `key_digest` order (`KeyConflict` rolls back the entire batch
//!    and waits for synchronous replication).
//! 7. Drain due state-7 entries for each touched limit key, then arrive
//!    non-replayed immediate limited items via `perennial_run_limit_arrive_locked`
//!    (`subject_kind = 2`; `REFUSED` rolls back the entire batch).
//! 8. Batch-insert `perennial_workflow_runs`, their `perennial_wake_up_queue`
//!    entries in ascending `workflow_run_id` order, and the packed feed event
//!    kind 4 of `perennial_feed_pending`, in ONE statement (`build_stage = 2`
//!    deferred for graphs; `segment = 1, segment_first_seq = 0` for durable
//!    functions).
//! 9. Owe one route notice per distinct route with a state-1 entry, commit
//!    synchronously, and drain the owed notices as the caller's [`NoticeDrain`] says.

use crate::broker::cluster_value_limit::value_limit_columns;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_in, read_on, roll_back, StatementLog,
};
use crate::broker::enqueue_task::{NoticeDrain, ReplayedRunEnd, ScheduleFireLineage};
use crate::broker::error::BrokerError;
use crate::history::partitions::forever::sql_missing_class_partitions;
use crate::history::partitions::range_of_id::range_of_id;
use crate::history::rerun::caller::RunsToArrive;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, PooledConnection,
    RefusalCause, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{BATCH_ITEM_MAXIMUM, MAX_CLIENT_CLOCK_SKEW_SECS};

static READ_CLOCK_AND_SETTINGS: TypedStatement = TypedStatement::new(
    "wf_start_read_clock_and_settings",
    concat!(
        "SELECT perennial.perennial_now() AS db_now, \
         perennial.perennial_clock_timestamp() AS called_at, ",
        value_limit_columns!("cs"),
        " FROM (SELECT 1) AS _probe LEFT JOIN perennial.perennial_cluster_settings cs ON true"
    ),
    &[],
);

/// Reads the classes `$1` with the count of the partitions that a forever class
/// of them misses in the fact tables `$2` (0 for a period class, which is open
/// by its ranges).
static LOAD_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "wf_start_load_retention_classes",
    concat!(
        "SELECT c.retention_class_id, c.family, c.kind, \
                CASE WHEN c.kind = 2 THEN ",
        sql_missing_class_partitions!("$2", "c.retention_class_id"),
        " ELSE 0 END AS missing_partitions \
         FROM perennial.perennial_retention_classes c \
         WHERE c.retention_class_id = ANY($1::smallint[])",
    ),
    &[ParameterType::Int2Array, ParameterType::TextArray],
);

static RESOLVE_PERIOD_RANGES: TypedStatement = TypedStatement::new(
    "wf_start_resolve_period_ranges",
    concat!(
        "SELECT u.item_index, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.workflow_run_id"),
        ""
    ),
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// The select of a registered workflow version with its limit, its wake-up
/// route and its run deadline, followed by `$filter` (a `WHERE` and an
/// `ORDER BY`). One select list for the statement that reads every version of
/// some names and the statement that reads one version.
macro_rules! workflow_version_select {
    ($filter:literal) => {
        concat!(
            "SELECT \
                 w.name AS workflow_name, \
                 w.workflow_id, \
                 w.form, \
                 wv.workflow_version_id, \
                 wv.version, \
                 wv.execution_mode, \
                 wv.wake_up_queue_id, \
                 wv.wake_up_priority, \
                 wv.run_limit_id, \
                 wv.run_limit_scope, \
                 l.name AS run_limit_name, \
                 l.key_field AS run_limit_key_field, \
                 r.route_id, \
                 wv.run_deadline_kind, \
                 (EXTRACT(EPOCH FROM wv.run_deadline_length) * 1000000::numeric)::int8 AS run_deadline_micros \
             FROM perennial.perennial_workflows w \
             JOIN perennial.perennial_workflow_versions wv ON wv.workflow_id = w.workflow_id \
             LEFT JOIN perennial.perennial_run_limits l ON l.run_limit_id = wv.run_limit_id \
             LEFT JOIN perennial.perennial_claim_routes r \
               ON r.kind = 2 \
              AND r.workflow_version_id = wv.workflow_version_id \
              AND r.execution_mode = wv.execution_mode \
             ",
            $filter
        )
    };
}

static LOAD_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "wf_start_load_workflow_versions",
    workflow_version_select!("WHERE w.name = ANY($1::text[]) ORDER BY w.name, wv.version DESC"),
    &[ParameterType::TextArray],
);

/// One registered version of one workflow: the read of the inline path, whose
/// run names its version.
static LOAD_WORKFLOW_VERSION: TypedStatement = TypedStatement::new(
    "wf_start_load_workflow_version",
    workflow_version_select!("WHERE w.name = $1 AND wv.version = $2"),
    &[ParameterType::Text, ParameterType::Int2],
);

static ACQUIRE_ROOT_START_ID_LOCKS: TypedStatement = TypedStatement::new(
    "wf_start_acquire_root_start_id_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT perennial.perennial_workflow_run_lock_key(u.id) AS k \
         FROM pg_catalog.unnest($2::uuid[]) AS u(id) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static ADMIT_ID_RANGES: TypedStatement = TypedStatement::new(
    "wf_start_admit_id_ranges",
    "SELECT perennial.perennial_id_range_admit($1::integer[]) AS not_open",
    &[ParameterType::Int4Array],
);

static ACQUIRE_LIMIT_KEY_LOCKS: TypedStatement = TypedStatement::new(
    "wf_start_acquire_limit_key_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT perennial.perennial_run_limit_lock_key(u.limit_id, u.key_digest) AS k \
         FROM unnest($2::integer[], $3::uuid[]) AS u(limit_id, key_digest) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock($1, k) FROM sorted",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

static UPSERT_ROUTE_PRIORITIES: TypedStatement = TypedStatement::new(
    "wf_start_upsert_route_priorities",
    "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT DISTINCT p.route_id, p.priority \
     FROM unnest($1::integer[], $2::smallint[]) AS p(route_id, priority) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

/// Inserts the key rows of the keyed items. A key that has a row already is
/// not inserted, and its row is locked by this statement (`DO UPDATE` with a
/// condition that is false writes nothing and locks): no other session can
/// move or delete it before [`LOCK_CONFLICTING_KEYS`] reads it.
static INSERT_IDEMPOTENCY_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_insert_idempotency_keys",
    "INSERT INTO perennial.perennial_idempotency_keys AS k ( \
         key_digest, subject_id, request_digest, expires_at, keep, \
         subject_kind, state, end_kind \
     ) \
     SELECT \
         u.key_digest, \
         u.subject_id, \
         u.request_digest, \
         NULL, \
         u.keep_micros::float8 * interval '1 microsecond', \
         2::smallint, \
         1::smallint, \
         NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     ORDER BY u.key_digest \
     ON CONFLICT (key_digest) DO UPDATE SET key_digest = k.key_digest WHERE false \
     RETURNING k.key_digest",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static LOCK_CONFLICTING_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_lock_conflicting_keys",
    "SELECT \
         key_digest, \
         subject_id, \
         request_digest, \
         state, \
         end_kind, \
         CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) \
              THEN expires_at \
              ELSE NULL \
         END AS expires_at, \
         (state = 1 OR (state = 2 AND expires_at IS NOT NULL AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys \
     WHERE key_digest = ANY($1::uuid[]) \
     ORDER BY key_digest \
     FOR UPDATE",
    &[ParameterType::UuidArray],
);

/// Gives each expired key row to its new run. The condition on the key is a
/// lookup and not a join condition, so no plan compares each key with each row.
static MOVE_EXPIRED_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_move_expired_keys",
    "UPDATE perennial.perennial_idempotency_keys AS k \
     SET subject_id = u.subject_id, \
         request_digest = u.request_digest, \
         expires_at = NULL, \
         keep = u.keep_micros::float8 * interval '1 microsecond', \
         state = 1::smallint, \
         end_kind = NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     WHERE k.key_digest = ANY(ARRAY[u.key_digest])",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static READ_RUN_LIMIT_MAX_OPEN: TypedStatement = TypedStatement::new(
    "wf_start_read_run_limit_max_open",
    "SELECT max_open FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "wf_start_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

/// Controls clock-skew checking between fresh starts and `app.repeat` repairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMode {
    /// Normal start: enforces `MAX_CLIENT_CLOCK_SKEW_SECS` against the database
    /// clock, from the start of the transaction to the call.
    Fresh,
    /// `app.repeat` recovery after `OutcomeUnknown`: skips clock-skew check
    /// while keeping full `perennial_id_range_admit` admission safety.
    Repeat,
}

/// Who started a root workflow run: a caller (origin 1), a schedule fire
/// (origin 2), a durable function run by a recorded start or
/// signal-or-start (origin 5), a task run whose attempt started it (origin 7),
/// or a rerun of an ended root run that did not complete (origin 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartLineage {
    Caller,
    /// The fire of a schedule: its schedule, who fired it and the fire times
    /// that the schedule skipped before it.
    ScheduleFire(ScheduleFireLineage),
    StartedByDurableRun {
        started_by_workflow_run_id: Uuid,
        started_by_step_seq: i32,
    },
    StartedByTaskRun {
        task_run_id: Uuid,
    },
    RerunOf {
        /// The rerun's source run.
        rerun_of_workflow_run_id: Uuid,
        /// The first run of the source's rerun chain.
        rerun_root_workflow_run_id: Uuid,
    },
    /// A rerun of `rerun_of_workflow_run_id` that a database step recorded.
    RerunByDurableRun {
        rerun_of_workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
        started_by_workflow_run_id: Uuid,
        started_by_step_seq: i32,
    },
}

impl StartLineage {
    /// The run's origin code and its starter columns.
    const fn columns(self) -> (i16, Option<Uuid>, Option<i32>) {
        match self {
            Self::Caller => (1, None, None),
            Self::ScheduleFire(_) => (2, None, None),
            Self::StartedByDurableRun {
                started_by_workflow_run_id,
                started_by_step_seq,
            } => (
                5,
                Some(started_by_workflow_run_id),
                Some(started_by_step_seq),
            ),
            Self::StartedByTaskRun { task_run_id } => (7, Some(task_run_id), None),
            Self::RerunOf { .. } => (4, None, None),
            Self::RerunByDurableRun {
                started_by_workflow_run_id,
                started_by_step_seq,
                ..
            } => (
                4,
                Some(started_by_workflow_run_id),
                Some(started_by_step_seq),
            ),
        }
    }

    /// The run's rerun source and rerun chain root.
    const fn rerun_columns(self) -> (Option<Uuid>, Option<Uuid>) {
        match self {
            Self::RerunOf {
                rerun_of_workflow_run_id,
                rerun_root_workflow_run_id,
            }
            | Self::RerunByDurableRun {
                rerun_of_workflow_run_id,
                rerun_root_workflow_run_id,
                ..
            } => (
                Some(rerun_of_workflow_run_id),
                Some(rerun_root_workflow_run_id),
            ),
            Self::Caller
            | Self::ScheduleFire(_)
            | Self::StartedByDurableRun { .. }
            | Self::StartedByTaskRun { .. } => (None, None),
        }
    }

    /// The run's fire facts: its schedule, who fired it, the fire_slot
    /// command of a manual fire, and the fire times skipped before it.
    const fn fire_columns(self) -> (Option<i32>, Option<i16>, Option<Uuid>, Option<i32>) {
        match self {
            Self::ScheduleFire(fire) => (
                Some(fire.schedule_name_id),
                Some(fire.fired_by),
                fire.fire_command_id,
                Some(fire.skipped_before),
            ),
            Self::Caller
            | Self::StartedByDurableRun { .. }
            | Self::StartedByTaskRun { .. }
            | Self::RerunOf { .. }
            | Self::RerunByDurableRun { .. } => (None, None, None, None),
        }
    }

    /// The slot time of a schedule fire; none for every other start.
    const fn fire_time(self) -> Option<DateTime<Utc>> {
        match self {
            Self::ScheduleFire(fire) => Some(fire.fire_time),
            Self::Caller
            | Self::StartedByDurableRun { .. }
            | Self::StartedByTaskRun { .. }
            | Self::RerunOf { .. }
            | Self::RerunByDurableRun { .. } => None,
        }
    }
}

/// Run-limit admission outcome for a newly inserted workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartLimitDisposition {
    /// Workflow version has no run limit.
    Unlimited,
    /// Admitted to wake-up state 1 holding a limit place, claimable from `may_run_from`.
    HoldsPlace {
        run_limit_id: i32,
        may_run_from: DateTime<Utc>,
    },
    /// Placed in the WAIT limit's FIFO wait line (`state = 6`).
    WaitingForPlace { run_limit_id: i32, wait_seq: i64 },
    /// Delayed limited run stored in state 7 (`arrives_at = due_at`).
    ArrivesWhenDue {
        run_limit_id: i32,
        arrives_at: DateTime<Utc>,
    },
}

/// Outcome of one item within a workflow start or start batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartWorkflowItemOutcome {
    /// New workflow run row and wake-up queue entry committed.
    Started {
        workflow_run_id: Uuid,
        workflow_version_id: i32,
        version: i16,
        form: WorkflowForm,
        due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
        route_id: i32,
        limit: StartLimitDisposition,
    },
    /// Keyed item matched an existing open or kept ended workflow run with the
    /// same `request_digest`.
    Replayed {
        workflow_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
}

/// The stored first-answer facts of a workflow run, as the root-start insert
/// wrote them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StartAnswerFacts {
    pub(crate) answer_due_at: Option<DateTime<Utc>>,
    pub(crate) answer_route_id: Option<i32>,
    pub deadline: Option<DateTime<Utc>>,
    pub run_limit_id: Option<i32>,
    pub(crate) answer_limit_kind: Option<i16>,
    pub(crate) answer_limit_wait_seq: Option<i64>,
    pub(crate) answer_limit_arrives_at: Option<DateTime<Utc>>,
}

/// The first `Started` answer of a workflow run from its stored answer facts.
///
/// Errors: [`StartWorkflowError::Broker`] with [`BrokerError::ReadContract`]
/// when the answer facts are absent or outside their closed shape. A missing
/// fact is never rebuilt from mutable queue state.
pub(crate) fn start_outcome_of_answer_facts(
    workflow_run_id: Uuid,
    workflow_version_id: i32,
    version: i16,
    form: WorkflowForm,
    facts: StartAnswerFacts,
) -> Result<StartWorkflowItemOutcome, StartWorkflowError> {
    let missing =
        |fact: &str| ContractBreach::fact_missing(format!("workflow run {workflow_run_id}"), fact);
    let due_at = facts
        .answer_due_at
        .ok_or_else(|| missing("due time in its first answer"))?;
    let route_id = facts
        .answer_route_id
        .ok_or_else(|| missing("route in its first answer"))?;
    let kind = facts
        .answer_limit_kind
        .ok_or_else(|| missing("limit kind in its first answer"))?;
    let limit = match (kind, facts.run_limit_id) {
        (1, None) => StartLimitDisposition::Unlimited,
        (2, Some(run_limit_id)) => StartLimitDisposition::HoldsPlace {
            run_limit_id,
            may_run_from: due_at,
        },
        (3, Some(run_limit_id)) => {
            let wait_seq = facts
                .answer_limit_wait_seq
                .ok_or_else(|| missing("wait sequence in its first answer WaitingForPlace"))?;
            StartLimitDisposition::WaitingForPlace {
                run_limit_id,
                wait_seq,
            }
        }
        (4, Some(run_limit_id)) => {
            let arrives_at = facts
                .answer_limit_arrives_at
                .ok_or_else(|| missing("arrival time in its first answer ArrivesWhenDue"))?;
            StartLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at,
            }
        }
        _ => {
            return Err(ContractBreach::impossible(
                format!("workflow run {workflow_run_id}"),
                format!(
                    "its first answer has the limit kind {kind} with the run limit {:?}",
                    facts.run_limit_id
                ),
            )
            .into())
        }
    };
    Ok(StartWorkflowItemOutcome::Started {
        workflow_run_id,
        workflow_version_id,
        version,
        form,
        due_at,
        deadline: facts.deadline,
        route_id,
        limit,
    })
}

/// Answer returned by [`start_workflow`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowAnswer {
    pub item: StartWorkflowItemOutcome,
}

/// Answer returned by [`start_workflow_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowBatchAnswer {
    pub items: Vec<StartWorkflowItemOutcome>,
}

/// Typed failure returned by [`start_workflow`] or [`start_workflow_batch`].
#[derive(Debug, thiserror::Error)]
pub enum StartWorkflowError {
    #[error(transparent)]
    Validation(#[from] WorkflowStartValidationError),
    #[error("cluster settings are not registered in perennial_cluster_settings")]
    ClusterSettingsNotRegistered,
    #[error(
        "item {item_index} stored input of {actual_bytes} bytes exceeds registered limit of \
         {limit_bytes} bytes"
    )]
    ValueOverRegisteredLimit {
        item_index: usize,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "batch total stored payload of {total_bytes} bytes exceeds registered limit of \
         {limit_bytes} bytes"
    )]
    BatchTooLarge {
        total_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "item {item_index} workflow_run_id {workflow_run_id} timestamp {id_time} differs from \
         database clock {db_now} by more than {MAX_CLIENT_CLOCK_SKEW_SECS}s"
    )]
    ClientClockSkewTooLarge {
        item_index: usize,
        workflow_run_id: Uuid,
        id_time: DateTime<Utc>,
        db_now: DateTime<Utc>,
    },
    #[error("item {item_index} due_at {due_at} is later than {latest}, the latest time that every client reads")]
    DueTimeOverMaximum {
        item_index: usize,
        due_at: DateTime<Utc>,
        latest: DateTime<Utc>,
    },
    #[error("item {item_index} deadline {deadline} is later than {latest}, the latest time that every client reads")]
    DeadlineOverMaximum {
        item_index: usize,
        deadline: DateTime<Utc>,
        latest: DateTime<Utc>,
    },
    #[error("item {item_index} deadline {deadline} must be strictly after due_at {due_at}")]
    DeadlineNotAfterDueTime {
        item_index: usize,
        due_at: DateTime<Utc>,
        deadline: DateTime<Utc>,
    },
    #[error(
        "item {item_index} retention class {retention_class_id} is not registered for workflows"
    )]
    RetentionClassNotRegistered {
        item_index: usize,
        retention_class_id: i16,
    },
    #[error(
        "item {item_index}: {}",
        crate::history::partitions::catalog::no_open_range_text(
            *.retention_class_id,
            *.range_id
        )
    )]
    IdRangeNotOpen {
        item_index: usize,
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    #[error("item {item_index} workflow {workflow_name:?} version {version:?} is not registered")]
    WorkflowVersionNotRegistered {
        item_index: usize,
        workflow_name: String,
        version: Option<i16>,
    },
    #[error(
        "item {item_index} workflow {workflow_name:?} version {version} has no declared wake-up \
         claim route"
    )]
    WakeUpRouteNotRegistered {
        item_index: usize,
        workflow_name: String,
        version: i16,
    },
    #[error(
        "item {item_index} workflow {workflow_name:?} version {version} run limit declaration \
         disagrees with registered definition"
    )]
    RunLimitOfDefinitionDiffers {
        item_index: usize,
        workflow_name: String,
        version: i16,
    },
    /// A repeat found that the registry has other options than the remembered ones of its call.
    /// It wrote nothing. The names are those of the first item.
    #[error(
        "the definition of workflow {workflow_name:?} version {version:?} has other options now \
         than when the call was made"
    )]
    OptionsOfDefinitionDiffer {
        workflow_name: String,
        version: Option<i16>,
    },
    #[error(
        "item {item_index} idempotency key {key_digest} conflicts with existing workflow run \
         {existing_workflow_run_id}"
    )]
    KeyConflict {
        item_index: usize,
        key_digest: Uuid,
        existing_workflow_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    #[error(
        "item {item_index} run limit {limit_name:?} (id {run_limit_id}) key {limit_key_digest} \
         is full"
    )]
    RunLimitFull {
        item_index: usize,
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
        /// The most runs that the limit holds open at once.
        max_open: u32,
    },
    #[error("workflow_run_id {workflow_run_id} already exists")]
    WorkflowRunIdConflict { workflow_run_id: Uuid },
    #[error(
        "commit reply for `{statement}` was lost; repeat using app.repeat with the same ids: \
         {source}"
    )]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<ContractBreach> for StartWorkflowError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

/// Starts a single prepared root workflow run in one synchronous transaction.
pub async fn start_workflow(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    mode: StartMode,
) -> Result<StartWorkflowAnswer, StartWorkflowError> {
    start_workflow_with_lineage(pool, log, drain, item, StartLineage::Caller, mode).await
}

/// Starts a single prepared root workflow run with explicit lineage in one
/// synchronous transaction.
pub async fn start_workflow_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    lineage: StartLineage,
    mode: StartMode,
) -> Result<StartWorkflowAnswer, StartWorkflowError> {
    let answer =
        start_items_in_tx_with_lineage(pool, log, drain, std::slice::from_ref(item), lineage, mode)
            .await?;
    let outcome = answer.items.into_iter().next().ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "start_workflow",
            reason: "single-item start produced no item outcome".to_owned(),
        })
    })?;
    Ok(StartWorkflowAnswer { item: outcome })
}

/// Atomically starts a prepared batch of `1..=1,000` root workflow runs in one
/// synchronous transaction. Either every non-replayed item commits, or none does.
pub async fn start_workflow_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
    mode: StartMode,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    start_workflow_batch_with_lineage(pool, log, drain, batch, StartLineage::Caller, mode).await
}

/// Atomically starts a prepared batch of `1..=1,000` root workflow runs with
/// explicit lineage in one synchronous transaction.
pub async fn start_workflow_batch_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
    lineage: StartLineage,
    mode: StartMode,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    start_items_in_tx_with_lineage(pool, log, drain, &batch.items, lineage, mode).await
}

pub struct AppliedStartBatch {
    pub answer: StartWorkflowBatchAnswer,
    pub notice_routes: Vec<i32>,
    pub(crate) state7_drained: usize,
    pub(crate) to_arrive: RunsToArrive,
}

impl AppliedStartBatch {
    /// Whether the transaction owes notices, which a drain sends after its
    /// commit. Pure.
    pub fn owes_notices(&self) -> bool {
        !self.notice_routes.is_empty()
            || self.state7_drained > 0
            || self.to_arrive == RunsToArrive::SomeWait
    }
}

async fn wait_for_replication_autocommit(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StartWorkflowError> {
    let _ = read_on(
        conn,
        log,
        &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(())
}

async fn commit_start_tx(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), StartWorkflowError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(StartWorkflowError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => {
                Err(StartWorkflowError::Broker(failure.into()))
            }
        },
    }
}

/// The most runs that the limit `run_limit_id` holds open, read in the
/// transaction that the limit refused. Nothing is written.
async fn read_run_limit_max_open(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_limit_id: i32,
    deadline: WorkDeadline,
) -> Result<u32, StartWorkflowError> {
    let statement = &READ_RUN_LIMIT_MAX_OPEN;
    let rows = query_in(
        tx,
        log,
        &statement.bind().value(&run_limit_id).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let row = one_row(rows, statement).map_err(BrokerError::from)?;
    let max_open: i32 = column(&row, statement, "max_open").map_err(BrokerError::from)?;
    u32::try_from(max_open).map_err(|_| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("max_open {max_open} of run limit {run_limit_id} is negative"),
        })
        .into()
    })
}

fn is_unique_violation(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "23505"
    )
}

async fn start_items_in_tx_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    mode: StartMode,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    if items.is_empty() {
        return Err(WorkflowStartValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(WorkflowStartValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CLOCK_AND_SETTINGS, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let applied =
        match apply_start_items_with_lineage_on_tx(&mut tx, log, items, lineage, mode, deadline)
            .await
        {
            Ok(applied) => applied,
            Err(err) => {
                let needs_replication_wait = matches!(err, StartWorkflowError::KeyConflict { .. });
                let _ = roll_back(tx, deadline).await;
                if needs_replication_wait {
                    wait_for_replication_autocommit(&mut conn, log, deadline).await?;
                }
                return Err(err);
            }
        };

    commit_start_tx(tx, deadline).await?;

    if applied.owes_notices() {
        drain.after_commit();
    }

    Ok(applied.answer)
}

/// Applies root starts of a caller (origin 1) inside an open transaction.
pub async fn apply_start_items_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    apply_start_items_with_lineage_on_tx(tx, log, items, StartLineage::Caller, mode, deadline).await
}

/// Applies root starts inside an open engine transaction; `lineage` names
/// who started them. The caller owns the commit.
#[compiled_once]
pub async fn apply_start_items_with_lineage_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    engine::apply_in_engine_transaction(tx, log, items, lineage, mode, deadline).await
}

mod engine;
pub mod inline;
mod insert;
pub mod one_statement;
mod resolve;
pub mod route_pairs;

pub use engine::{
    apply_locked_start_items_on_tx, broken_run_deadline, lock_start_items_on_tx, LockedStarts,
};
#[cfg(any(test, feature = "test-support"))]
pub use insert::caller_statements_for_column_check as insert_statements_for_column_check;
#[cfg(any(test, feature = "test-support"))]
pub use insert::OWE_START_NOTICES;
pub use one_statement::{
    start_in_one_statement, version_for_the_statement, ClassCompare, NotAsked, NotWritten,
    OneStatementStart,
};
pub(crate) use resolve::check_start_items;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_key_statements_of_a_batch_of_starts_are_linear() {
        assert_linear_in_the_batch(
            "",
            &["perennial_idempotency_keys"],
            &[
                BatchStatement {
                    name: INSERT_IDEMPOTENCY_KEYS.name(),
                    sql: INSERT_IDEMPOTENCY_KEYS.sql(),
                    members: &["u"],
                },
                BatchStatement {
                    name: MOVE_EXPIRED_KEYS.name(),
                    sql: MOVE_EXPIRED_KEYS.sql(),
                    members: &["u"],
                },
            ],
        )
        .await;
    }
}
