//! Attempt claiming, pre-begin input reads, parent batch `begin`, lease
//! renewal, unstarted release, and cancel-stop polling against the
//! queue and partitioned task tables.
//!
//! Design invariants:
//! - A claim with no permit pool is one statement in autocommit; a claim with a
//!   permit pool runs in one `READ COMMITTED` transaction. Either way the take
//!   statement sets `synchronous_commit = off` for its own commit (claims are
//!   ephemeral and reclaimed on failure). See `claims/take.rs`.
//! - Queue and cluster permit stripes are locked with `FOR UPDATE SKIP LOCKED`
//!   (a claim never waits for a stripe), and only stripes actually consumed by
//!   claimed rows are updated, inside the take statement. `Cap::Unlimited`
//!   queues and clusters have no row in `perennial_queue_permit_pools`.
//! - Paused queues are filtered inside the claim statement via
//!   `NOT EXISTS (SELECT 1 FROM perennial_queue_pauses qp WHERE qp.queue_id = r.queue_id)`.
//! - Skipped task name ids are filtered via
//!   `NOT coalesce(e.task_name_id = ANY($skipped), false)` (never `<> ALL`) so
//!   PostgreSQL generic plans stay on `perennial_attempt_queue_claim`.
//! - Pre-begin input reads and end-leaf probes compute the exact leaf table
//!   from `(retention_class_id, uuid_time_birth_at(id))` and always predicate
//!   on BOTH primary-key columns (`id` / `task_run_id` AND `retention_class_id`).
//! - Parent batch `begin` splits Group A (`origin != 4`) and Group B
//!   (`origin = 4`), acquires advisory locks strictly in global lock order
//!   (`S(R)` `1213354823` ascending -> limit key `1213354828` ascending ->
//!   `perennial_attempt_queue` rows -> permit stripes `(pool_id, stripe)`), and
//!   never inserts directly into `perennial_task_run_ends` or
//!   `perennial_task_run_superseded_attempts` (all terminalization delegates to
//!   `perennial_end_task_run`).
//! - A group that takes no lock first (Group A with no run-limit key to lock)
//!   runs its batch update in autocommit, one round trip. The items that the
//!   update does not begin are classified in a transaction of their own,
//!   after it. A group that locks first runs in one transaction; Group B
//!   reads the state of each owning workflow run inside its batch update, one
//!   statement for each leaf of the owners.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Display;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, one_row, query_in, query_leaf_in, query_on,
    query_unnamed_in, read_leaf_on, read_on, roll_back, StatementLog,
};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkerRegistration;
use crate::broker::terminalization::{lock_entries_of_several_ends, RunKey};
use crate::history::ddl::classes::class_partition_name;
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::identity::uuid7::uuid_time_birth_at;
use crate::history::periods::aligned_range_for_date;
use perennial_core_db::db::retention_class_cache::CachedClass;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, RefusalCause, Row, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::defaults::MONITORING_LIST_CAP;
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::{AttemptLineage, AttemptStopCause};
use perennial_core_model::core::value_codec::{value_tree_root, CodecRoot};

mod failed_begin;
mod fresh_rule_walk;
mod left;
mod lineage;
pub mod replaced_wake_ups;
pub mod take;
mod take_sql;
#[cfg(test)]
mod tests;
mod waiting_isolated;

pub use failed_begin::{
    count_failed_begin, FailedBeginCause, FailedBeginOutcome, FailedRead, RefusedForItsRow,
};
pub use fresh_rule_walk::FRESH_RULE_PROBE_DEPTH;
use fresh_rule_walk::{walk_back, FreshRuleWalk, OlderRows};
pub use left::{LeftInRoutes, NextDue};
pub use replaced_wake_ups::{read_replaced_wake_ups, ReplacedWakeUpKey, ReplacedWakeUpRead};
pub use take::claim_attempts;
pub use take::claim_wake_ups;
pub use take::{has_due_unclaimed_attempt, has_due_unclaimed_wake_up};
pub use waiting_isolated::{waiting_isolated_route, IsolatedRoutes};

/// Maximum skipped task name ids forwarded in one claim statement.
pub const MAX_SKIPPED_TASK_NAME_IDS: usize = MONITORING_LIST_CAP;

/// PostgreSQL advisory lock namespace for workflow runs (`S(R)` / `X(R)`).
pub const WORKFLOW_RUN_ADVISORY_LOCK_NS: i32 = 1_213_354_823;

/// PostgreSQL advisory lock namespace for run-limit keys.
pub const RUN_LIMIT_ADVISORY_LOCK_NS: i32 = 1_213_354_828;

/// Task run origin for workflow step attempts (Group B in batch `begin`).
pub const ORIGIN_WORKFLOW_STEP: i16 = 4;

/// `perennial_task_runs.deadline_scope` value for before-first-attempt deadlines.
pub const DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT: i16 = 1;

// ---------------------------------------------------------------------------
// Prepared SQL statements
// ---------------------------------------------------------------------------

static LOAD_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "claims_load_retention_classes",
    "SELECT retention_class_id, family, kind, leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE retention_class_id = ANY($1::int2[])",
    &[ParameterType::Int2Array],
);

static LOCK_WORKFLOW_RUNS_SHARED: TypedStatement = TypedStatement::new(
    "claims_lock_workflow_runs_shared",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT perennial.perennial_workflow_run_lock_key(w) AS k \
         FROM pg_catalog.unnest($2::uuid[]) AS u(w) \
     ) s \
     ORDER BY k",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static LOCK_RUN_LIMIT_KEYS_EXCL: TypedStatement = TypedStatement::new(
    "claims_lock_run_limit_keys_excl",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT perennial.perennial_run_limit_lock_key(u.run_limit_id, u.key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(run_limit_id, key_digest) \
     ) s \
     ORDER BY k",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

static CHECK_REGCLASS_EXISTS: TypedStatement = TypedStatement::new(
    "claims_check_regclass_exists",
    "SELECT to_regclass('perennial.' || $1) IS NOT NULL AS exists",
    &[ParameterType::Text],
);

/// The new deadline of an attempt that a batch begins: none for the runs in `$3`.
macro_rules! deadline_after_begin {
    () => {
        "CASE WHEN e.task_run_id IN (SELECT c.id FROM pg_catalog.unnest($3::uuid[]) AS c(id)) \
              THEN NULL ELSE e.deadline END"
    };
}

/// Whether an attempt has the claim that its item in the batch names: the pair of
/// run and claim generation is one of the pairs of `$1` and `$2`.
///
/// `IS TRUE` keeps the test a hashed lookup. Without it PostgreSQL makes a join of
/// it, and for a batch of unknown length it chooses a nested loop that compares
/// every member with every other.
macro_rules! claim_named_by_the_batch {
    () => {
        "((e.task_run_id, e.claim_generation) IN \
              (SELECT b.id, b.generation \
               FROM unnest($1::uuid[], $2::bigint[]) AS b(id, generation))) IS TRUE"
    };
}

/// Locks the entries of the ids in the array parameter `$ids` in the order of the ids, before
/// the statement changes a row of [`entries_are_locked`]. The renewal of the leases locks
/// several entries in this order, so a statement that holds one entry and waits for one with
/// a lower id can meet it in a deadlock.
///
/// The order comes from the form of the statement: the locks are taken on the sorted rows. The
/// order of an update alone comes from its plan, and a session behind a pooler does not have
/// the planner settings of the core. The lock is the one that the update takes, so a call of a
/// body that holds its claim (`FOR KEY SHARE`) does not wait for it.
macro_rules! with_locked_entries {
    ($ids:literal) => {
        concat!(
            "WITH locked AS MATERIALIZED ( \
                 SELECT q.task_run_id \
                 FROM perennial.perennial_attempt_queue q \
                 WHERE q.task_run_id = ANY(",
            $ids,
            "::uuid[]) \
                 ORDER BY q.task_run_id \
                 FOR NO KEY UPDATE \
             ) "
        )
    };
}

/// The condition of a row that waits for the locks of [`with_locked_entries`]. Always true.
macro_rules! entries_are_locked {
    () => {
        " AND (SELECT count(*) FROM locked) >= 0"
    };
}

/// The batch update of a begin, with `$first` before it and `$condition` as its last condition.
macro_rules! begin_update_batch {
    ($first:expr, $condition:expr) => {
        concat!(
            $first,
            "UPDATE perennial.perennial_attempt_queue e \
     SET state = 3, \
         begun_at = greatest(perennial.perennial_now(), e.claimed_at), \
         deadline = ",
            deadline_after_begin!(),
            " \
     WHERE e.task_run_id = ANY($1::uuid[]) \
       AND ",
            claim_named_by_the_batch!(),
            " \
       AND e.worker_id = $4 \
       AND e.state = 2 \
       AND e.lease_until > perennial.perennial_now() \
       AND e.due_at <= perennial.perennial_now() \
       AND (e.deadline IS NULL OR e.deadline > perennial.perennial_clock_timestamp())",
            $condition,
            " \
     RETURNING e.task_run_id, e.begun_at, e.deadline"
        )
    };
}

static BEGIN_UPDATE_BATCH: TypedStatement = TypedStatement::new(
    "claims_begin_update_batch",
    begin_update_batch!("", ""),
    &[
        ParameterType::UuidArray,
        ParameterType::Int8Array,
        ParameterType::UuidArray,
        ParameterType::Int4,
    ],
);

/// [`BEGIN_UPDATE_BATCH`] for two or more items: it locks their entries first
/// ([`with_locked_entries`]).
static BEGIN_UPDATE_BATCH_LOCKED: TypedStatement = TypedStatement::new(
    "claims_begin_update_batch_locked",
    begin_update_batch!(with_locked_entries!("$1"), entries_are_locked!()),
    &[
        ParameterType::UuidArray,
        ParameterType::Int8Array,
        ParameterType::UuidArray,
        ParameterType::Int4,
    ],
);

static READ_ATTEMPT_QUEUE_FOR_CLASSIFY: TypedStatement = TypedStatement::new(
    "claims_read_attempt_queue_for_classify",
    "SELECT \
         q.task_run_id, \
         q.worker_id, \
         q.claim_generation, \
         q.state, \
         q.due_at, \
         q.lease_until, \
         q.begun_at, \
         q.deadline, \
         q.stop_cause, \
         q.stop_requested_at, \
         perennial.perennial_now() AS db_now, \
         perennial.perennial_clock_timestamp() AS db_clock \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) \
     ORDER BY q.task_run_id",
    &[ParameterType::UuidArray],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "claims_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

/// Parks a claimed step attempt whose workflow run is stopped, and gives back the test
/// that it was sent alone for: the row of the task name first, the permit last. The begin holds
/// `S(R)` of the run, so the time is read under the lock.
static PARK_CLAIMED_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_park_claimed_attempt",
    "WITH prev AS ( \
         SELECT q.task_run_id, q.task_name_id, q.sent_alone, q.route_id, q.queue_stripe, \
                q.cluster_stripe \
         FROM perennial.perennial_attempt_queue q \
         WHERE q.task_run_id = $1 \
           AND q.worker_id = $2 \
           AND q.claim_generation = $3 \
           AND q.state = 2 \
         FOR UPDATE \
     ), \
     parked AS ( \
         UPDATE perennial.perennial_attempt_queue q \
         SET state = 4, \
             parked_at = perennial.perennial_clock_timestamp(), \
             sent_alone = NULL, \
             worker_id = NULL, \
             claim_generation = NULL, \
             claimed_at = NULL, \
             lease_until = NULL, \
             queue_stripe = NULL, \
             cluster_stripe = NULL \
         FROM prev \
         WHERE q.task_run_id = prev.task_run_id \
         RETURNING prev.task_run_id, prev.task_name_id, prev.sent_alone, prev.route_id, \
                   prev.queue_stripe, prev.cluster_stripe \
     ) \
     SELECT \
         p.route_id, \
         CASE WHEN p.sent_alone IS NOT NULL THEN perennial.perennial_give_back_sent_alone( \
             ARRAY[p.task_name_id], ARRAY[p.task_run_id], ARRAY[p.sent_alone]) END, \
         perennial.perennial_return_attempt_permits(p.route_id, p.queue_stripe, p.cluster_stripe) \
     FROM parked p",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static END_BEGIN_DEADLINE_PASSED: TypedStatement = TypedStatement::new(
    "claims_end_begin_deadline_passed",
    "SELECT write_status, ended_at \
     FROM perennial.perennial_end_task_run( \
         p_task_run_id => $1, \
         p_retention_class_id => $2, \
         p_ended_by => 5::smallint, \
         p_outcome => 4::smallint, \
         p_worker_id => $3, \
         p_claim_generation => $4, \
         p_error_code => 'DEADLINE_PASSED_BEFORE_ATTEMPT' \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static END_BEGIN_RUN_ENDING: TypedStatement = TypedStatement::new(
    "claims_end_begin_run_ending",
    "SELECT write_status, ended_at \
     FROM perennial.perennial_end_task_run( \
         p_task_run_id => $1, \
         p_retention_class_id => $2, \
         p_ended_by => 4::smallint, \
         p_outcome => 3::smallint, \
         p_error_code => 'CANCELLED_BY_WORKFLOW_ENDING' \
     )",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static CALL_RELEASE_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_release_attempt",
    "SELECT perennial.perennial_release_attempt( \
         $1, \
         $2, \
         $3, \
         CASE WHEN $4::bigint IS NULL THEN NULL ELSE ($4::bigint::float8 * interval '1 microsecond') END \
     ) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static CALL_SEND_ATTEMPTS_ALONE: TypedStatement = TypedStatement::new(
    "claims_send_attempts_alone",
    "SELECT task_run_id, outcome FROM perennial.perennial_send_attempts_alone($1, $2, $3)",
    &[
        ParameterType::UuidArray,
        ParameterType::Int4,
        ParameterType::Int8Array,
    ],
);

static CALL_RELEASE_ATTEMPT_TO_ISOLATED_ROUTE: TypedStatement = TypedStatement::new(
    "claims_release_attempt_to_isolated_route",
    "SELECT perennial.perennial_release_attempt_to_isolated_route($1, $2, $3) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static CALL_RELEASE_BEGUN_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_release_begun_attempt",
    "SELECT perennial.perennial_release_begun_attempt($1, $2, $3) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static CALL_RELEASE_UNREACHED_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_release_unreached_attempt",
    "SELECT perennial.perennial_release_unreached_attempt( \
         $1, \
         $2, \
         $3, \
         CASE WHEN $4::bigint IS NULL THEN NULL ELSE ($4::bigint::float8 * interval '1 microsecond') END \
     ) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static CALL_RENEW_ATTEMPT_LEASES: TypedStatement = TypedStatement::new(
    "claims_renew_attempt_leases",
    "SELECT perennial.perennial_renew_attempt_leases( \
         $1, \
         $2::uuid[], \
         $3::bigint[], \
         ($4::bigint::float8 * interval '1 microsecond') \
     ) AS renewed",
    &[
        ParameterType::Int4,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
        ParameterType::Int8,
    ],
);

static POLL_ATTEMPT_STOP_STATES: TypedStatement = TypedStatement::new(
    "claims_poll_attempt_stop_states",
    "SELECT \
         q.task_run_id, \
         q.worker_id, \
         q.claim_generation, \
         q.state, \
         q.stop_cause, \
         q.stop_requested_at \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

// ---------------------------------------------------------------------------
// Public domain types
// ---------------------------------------------------------------------------

/// Error returned when constructing [`SkippedTaskNameIds`] above [`MAX_SKIPPED_TASK_NAME_IDS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("too many skipped task name ids: got {count}, maximum is {MAX_SKIPPED_TASK_NAME_IDS}")]
pub struct TooManySkippedTaskNames {
    pub count: usize,
}

/// Deduplicated, sorted list of `task_name_id`s skipped by a worker claim pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkippedTaskNameIds {
    ids: Vec<i32>,
}

impl SkippedTaskNameIds {
    /// Empty skip list.
    #[cfg(any(test, feature = "test-support"))]
    pub fn none() -> Self {
        Self { ids: Vec::new() }
    }

    /// Build a bounded, sorted, deduplicated skip list.
    pub fn from_ids(ids: impl IntoIterator<Item = i32>) -> Result<Self, TooManySkippedTaskNames> {
        let mut unique: BTreeSet<i32> = BTreeSet::new();
        for id in ids {
            unique.insert(id);
        }
        if unique.len() > MAX_SKIPPED_TASK_NAME_IDS {
            return Err(TooManySkippedTaskNames {
                count: unique.len(),
            });
        }
        Ok(Self {
            ids: unique.into_iter().collect(),
        })
    }

    pub fn as_slice(&self) -> &[i32] {
        &self.ids
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn len(&self) -> usize {
        self.ids.len()
    }
}

/// One registered attempt claim route eligible for a claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimRouteInput {
    pub route_id: i32,
    pub queue_id: i16,
    pub queue_priority: i16,
    pub execution_mode: ExecutionMode,
}

/// Parameters for one [`claim_attempts`] transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimAttemptsRequest {
    /// The worker that claims. A registration that the database lost claims nothing.
    pub registration: WorkerRegistration,
    pub routes: Vec<ClaimRouteInput>,
    pub limit: ClaimLimit,
    pub lease: Duration,
    pub skipped_task_name_ids: SkippedTaskNameIds,
    /// The task runs whose earlier attempt the claiming worker still holds
    /// (dispatched, until its end is written and its run is forgotten). The
    /// claim skips their entries: the end write of an attempt that retries
    /// commits the next attempt of the same run, due at once when its retry
    /// interval is zero, and a doorbell for its route, before the worker
    /// forgets the earlier attempt; a run has at most one attempt held by one
    /// worker. A skipped entry stays due for every worker. Bounded by the
    /// attempts that the worker holds.
    pub runs_held_by_worker: Vec<Uuid>,
}

/// Why a claim moved an attempt to the `ISOLATED` route
/// (`perennial_attempt_queue.sent_alone`, written by `perennial_send_attempts_alone`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SentAlone {
    /// It did not: the attempt is on the route that its send, its retry or its
    /// declaration gave it.
    NotSent,
    /// Its task was on test, and this attempt is one of the tests.
    Test,
    /// Its task runs alone, and this attempt counts toward the end of that.
    Counted,
}

impl SentAlone {
    /// The value of the stored code; `None` for a code that the schema does not
    /// hold. Pure.
    pub const fn from_db_code(code: Option<i16>) -> Option<Self> {
        match code {
            None => Some(Self::NotSent),
            Some(1) => Some(Self::Test),
            Some(2) => Some(Self::Counted),
            Some(_) => None,
        }
    }

    /// Whether the attempt must run in a child process that ran nothing before:
    /// only there a crash names its author with certainty. Pure.
    pub const fn needs_fresh_process(self) -> bool {
        match self {
            Self::NotSent => false,
            Self::Test | Self::Counted => true,
        }
    }
}

/// Where the attempts of the task of a claimed attempt run, as the claim read it from
/// the row of the task name (`perennial_task_names.placement`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimedPlacement {
    /// On the seats of its declared mode: nothing is known against the task.
    SharesProcess,
    /// The task is on test, and no more of its attempts make a test now: it owes none, or
    /// enough are open.
    BesideItsTests,
    /// The task is on test, and this attempt can make a test.
    OwesTest,
    /// The engine found that the task ends or blocks its process.
    FoundCulprit,
    /// An operator set the task alone.
    SetByOperator,
}

impl ClaimedPlacement {
    /// The value of the code `task_placement` of the claim statement; `None` for a code that
    /// the statement does not answer. Pure.
    pub const fn from_answer(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::SharesProcess),
            2 => Some(Self::BesideItsTests),
            3 => Some(Self::OwesTest),
            4 => Some(Self::FoundCulprit),
            5 => Some(Self::SetByOperator),
            _ => None,
        }
    }

    /// Whether an attempt on a shared route goes to [`send_attempts_alone`]. Pure.
    pub const fn leaves_shared_route(self) -> bool {
        match self {
            Self::SharesProcess | Self::BesideItsTests => false,
            Self::OwesTest | Self::FoundCulprit | Self::SetByOperator => true,
        }
    }

    /// Whether an attempt on the `ISOLATED` route, for example the retry of a lost attempt,
    /// needs a child process that ran nothing before. Its crash proves the task only there. An
    /// operator's placement needs no proof. Pure.
    pub const fn needs_proof_of_a_crash(self) -> bool {
        match self {
            Self::SharesProcess | Self::SetByOperator => false,
            Self::BesideItsTests | Self::OwesTest | Self::FoundCulprit => true,
        }
    }
}

/// One claimed attempt row returned by [`claim_attempts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedAttempt {
    pub task_run_id: Uuid,
    pub workflow_run_id: Option<Uuid>,
    pub limit_key_digest: Option<Uuid>,
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
    pub claim_generation: i64,
    pub deadline: Option<DateTime<Utc>>,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub task_name_id: i32,
    pub task_name: String,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
    pub attempt: i16,
    pub claims: i16,
    pub origin: i16,
    pub suspect_count: i16,
    pub sent_alone: SentAlone,
    pub placement: ClaimedPlacement,
    pub retention_class_id: i16,
    pub queue_stripe: Option<i16>,
    pub cluster_stripe: Option<i16>,
}

/// Outcome of one [`claim_attempts`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimAttemptsOutcome {
    pub claimed: Vec<ClaimedAttempt>,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    pub left: LeftInRoutes,
}

/// One registered wake-up claim route eligible for a wake-up claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpClaimRouteInput {
    pub route_id: i32,
    pub workflow_version_id: i32,
    pub queue_id: i16,
    pub queue_priority: i16,
    pub execution_mode: ExecutionMode,
}

/// Parameters for one [`claim_wake_ups`] transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimWakeUpsRequest {
    /// The worker that claims. A registration that the database lost claims nothing.
    pub registration: WorkerRegistration,
    pub routes: Vec<WakeUpClaimRouteInput>,
    pub limit: ClaimLimit,
    /// The runs whose earlier wake-up the claiming worker still holds (on a
    /// seat, waiting for a seat, kept for a fresh confirmation, or claimed
    /// and waiting for its fresh child). The claim skips their entries: the
    /// end of a held wake-up can reach the database (the child's commit, a
    /// release at a child exit) before the worker settles it, and a run has
    /// at most one wake-up held by one worker. A skipped entry stays due
    /// for every worker. Bounded by the wake-ups that the worker holds.
    pub runs_held_by_worker: Vec<Uuid>,
}

/// One claimed wake-up entry returned by [`claim_wake_ups`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedWakeUp {
    pub workflow_run_id: Uuid,
    pub limit_key_digest: Option<Uuid>,
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub claim_generation: i64,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub workflow_version: i16,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
    pub retention_class_id: i16,
    pub queue_stripe: Option<i16>,
    pub cluster_stripe: Option<i16>,
}

/// Outcome of one [`claim_wake_ups`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimWakeUpsOutcome {
    pub claimed: Vec<ClaimedWakeUp>,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
    pub left: LeftInRoutes,
}

use perennial_core_db::db::retention_class_cache::RetentionClassMeta;

/// The key of the pre-begin read of one claimed attempt: its task run, the
/// retention class of the task run's rows, and the attempt number that the
/// claim took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskRunInputKey {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub attempt: i16,
    /// The workflow run that owns the task run, as the claim read it.
    pub workflow_run_id: Option<Uuid>,
}

impl TaskRunInputKey {
    /// The key of the claimed attempt `claimed`. Pure.
    pub fn of_claimed(claimed: &ClaimedAttempt) -> Self {
        Self {
            task_run_id: claimed.task_run_id,
            retention_class_id: claimed.retention_class_id,
            attempt: claimed.attempt,
            workflow_run_id: claimed.workflow_run_id,
        }
    }
}

/// The attempts that a claimed attempt replaces, as their superseded
/// attempt rows store them: the stored fact that decides the fresh-process
/// rule of a retry on any worker, also after a worker restart. The probe
/// walks back over the worker losses (seat end 10), newest first, at most
/// [`FRESH_RULE_PROBE_DEPTH`] rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacedAttempt {
    /// The claimed attempt is attempt 1: it replaces no attempt.
    FirstAttempt,
    /// The newest attempt before it that did not end with a worker loss
    /// ended on its seat with `seat_end`.
    Ended { seat_end: SeatEndCode },
    /// Every attempt before it ended with a worker loss: none gives a
    /// verdict on a child process.
    OnlyWorkerLosses,
    /// The probe read [`FRESH_RULE_PROBE_DEPTH`] attempts before it, all
    /// worker losses, and older attempts remain: the rule fails closed.
    ProbeBoundReached,
}

impl ReplacedAttempt {
    /// Whether the claimed attempt runs alone in a fresh isolated child as
    /// a fresh-process confirmation: the walk found an attempt lost in a
    /// reused child process that held only it (seat end 16), or it reached
    /// its bound with worker losses only. Pure.
    pub fn needs_fresh_process_confirmation(self) -> bool {
        match self {
            Self::FirstAttempt | Self::OnlyWorkerLosses => false,
            Self::Ended { seat_end } => seat_end == SeatEndCode::LostInReusedChildProcess,
            Self::ProbeBoundReached => true,
        }
    }

    /// The replaced attempts of the claimed attempt `attempt` of
    /// `task_run_id`, from the rows that the probe of its superseded
    /// attempt rows read, newest first: their attempts and their seat ends
    /// (`None`: no row). Pure.
    ///
    /// Errors: an attempt after the first with a missing superseded row of an
    /// attempt before it (every retry writes that row in the end that wrote
    /// the retry), a row for attempt 1, or a seat end outside its CHECK.
    fn of_probe(
        task_run_id: Uuid,
        attempt: i16,
        attempts: Option<Vec<i16>>,
        seat_ends: Option<Vec<i16>>,
    ) -> Result<Self, ContractBreach> {
        let rows = probed_rows(task_run_id, attempts, seat_ends)?;
        match (attempt, rows) {
            (1, None) => Ok(Self::FirstAttempt),
            (1, Some(rows)) => Err(ContractBreach::impossible(
                attempt_of(task_run_id, attempt),
                format!("it is the first and reads the superseded attempt rows {rows:?}"),
            )),
            (_, rows) => {
                let seat_ends =
                    contiguous_seat_ends(task_run_id, attempt, rows.unwrap_or_default())?;
                let older = match attempt - 1 > FRESH_RULE_PROBE_DEPTH {
                    true => OlderRows::MayRemain,
                    false => OlderRows::NoneLeft,
                };
                Ok(match walk_back(&seat_ends, older) {
                    FreshRuleWalk::Decided { seat_end } => Self::Ended { seat_end },
                    FreshRuleWalk::OnlyWorkerLosses => Self::OnlyWorkerLosses,
                    FreshRuleWalk::BoundReached => Self::ProbeBoundReached,
                })
            }
        }
    }
}

/// The attempt `attempt` of `task_run_id` as the subject of a breach. Pure.
fn attempt_of(task_run_id: Uuid, attempt: i16) -> String {
    format!("attempt {attempt} of task run {task_run_id}")
}

/// The rows of the probe of `task_run_id`: each attempt with its stored
/// seat end, newest first (`None`: no row). Pure.
///
/// Errors: the two aggregates of one probe disagree, and both come from the
/// same rows.
fn probed_rows(
    task_run_id: Uuid,
    attempts: Option<Vec<i16>>,
    seat_ends: Option<Vec<i16>>,
) -> Result<Option<Vec<(i16, i16)>>, ContractBreach> {
    match (attempts, seat_ends) {
        (None, None) => Ok(None),
        (Some(attempts), Some(seat_ends)) if attempts.len() == seat_ends.len() => {
            Ok(Some(attempts.into_iter().zip(seat_ends).collect()))
        }
        (attempts, seat_ends) => Err(ContractBreach::impossible(
            format!("the probe of the superseded attempts of task run {task_run_id}"),
            format!("it answered the attempts {attempts:?} with the seat ends {seat_ends:?}"),
        )),
    }
}

/// The seat ends of `rows`, the superseded attempts before the claimed
/// attempt `attempt` of `task_run_id`, newest first. Pure.
///
/// Errors: `rows` are not exactly the attempts `attempt − 1` down to the
/// bound of the probe (a missing row), or a seat end is outside its CHECK.
fn contiguous_seat_ends(
    task_run_id: Uuid,
    attempt: i16,
    rows: Vec<(i16, i16)>,
) -> Result<Vec<SeatEndCode>, ContractBreach> {
    let reach = (attempt - 1).min(FRESH_RULE_PROBE_DEPTH);
    let expected_len = usize::try_from(reach.max(0)).unwrap_or(0);
    let contiguous = rows.len() == expected_len
        && rows.iter().enumerate().all(|(offset, &(before, _))| {
            i16::try_from(offset).is_ok_and(|delta| before == attempt - 1 - delta)
        });
    if !contiguous {
        let expected: Vec<i16> = (attempt - reach..attempt).rev().collect();
        let read: Vec<i16> = rows.iter().map(|(before, _)| *before).collect();
        return Err(ContractBreach::impossible(
            attempt_of(task_run_id, attempt),
            format!("it reads superseded attempt rows of attempts {read:?}, not {expected:?}"),
        ));
    }
    let mut out = Vec::with_capacity(rows.len());
    for (before, code) in rows {
        let seat_end = SeatEndCode::from_db_code(code).ok_or_else(|| {
            let superseded = format!("superseded {}", attempt_of(task_run_id, before));
            ContractBreach::outside_its_set(superseded, "seat end", code)
        })?;
        out.push(seat_end);
    }
    Ok(out)
}

/// Input and execution metadata loaded from `perennial_task_runs` before `begin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunInputRow {
    pub task_run_id: Uuid,
    /// The attempt that the claimed attempt replaces.
    pub replaced_attempt: ReplacedAttempt,
    pub retention_class_id: i16,
    pub input: Vec<u8>,
    pub options_id: i32,
    pub options_encoded: Vec<u8>,
    pub max_attempts: i16,
    pub deadline_scope: Option<i16>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The rerun epoch, the origin and the root origin of the task run.
    pub lineage: AttemptLineage,
    pub step_seq: Option<i32>,
    pub invocation: i16,
    pub workflow_run_id: Option<Uuid>,
    /// The codec root of the task run's tree
    /// ([`perennial_core_model::core::value_codec::value_tree_root`]): the root workflow run
    /// of its owning workflow run, or its rerun chain root, or itself.
    pub tree_root: CodecRoot,
    /// The idempotency key of the task run, for its end.
    pub key: RunKey,
    /// The name of the schedule that fired the task run (origin 2): its
    /// stored input is under the schedule's synthetic codec root.
    pub schedule_name: Option<String>,
}

/// Result of [`read_task_run_inputs`] over a batch of `(task_run_id, retention_class_id)` pairs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskRunInputReadOutcome {
    pub found: HashMap<Uuid, TaskRunInputRow>,
    pub missing_leaves: HashMap<Uuid, String>,
    pub absent: Vec<Uuid>,
}

/// Input item for [`begin_attempt_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginAttemptItem {
    pub task_run_id: Uuid,
    pub claim_generation: i64,
    pub retention_class_id: i16,
    pub origin: i16,
    pub attempt: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub deadline_scope: Option<i16>,
    pub workflow_run_id: Option<Uuid>,
    pub run_limit_id: Option<i32>,
    pub limit_key_digest: Option<Uuid>,
}

impl BeginAttemptItem {
    /// The partition geometry of the retention class of the task run, from the
    /// classes that the begin loaded. Pure.
    ///
    /// Errors: the class has no registry row.
    fn registered_class(
        &self,
        class_meta: &HashMap<i16, RetentionClassMeta>,
    ) -> Result<RetentionClassMeta, ContractBreach> {
        registered_class(
            class_meta,
            self.retention_class_id,
            format_args!("task run {}", self.task_run_id),
        )
    }

    /// The workflow run that owns this step attempt. Pure.
    ///
    /// Errors: the item names none.
    fn owner_of_step(&self) -> Result<Uuid, ContractBreach> {
        self.workflow_run_id.ok_or_else(|| {
            ContractBreach::fact_missing(
                format!("the step task run {}", self.task_run_id),
                "workflow run",
            )
        })
    }

    /// Builds a [`BeginAttemptItem`] from a [`ClaimedAttempt`] and optional `deadline_scope`.
    pub fn from_claimed(claimed: &ClaimedAttempt, deadline_scope: Option<i16>) -> Self {
        Self {
            task_run_id: claimed.task_run_id,
            claim_generation: claimed.claim_generation,
            retention_class_id: claimed.retention_class_id,
            origin: claimed.origin,
            attempt: claimed.attempt,
            deadline: claimed.deadline,
            deadline_scope,
            workflow_run_id: claimed.workflow_run_id,
            run_limit_id: claimed.run_limit_id,
            limit_key_digest: claimed.limit_key_digest,
        }
    }

    fn clears_deadline_on_begin(&self) -> bool {
        self.attempt == 1
            && self.deadline.is_some()
            && self.deadline_scope == Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT)
    }

    fn is_group_b(&self) -> bool {
        self.origin == ORIGIN_WORKFLOW_STEP
    }
}

/// Stop facts present when an attempt is already in `state = 5` (stop requested).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopRequestFacts {
    pub stop_cause: AttemptStopCause,
    pub stop_requested_at: DateTime<Utc>,
}

/// The stop cause `code` of attempt `task_run_id` in state 5, as `statement`
/// read it. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming the attempt for a code outside
/// the CHECK `perennial_attempt_queue_stop_by_state` (3, 4, 6, 7).
fn stop_cause_of(
    statement: &'static str,
    task_run_id: Uuid,
    code: i16,
) -> Result<AttemptStopCause, RowDecodeError> {
    AttemptStopCause::from_db_code(code).ok_or_else(|| RowDecodeError::Shape {
        statement,
        reason: format!(
            "attempt {task_run_id} in state 5 has the stop cause {code}, no stop cause"
        ),
    })
}

/// What the end statement `perennial_end_task_run` answered to a begin that
/// owes an end (the deadline passed, or the owning run is ending).
#[derive(Debug, Clone, PartialEq, Eq)]
enum BeginEndWrite {
    /// The end row is written (`APPLIED`) or was written before
    /// (`ALREADY_APPLIED`); it ended at `ended_at`.
    Ended { ended_at: DateTime<Utc> },
    /// `LOST_CLAIM`: another worker or generation owns the entry, or it is gone.
    LostClaim,
    /// `SOURCE_STATE_CONFLICT`: the task run is in a state that forbids this end.
    SourceStateConflict,
    /// `TASK_ABSENT`: no task run and no end row exist for the id.
    TaskAbsent,
}

impl BeginEndWrite {
    /// True when the answer is an end row of this item, so a notice is owed.
    fn owes_notice(&self) -> bool {
        match self {
            Self::Ended { .. } => true,
            Self::LostClaim | Self::SourceStateConflict | Self::TaskAbsent => false,
        }
    }

    /// The per-item outcome of the answer. `ended` builds the outcome of an
    /// end that was written (`DeadlinePassed` or `RunEnding`, by the case).
    fn into_outcome(
        self,
        ended: impl FnOnce(DateTime<Utc>) -> BeginAttemptOutcome,
    ) -> BeginAttemptOutcome {
        match self {
            Self::Ended { ended_at } => ended(ended_at),
            Self::LostClaim => BeginAttemptOutcome::LostClaim,
            Self::SourceStateConflict => BeginAttemptOutcome::SourceStateConflict,
            Self::TaskAbsent => BeginAttemptOutcome::TaskAbsent,
        }
    }
}

/// Reads the `write_status` and `ended_at` that `perennial_end_task_run`
/// answered for one item. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` for a status that is
/// none of the five the function writes (`APPLIED`, `ALREADY_APPLIED`,
/// `LOST_CLAIM`, `SOURCE_STATE_CONFLICT`, `TASK_ABSENT`), and for an
/// `APPLIED` or `ALREADY_APPLIED` status that carries no `ended_at`.
fn begin_end_write_of(
    statement: &'static str,
    status: &str,
    ended_at: Option<DateTime<Utc>>,
) -> Result<BeginEndWrite, RowDecodeError> {
    match (status, ended_at) {
        ("APPLIED" | "ALREADY_APPLIED", Some(ended_at)) => Ok(BeginEndWrite::Ended { ended_at }),
        ("APPLIED" | "ALREADY_APPLIED", None) => Err(RowDecodeError::Shape {
            statement,
            reason: format!("perennial_end_task_run answered {status} and no ended_at"),
        }),
        ("LOST_CLAIM", _) => Ok(BeginEndWrite::LostClaim),
        ("SOURCE_STATE_CONFLICT", _) => Ok(BeginEndWrite::SourceStateConflict),
        ("TASK_ABSENT", _) => Ok(BeginEndWrite::TaskAbsent),
        (other, _) => Err(RowDecodeError::Shape {
            statement,
            reason: format!("unexpected perennial_end_task_run write_status {other:?}"),
        }),
    }
}

/// Exact per-item reconciliation outcome of [`begin_attempt_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginAttemptOutcome {
    /// Transitioned `state = 2 -> 3` in this transaction.
    Begun {
        begun_at: DateTime<Utc>,
        effective_deadline: Option<DateTime<Utc>>,
    },
    /// Already in `state = 3` or `state = 5` under the same `(worker_id, claim_generation)`.
    ///
    /// When `stop_requested` is `None`, the previous `begin` committed and its reply
    /// was lost — the parent dispatches to a child. When `stop_requested` is `Some`,
    /// the attempt was cancelled before launch — the parent skips child dispatch and
    /// finalizes directly with `ended_how = 20`.
    AlreadyBegun {
        begun_at: DateTime<Utc>,
        effective_deadline: Option<DateTime<Utc>>,
        stop_requested: Option<StopRequestFacts>,
    },
    /// Claim was lost to another worker/generation or row disappeared without an end row.
    LostClaim,
    /// The end statement answered `SOURCE_STATE_CONFLICT`: the task run is in
    /// a state that forbids the end that the begin owed (the claim fence
    /// holds, so the state is none that a claim allows). Nothing was written.
    SourceStateConflict,
    /// The end statement answered `TASK_ABSENT`: no task run and no end row
    /// exist for the id. Nothing was written.
    TaskAbsent,
    /// Attempt row was already removed and its terminal row exists in `perennial_task_run_ends`.
    AlreadyEnded {
        ended_at: DateTime<Utc>,
        outcome: i16,
        ended_by: i16,
    },
    /// Target partitioned leaf relation does not exist (`to_regclass IS NULL` / `42P01`).
    MissingLeaf { leaf_name: String },
    /// Claim lease had expired before `begin`; released back to `state = 1` in this tx.
    LeaseExpired,
    /// Claim lease is live but `due_at > perennial_now()` (e.g., probation retry waiting).
    NotDue { due_at: DateTime<Utc> },
    /// Deadline passed before `begin`; ended via `perennial_end_task_run` (`ended_by = 5`).
    DeadlinePassed { ended_at: DateTime<Utc> },
    /// Owning workflow run is paused (`state = 2`); parked (`state = 4`) with permits returned.
    RunPaused,
    /// Owning workflow run is quarantined (`state IN (3, 6)`); parked (`state = 4`) with permits returned.
    RunQuarantined,
    /// Owning workflow run is ending or ended (`state IN (4, 5, 7, 8, 9, 10)`); ended (`ended_by = 4`).
    RunEnding { ended_at: DateTime<Utc> },
}

/// Batch result of [`begin_attempt_batch`].
///
/// `outcomes` holds the attempts that the batch begun and the ones that it
/// classified. `unbegun` states whether every other attempt has an outcome.
#[derive(Debug)]
pub struct BeginBatchResult {
    pub outcomes: HashMap<Uuid, BeginAttemptOutcome>,
    pub unbegun: UnbegunClassification,
}

impl Default for BeginBatchResult {
    fn default() -> Self {
        Self {
            outcomes: HashMap::new(),
            unbegun: UnbegunClassification::Complete,
        }
    }
}

/// What became of the attempts that the batch did not finish.
#[derive(Debug)]
pub enum UnbegunClassification {
    /// Every attempt of the batch has an outcome in `outcomes`.
    Complete,
    /// One or more groups did not finish (either Group A's classification of
    /// unbegun attempts failed after its update committed, or Group B failed
    /// after Group A committed). Every attempt listed in these failures has no
    /// outcome, and its entry is claimed or begun: the failed transaction can
    /// have committed when its reply was lost. The same begin sent again
    /// tells. The attempts that began stay in `outcomes`.
    Failed(Vec<UnbegunClassificationFailure>),
}

impl UnbegunClassification {
    /// The failures of the batch; none when every attempt has an outcome.
    /// Pure.
    pub fn into_failures(self) -> Vec<UnbegunClassificationFailure> {
        match self {
            Self::Complete => Vec::new(),
            Self::Failed(failures) => failures,
        }
    }

    fn push_failure(&mut self, failure: UnbegunClassificationFailure) {
        match self {
            Self::Complete => *self = Self::Failed(vec![failure]),
            Self::Failed(failures) => failures.push(failure),
        }
    }
}

/// The failed classification of the unbegun attempts of a batch.
#[derive(Debug)]
pub struct UnbegunClassificationFailure {
    /// The attempts that have no outcome.
    pub not_classified: Vec<Uuid>,
    /// Why the classification failed.
    pub cause: BrokerError,
}

/// The result of the begin of one group of a batch.
struct GroupBegun {
    outcomes: HashMap<Uuid, BeginAttemptOutcome>,
    emitted_notices: bool,
    unbegun: UnbegunClassification,
}

impl GroupBegun {
    fn complete(outcomes: HashMap<Uuid, BeginAttemptOutcome>, emitted_notices: bool) -> Self {
        Self {
            outcomes,
            emitted_notices,
            unbegun: UnbegunClassification::Complete,
        }
    }
}

/// Outcome of [`release_attempt`] and of [`release_attempt_to_isolated_route`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseAttemptOutcome {
    Released,
    SourceStateConflict,
    LostClaim,
    TaskAbsent,
}

/// Outcome of one claim of [`send_attempts_alone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendAloneOutcome {
    /// The task owes no test any more and shares a process: nothing changed, and
    /// the worker still holds the claim.
    Shares,
    /// The claim ended, as this release says.
    Ended(ReleaseAttemptOutcome),
}

/// Outcome of [`release_begun_attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseBegunAttemptOutcome {
    /// The attempt went back to waiting (`state = 1`): same attempt number, no
    /// retry used, no end row written.
    Released,
    /// A stop request reached the attempt (`state = 5`): it stays, and its end
    /// is owed with the stopper's cause.
    StopRequested,
    /// The row is owned by this worker and generation in a state that is
    /// neither begun nor stop requested.
    SourceStateConflict,
    /// The row is owned by another worker or generation.
    LostClaim,
    /// No row of the task run: it ended.
    TaskAbsent,
}

/// When an attempt that [`release_unreached_attempt`] released is due again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseDue {
    /// At its due time, as before its claim: any worker may claim it at once.
    AtOnce,
    /// Not before this time after the release (above zero).
    After(Duration),
}

/// Outcome of [`release_unreached_attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseUnreachedAttemptOutcome {
    /// The attempt went back to waiting (`state = 1`): the same attempt number,
    /// no row that says that it began.
    Released,
    /// A stop request reached the begun attempt (`state = 5`): it stays, and
    /// its end is owed with the stopper's cause.
    StopRequested,
    /// The row is owned by another worker or generation, or by none.
    LostClaim,
    /// No row of the task run: it ended.
    TaskAbsent,
}

/// Observed state of a live attempt polled for cancel/stop routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStopState {
    /// Still owned by this `(worker_id, claim_generation)` and running (`state = 3`).
    Running,
    /// Still owned by this `(worker_id, claim_generation)` with stop requested (`state = 5`).
    StopRequested(StopRequestFacts),
    /// Still owned by this `(worker_id, claim_generation)` in `state = 2` (claimed not begun).
    ClaimedNotBegun,
    /// Row absent or owned by a different worker/generation.
    ClaimLost,
}

// ---------------------------------------------------------------------------
// Leaf naming helpers
// ---------------------------------------------------------------------------

/// Copy partition key for grouping rows that belong to the same leaf table
/// without allocating leaf-name strings per item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct LeafKey {
    pub retention_class_id: i16,
    pub lower_date: Option<NaiveDate>,
}

/// Computes the copyable [`LeafKey`] for `id` in `table` (`perennial_task_runs`,
/// `perennial_task_run_ends`, or `perennial_workflow_runs`).
pub(super) fn leaf_key_of(
    table: &str,
    id: Uuid,
    retention_class_id: i16,
    meta: RetentionClassMeta,
) -> Result<LeafKey, BrokerError> {
    let lower_date = match meta {
        RetentionClassMeta::Forever => None,
        RetentionClassMeta::Period { leaf_days } => {
            let birth = uuid_time_birth_at(id).ok_or_else(|| {
                ContractBreach::does_not_decode(
                    format!("the id {id} of a row of {table}"),
                    "it is neither a UUIDv7 nor an engine UUIDv8, so it has no birth time",
                )
            })?;
            let (lower_date, _) = aligned_range_for_date(birth.date_naive(), leaf_days);
            Some(lower_date)
        }
    };
    Ok(LeafKey {
        retention_class_id,
        lower_date,
    })
}

/// Formats the leaf table identifier for `key` in `table`.
pub(super) fn leaf_name_of_key(table: &str, key: LeafKey) -> Result<String, BrokerError> {
    let ident = match key.lower_date {
        None => class_partition_name(table, key.retention_class_id)?,
        Some(lower_date) => period_leaf_name(table, key.retention_class_id, lower_date)?,
    };
    Ok(ident.as_str().to_owned())
}

/// Computes the exact leaf table name for `id` in `table` (`perennial_task_runs`,
/// `perennial_task_run_ends`, or `perennial_workflow_runs`).
///
/// Uses [`uuid_time_birth_at`] so both client UUIDv7 and engine-minted UUIDv8 ids
/// map cleanly to their birth leaf.
pub fn retention_leaf_name(
    table: &str,
    id: Uuid,
    retention_class_id: i16,
    meta: RetentionClassMeta,
) -> Result<String, BrokerError> {
    let key = leaf_key_of(table, id, retention_class_id, meta)?;
    leaf_name_of_key(table, key)
}

/// The partition geometry of the retention class `retention_class_id`, which
/// `subject` names, from the classes that a read loaded. Pure.
///
/// Errors: the class has no registry row.
pub fn registered_class(
    class_meta: &HashMap<i16, RetentionClassMeta>,
    retention_class_id: i16,
    subject: impl Display,
) -> Result<RetentionClassMeta, ContractBreach> {
    class_meta
        .get(&retention_class_id)
        .copied()
        .ok_or_else(|| ContractBreach::class_not_registered(subject, retention_class_id))
}

pub fn is_undefined_table(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "42P01"
    )
}

/// The retention classes of `class_ids`: from the cache of the pool, and one
/// read of the classes that it does not hold.
///
/// Errors: the failed read, or a class row outside its contract.
#[compiled_once]
pub async fn load_retention_classes_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, RetentionClassMeta>, BrokerError> {
    let classes = load_classes_on(conn, log, class_ids, deadline).await?;
    Ok(metas_of(&classes))
}

/// As [`load_retention_classes_on`], inside `tx`.
#[compiled_once]
pub async fn load_retention_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, RetentionClassMeta>, BrokerError> {
    let classes = load_classes_in(tx, log, class_ids, deadline).await?;
    Ok(metas_of(&classes))
}

fn metas_of(classes: &HashMap<i16, CachedClass>) -> HashMap<i16, RetentionClassMeta> {
    classes
        .iter()
        .map(|(&id, class)| (id, class.meta))
        .collect()
}

/// The classes of `class_ids` with their family: from the cache of the pool,
/// and one read of the classes that it does not hold.
pub(crate) async fn load_classes_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, CachedClass>, BrokerError> {
    let (mut found, missing) = conn.retention_class_cache().find(class_ids);
    if missing.is_empty() {
        return Ok(found);
    }
    let stmt = LOAD_RETENTION_CLASSES.bind().value(&missing).finish();
    let rows = read_on(conn, log, &stmt, deadline).await?;
    let read = decode_retention_classes(&rows)?;
    conn.retention_class_cache().remember(&read);
    found.extend(read);
    Ok(found)
}

/// As [`load_classes_on`], inside `tx`.
pub(crate) async fn load_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, CachedClass>, BrokerError> {
    let (mut found, missing) = tx.retention_class_cache().find(class_ids);
    if missing.is_empty() {
        return Ok(found);
    }
    let stmt = LOAD_RETENTION_CLASSES.bind().value(&missing).finish();
    let rows = query_in(tx, log, &stmt, deadline).await?;
    let read = decode_retention_classes(&rows)?;
    tx.retention_class_cache().remember(&read);
    found.extend(read);
    Ok(found)
}

/// The classes of the rows of [`LOAD_RETENTION_CLASSES`].
fn decode_retention_classes(
    rows: &[perennial_core_db::db::Row],
) -> Result<Vec<(i16, CachedClass)>, BrokerError> {
    let statement = &LOAD_RETENTION_CLASSES;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let class_id: i16 = column(row, statement, "retention_class_id")?;
        let family_code: i16 = column(row, statement, "family")?;
        let kind: i16 = column(row, statement, "kind")?;
        let leaf_days: Option<i16> = column(row, statement, "leaf_days")?;
        let family = RetentionFamily::from_i16(family_code).map_err(|_| RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("retention class {class_id} has unknown family {family_code}"),
        })?;
        let meta = retention_meta_of(statement.name(), class_id, kind, leaf_days)?;
        out.push((class_id, CachedClass { family, meta }));
    }
    Ok(out)
}

/// The leaf geometry of the class `class_id` of the stored `kind` and
/// `leaf_days`, as the rows of `statement` give them. Pure.
pub(crate) fn retention_meta_of(
    statement: &'static str,
    class_id: i16,
    kind: i16,
    leaf_days: Option<i16>,
) -> Result<RetentionClassMeta, BrokerError> {
    match kind {
        1 => {
            let days = leaf_days
                .and_then(|d| u16::try_from(d).ok())
                .ok_or_else(|| RowDecodeError::Shape {
                    statement,
                    reason: format!(
                        "period retention class {class_id} has invalid leaf_days {leaf_days:?}"
                    ),
                })?;
            Ok(RetentionClassMeta::Period { leaf_days: days })
        }
        2 => Ok(RetentionClassMeta::Forever),
        other => Err(RowDecodeError::Shape {
            statement,
            reason: format!("unknown retention class kind {other}"),
        }
        .into()),
    }
}

/// Keeps in the cache of `pool` the retention class `class_id` of `family`, as `row` of
/// `statement` gives it in the columns `class_kind` and `class_leaf_days`.
///
/// Each read of the registry that gives a call its class gives these columns too. Without them
/// the first send or start of a process does not know whether its class has id ranges, and a
/// transaction writes it in the place of one statement.
///
/// Errors: a kind or a leaf width that no class has.
pub fn remember_class_of_row(
    pool: &CorePool,
    statement: &TypedStatement,
    row: &Row,
    (family, class_id): (RetentionFamily, i16),
) -> Result<(), BrokerError> {
    let kind: i16 = column(row, statement, "class_kind")?;
    let leaf_days: Option<i16> = column(row, statement, "class_leaf_days")?;
    let meta = retention_meta_of(statement.name(), class_id, kind, leaf_days)?;
    pool.retention_class_cache()
        .remember(&[(class_id, CachedClass { family, meta })]);
    Ok(())
}

/// The microseconds of the `label` (a lease or a delay) as an `int8`. Pure.
///
/// Errors: the time is zero, or its microseconds do not fit an `int8`.
fn duration_to_micros_i64(duration: Duration, label: &'static str) -> Result<i64, ContractBreach> {
    let micros = duration.as_micros();
    if micros == 0 {
        return Err(ContractBreach::impossible(
            format!("the {label}"),
            "it is zero",
        ));
    }
    i64::try_from(micros).map_err(|_| {
        ContractBreach::does_not_encode(
            format!("the {label}"),
            format!("{micros} microseconds do not fit an int8"),
        )
    })
}

async fn commit_or_error(tx: Transaction<'_>, deadline: WorkDeadline) -> Result<(), BrokerError> {
    tx.commit(deadline).await.map_err(BrokerError::from)
}

// ---------------------------------------------------------------------------
// 1. Attempt claim (`claim_attempts`)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// 2. Pre-begin leaf-named input read (`read_task_run_inputs`)
// ---------------------------------------------------------------------------

/// Reads task run input bytes and execution options from the exact leaf
/// partition(s) of `perennial_task_runs` before running `begin`, and the seat
/// ends of the attempts that each claimed attempt replaces (one primary
/// key range read of its superseded attempt rows, attempt − 1 down, newest
/// first, at most [`FRESH_RULE_PROBE_DEPTH`] rows, in the leaf of the same
/// period: [`ReplacedAttempt`]).
///
/// Every leaf query names BOTH primary-key columns (`id` and
/// `retention_class_id`; `task_run_id`, the `attempt` range and
/// `retention_class_id` for the superseded rows) so PostgreSQL stays on the
/// leaf primary-key indexes even under `plan_cache_mode =
/// force_generic_plan`: the generic plan probes the task runs leaf by
/// `id = ANY` and reads the superseded leaf by a backward range of its
/// primary key, once per claimed attempt, with no sort. Missing
/// leaves (`42P01`) are reported cleanly per task run in
/// [`TaskRunInputReadOutcome::missing_leaves`], named by the leaf of
/// `perennial_task_runs`: the coverage pass creates and drops the task fact
/// tables of one period together.
///
/// Errors: a failed statement; a row of one key, or its superseded attempt rows,
/// that break their contract ([`BrokerError::ReadContract`]). One broken row
/// refuses the read of every key of the call.
pub async fn read_task_run_inputs(
    pool: &CorePool,
    log: StatementLog,
    keys: &[TaskRunInputKey],
) -> Result<TaskRunInputReadOutcome, BrokerError> {
    if keys.is_empty() {
        return Ok(TaskRunInputReadOutcome::default());
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_RETENTION_CLASSES, deadline).await?;
    let distinct_classes: Vec<i16> = keys
        .iter()
        .map(|key| key.retention_class_id)
        .collect::<BTreeSet<i16>>()
        .into_iter()
        .collect();
    let class_meta = load_retention_classes_on(&mut conn, log, &distinct_classes, deadline).await?;
    let mut outcome = TaskRunInputReadOutcome::default();
    for (leaf, group) in input_keys_by_leaf(keys, &class_meta)? {
        read_task_run_inputs_of_leaf(&mut conn, log, &leaf, &group, deadline, &mut outcome).await?;
    }
    Ok(outcome)
}

/// The two leaves that the pre-begin read of one retention class and
/// period names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InputLeaf {
    retention_class_id: i16,
    task_runs: String,
    superseded_attempts: String,
    /// The leaf of the workflow runs of the same tree range. It exists only
    /// in a workflow retention class; the read names it only for task runs
    /// that a workflow run owns.
    workflow_runs: String,
}

/// `keys` grouped by the leaves of their task runs. Groups by `Copy` [`LeafKey`]
/// first so each distinct leaf formats its three leaf names once instead of
/// once per key. Pure.
fn input_keys_by_leaf(
    keys: &[TaskRunInputKey],
    class_meta: &HashMap<i16, RetentionClassMeta>,
) -> Result<Vec<(InputLeaf, Vec<TaskRunInputKey>)>, BrokerError> {
    let mut by_key: BTreeMap<LeafKey, Vec<TaskRunInputKey>> = BTreeMap::new();
    for key in keys {
        let class = key.retention_class_id;
        let meta = registered_class(
            class_meta,
            class,
            format_args!("task run {}", key.task_run_id),
        )?;
        let leaf_key = leaf_key_of("perennial_task_runs", key.task_run_id, class, meta)?;
        by_key.entry(leaf_key).or_default().push(*key);
    }
    let mut out = Vec::with_capacity(by_key.len());
    for (leaf_key, group) in by_key {
        let leaf = InputLeaf {
            retention_class_id: leaf_key.retention_class_id,
            task_runs: leaf_name_of_key("perennial_task_runs", leaf_key)?,
            superseded_attempts: leaf_name_of_key(
                "perennial_task_run_superseded_attempts",
                leaf_key,
            )?,
            workflow_runs: leaf_name_of_key("perennial_workflow_runs", leaf_key)?,
        };
        out.push((leaf, group));
    }
    Ok(out)
}

/// The statement of the pre-begin read of one leaf: the task run rows of the
/// claimed attempts, with the root of each owning workflow run when `owned`
/// (the owners of the same period are in the leaf `leaf.workflow_runs`). A run
/// whose options row is missing has a row with no options.
///
/// `OFFSET 0` keeps the read of a task run row a lookup by its key for each member
/// of the batch. Without it PostgreSQL makes a plain join of it, and for a batch of
/// unknown length it can choose a nested loop that compares every member with every
/// other.
fn input_read_sql(leaf: &InputLeaf, owned: bool) -> String {
    let (owner_column, owner_join) = match owned {
        true => (
            "w.root_workflow_run_id AS owner_root",
            format!(
                "LEFT JOIN perennial.{workflow_runs} w \
                   ON w.id = t.workflow_run_id AND w.retention_class_id = $2 ",
                workflow_runs = leaf.workflow_runs
            ),
        ),
        false => ("NULL::uuid AS owner_root", String::new()),
    };
    format!(
        "SELECT \
             t.id, \
             c.attempt, \
             t.retention_class_id, \
             t.input, \
             t.options_id, \
             o.options AS options_encoded, \
             t.max_attempts, \
             t.deadline_scope, \
             t.trace_id, \
             t.trace_carrier, \
             t.rerun_root_task_run_id, \
             t.step_seq, \
             t.key_digest, \
             t.invocation, \
             t.workflow_run_id, \
             {origin_columns}, \
             {owner_origin_columns}, \
             {owner_column}, \
             (SELECT sn.name FROM perennial.perennial_schedule_names sn \
              WHERE sn.schedule_name_id = t.schedule_name_id) AS schedule_name, \
             p.attempts AS replaced_attempts, \
             p.seat_ends AS replaced_seat_ends \
         FROM unnest($1::uuid[], $3::int2[]) AS c(id, attempt) \
         CROSS JOIN LATERAL ( \
             SELECT r.* FROM perennial.{task_runs} r \
             WHERE r.id = c.id AND r.retention_class_id = $2 \
             OFFSET 0 \
         ) t \
         LEFT JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
         {owner_join}\
         LEFT JOIN LATERAL ( \
             SELECT pg_catalog.array_agg(s.attempt ORDER BY s.attempt DESC) AS attempts, \
                    pg_catalog.array_agg(s.ended_how ORDER BY s.attempt DESC) AS seat_ends \
             FROM (SELECT s.attempt, s.ended_how FROM perennial.{superseded} s \
                   WHERE s.task_run_id = c.id AND s.retention_class_id = $2 \
                     AND s.attempt BETWEEN c.attempt - $4 AND c.attempt - 1 \
                   ORDER BY s.attempt DESC LIMIT $4) s \
         ) p ON true",
        task_runs = leaf.task_runs,
        superseded = leaf.superseded_attempts,
        origin_columns = lineage::TASK_ORIGIN_COLUMNS,
        owner_origin_columns = lineage::owner_origin_columns(owned),
    )
}

/// Runs the pre-begin read statement `sql` of `leaf` for `ids`. The read
/// runs for each claimed job, so the connection holds it prepared for the
/// leaf ([`query_leaf_on`]): its text is not sent again, and its plan is
/// made once for a connection and a leaf.
async fn run_input_read(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &InputLeaf,
    sql: &str,
    ids: &[Uuid],
    attempts: &[i16],
    deadline: WorkDeadline,
) -> Result<Vec<perennial_core_db::db::Row>, perennial_core_db::db::StatementFailure> {
    read_leaf_on(
        conn,
        log,
        "claims_read_task_run_inputs_leaf",
        sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int2Array,
            ParameterType::Int2,
        ],
        &[
            &ids,
            &leaf.retention_class_id,
            &attempts,
            &FRESH_RULE_PROBE_DEPTH,
        ],
        deadline,
    )
    .await
}

/// Reads the inputs of the claimed attempts `group` of one `leaf` into
/// `outcome`: each found row, each task run with no row, or each task run
/// of a missing leaf. One statement, and one for each distinct root run that
/// owns none of the task runs itself. A statement that fails for a missing leaf is read again with
/// no owner join, to tell the leaf of the task runs from the leaf of the
/// owners: a missing leaf of the task runs is reported in
/// [`TaskRunInputReadOutcome::missing_leaves`], a missing leaf of the owners
/// is a defect of the stored data.
async fn read_task_run_inputs_of_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &InputLeaf,
    group: &[TaskRunInputKey],
    deadline: WorkDeadline,
    outcome: &mut TaskRunInputReadOutcome,
) -> Result<(), BrokerError> {
    let ids: Vec<Uuid> = group.iter().map(|key| key.task_run_id).collect();
    let attempts: Vec<i16> = group.iter().map(|key| key.attempt).collect();
    let owned = group.iter().any(|key| key.workflow_run_id.is_some());
    let sql = input_read_sql(leaf, owned);
    let result = run_input_read(conn, log, leaf, &sql, &ids, &attempts, deadline).await;
    let rows = match result {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return match owned {
                false => {
                    outcome_missing_leaf(outcome, &ids, leaf);
                    Ok(())
                }
                true => {
                    tell_missing_leaf(conn, log, leaf, &ids, &attempts, deadline, outcome).await
                }
            };
        }
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    let mut read = Vec::with_capacity(rows.len());
    for row in &rows {
        let owner = decode_row_owner(row)?;
        let lineage = lineage::read_lineage(
            row,
            owner.task_run_id,
            owner.workflow_run_id,
            owner.step_seq,
            owner.schedule_name.as_deref(),
            owner.root,
        )?;
        read.push((row, owner, lineage));
    }
    let roots = lineage::RootOrigins::of_open_roots(
        conn,
        log,
        (&leaf.workflow_runs, leaf.retention_class_id),
        read.iter().map(|(_, _, lineage)| lineage),
        deadline,
    )
    .await?;
    let mut seen = BTreeSet::new();
    for (row, owner, lineage) in read {
        let parsed = decode_task_run_input_row(row, owner, roots.lineage_of(lineage))?;
        let _first_read = seen.insert(parsed.task_run_id);
        let _replaced = outcome.found.insert(parsed.task_run_id, parsed);
    }
    outcome
        .absent
        .extend(ids.into_iter().filter(|id| !seen.contains(id)));
    Ok(())
}

/// A read with an owner join found a missing leaf: reads again with no join,
/// to tell which leaf is missing.
async fn tell_missing_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &InputLeaf,
    ids: &[Uuid],
    attempts: &[i16],
    deadline: WorkDeadline,
    outcome: &mut TaskRunInputReadOutcome,
) -> Result<(), BrokerError> {
    let plain = input_read_sql(leaf, false);
    match run_input_read(conn, log, leaf, &plain, ids, attempts, deadline).await {
        Ok(_) => Err(ContractBreach::partition_missing(
            format!("a workflow run that owns a task run of {}", leaf.task_runs),
            &leaf.workflow_runs,
        )
        .into()),
        Err(failure) if is_undefined_table(&failure) => {
            outcome_missing_leaf(outcome, ids, leaf);
            Ok(())
        }
        Err(failure) => Err(BrokerError::from(failure)),
    }
}

fn outcome_missing_leaf(outcome: &mut TaskRunInputReadOutcome, ids: &[Uuid], leaf: &InputLeaf) {
    for id in ids {
        outcome.missing_leaves.insert(*id, leaf.task_runs.clone());
    }
}

/// The columns of a pre-begin row that its lineage and its input row both need.
struct RowOwner {
    task_run_id: Uuid,
    workflow_run_id: Option<Uuid>,
    /// The root of the tree of `workflow_run_id`; `None`: no workflow run owns
    /// the task run.
    root: Option<Uuid>,
    step_seq: Option<i32>,
    schedule_name: Option<String>,
}

/// The owner columns of one row of the pre-begin read. Pure.
///
/// Errors: a column that does not decode; an owner with no root in its row.
fn decode_row_owner(row: &perennial_core_db::db::Row) -> Result<RowOwner, BrokerError> {
    let task_run_id: Uuid = decode_unnamed_col(row, "id")?;
    let workflow_run_id: Option<Uuid> = decode_unnamed_col(row, "workflow_run_id")?;
    let owner_root: Option<Uuid> = decode_unnamed_col(row, "owner_root")?;
    let root = match (workflow_run_id, owner_root) {
        (Some(_), Some(root)) => Some(root),
        (Some(owner), None) => {
            return Err(ContractBreach::fact_missing(
                format!("task run {task_run_id}"),
                format!("root in the row of its workflow run {owner}"),
            )
            .into());
        }
        (None, _) => None,
    };
    Ok(RowOwner {
        task_run_id,
        workflow_run_id,
        root,
        step_seq: decode_unnamed_col(row, "step_seq")?,
        schedule_name: decode_unnamed_col(row, "schedule_name")?,
    })
}

/// One row of the pre-begin read, with its `owner` columns and its `lineage`.
/// Pure.
///
/// Errors: a column that does not decode; a row or probed superseded attempt
/// rows that break their contract ([`BrokerError::ReadContract`]).
fn decode_task_run_input_row(
    row: &perennial_core_db::db::Row,
    owner: RowOwner,
    lineage: AttemptLineage,
) -> Result<TaskRunInputRow, BrokerError> {
    let task_run_id = owner.task_run_id;
    let rerun_root_task_run_id: Option<Uuid> = decode_unnamed_col(row, "rerun_root_task_run_id")?;
    let attempt: i16 = decode_unnamed_col(row, "attempt")?;
    let replaced_attempts: Option<Vec<i16>> = decode_unnamed_col(row, "replaced_attempts")?;
    let replaced_seat_ends: Option<Vec<i16>> = decode_unnamed_col(row, "replaced_seat_ends")?;
    let options_id: i32 = decode_unnamed_col(row, "options_id")?;
    let options_encoded: Option<Vec<u8>> = decode_unnamed_col(row, "options_encoded")?;
    let options_encoded = options_encoded.ok_or_else(|| {
        ContractBreach::row_missing(
            format!("the options {options_id} of task run {task_run_id}"),
            "perennial_task_options",
        )
    })?;
    Ok(TaskRunInputRow {
        task_run_id,
        replaced_attempt: ReplacedAttempt::of_probe(
            task_run_id,
            attempt,
            replaced_attempts,
            replaced_seat_ends,
        )?,
        retention_class_id: decode_unnamed_col(row, "retention_class_id")?,
        input: decode_unnamed_col(row, "input")?,
        options_id,
        options_encoded,
        max_attempts: decode_unnamed_col(row, "max_attempts")?,
        deadline_scope: decode_unnamed_col(row, "deadline_scope")?,
        trace_id: decode_unnamed_col(row, "trace_id")?,
        trace_carrier: decode_unnamed_col(row, "trace_carrier")?,
        rerun_root_task_run_id,
        lineage,
        step_seq: owner.step_seq,
        invocation: decode_unnamed_col(row, "invocation")?,
        workflow_run_id: owner.workflow_run_id,
        tree_root: value_tree_root(owner.root, rerun_root_task_run_id, task_run_id),
        key: RunKey::of_stored(decode_unnamed_col(row, "key_digest")?),
        schedule_name: owner.schedule_name,
    })
}

fn decode_unnamed_col<'a, T>(
    row: &'a perennial_core_db::db::Row,
    col: &'static str,
) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement: "claims_read_task_run_inputs_leaf",
            column: col,
            cause,
        })
    })
}

// ---------------------------------------------------------------------------
// 3. Parent batch `begin` (`begin_attempt_batch`)
// ---------------------------------------------------------------------------

struct LiveQueueRow {
    worker_id: Option<i32>,
    claim_generation: Option<i64>,
    state: i16,
    due_at: DateTime<Utc>,
    lease_until: Option<DateTime<Utc>>,
    begun_at: Option<DateTime<Utc>>,
    deadline: Option<DateTime<Utc>>,
    stop_cause: Option<i16>,
    stop_requested_at: Option<DateTime<Utc>>,
    db_now: DateTime<Utc>,
    db_clock: DateTime<Utc>,
}

impl LiveQueueRow {
    /// Whether `worker_id` has the claim that `item` names. Pure.
    fn has_claim_of(&self, worker_id: i32, item: &BeginAttemptItem) -> bool {
        self.worker_id == Some(worker_id) && self.claim_generation == Some(item.claim_generation)
    }
}

enum WorkflowStateProbe {
    State(i16),
    MissingLeaf(String),
    NotFound,
}

async fn regclass_exists_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table_name: &str,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let stmt = CHECK_REGCLASS_EXISTS.bind().value(&table_name).finish();
    let rows = query_in(tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CHECK_REGCLASS_EXISTS)?;
    let exists: bool = column(&row, &CHECK_REGCLASS_EXISTS, "exists")?;
    Ok(exists)
}

async fn probe_workflow_states_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[&BeginAttemptItem],
    class_meta: &HashMap<i16, RetentionClassMeta>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, WorkflowStateProbe>, BrokerError> {
    let mut by_leaf: BTreeMap<(i16, String), BTreeSet<Uuid>> = BTreeMap::new();
    for item in items {
        let wf_id = item.owner_of_step()?;
        let meta = item.registered_class(class_meta)?;
        let leaf_name = retention_leaf_name(
            "perennial_workflow_runs",
            wf_id,
            item.retention_class_id,
            meta,
        )?;
        by_leaf
            .entry((item.retention_class_id, leaf_name))
            .or_default()
            .insert(wf_id);
    }

    let mut out = HashMap::new();
    for ((retention_class_id, leaf_name), wf_set) in by_leaf {
        let wf_ids: Vec<Uuid> = wf_set.into_iter().collect();
        if !regclass_exists_in(tx, log, &leaf_name, deadline).await? {
            for wf_id in wf_ids {
                out.insert(wf_id, WorkflowStateProbe::MissingLeaf(leaf_name.clone()));
            }
            continue;
        }
        let sql = format!(
            "SELECT id, state \
             FROM perennial.{leaf_name} \
             WHERE id = ANY($1::uuid[]) \
               AND retention_class_id = $2"
        );
        let rows = query_unnamed_in(
            tx,
            log,
            "claims_begin_probe_workflow_runs_leaf",
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&wf_ids, &retention_class_id],
            deadline,
        )
        .await?;
        let mut seen = BTreeSet::new();
        for row in &rows {
            let wf_id: Uuid = row.try_get("id").map_err(|cause| RowDecodeError::Column {
                statement: "claims_begin_probe_workflow_runs_leaf",
                column: "id",
                cause,
            })?;
            let state: i16 = row
                .try_get("state")
                .map_err(|cause| RowDecodeError::Column {
                    statement: "claims_begin_probe_workflow_runs_leaf",
                    column: "state",
                    cause,
                })?;
            seen.insert(wf_id);
            out.insert(wf_id, WorkflowStateProbe::State(state));
        }
        for wf_id in wf_ids {
            if !seen.contains(&wf_id) {
                out.insert(wf_id, WorkflowStateProbe::NotFound);
            }
        }
    }

    Ok(out)
}

async fn probe_ended_task_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &BeginAttemptItem,
    class_meta: &HashMap<i16, RetentionClassMeta>,
    deadline: WorkDeadline,
) -> Result<BeginAttemptOutcome, BrokerError> {
    let meta = item.registered_class(class_meta)?;
    let leaf_name = retention_leaf_name(
        "perennial_task_run_ends",
        item.task_run_id,
        item.retention_class_id,
        meta,
    )?;
    if !regclass_exists_in(tx, log, &leaf_name, deadline).await? {
        return Ok(BeginAttemptOutcome::MissingLeaf { leaf_name });
    }
    let sql = format!(
        "SELECT ended_at, outcome, ended_by \
         FROM perennial.{leaf_name} \
         WHERE task_run_id = $1 \
           AND retention_class_id = $2"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "claims_begin_probe_task_run_end_leaf",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&item.task_run_id, &item.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(BeginAttemptOutcome::LostClaim);
    };
    let ended_at: DateTime<Utc> =
        row.try_get("ended_at")
            .map_err(|cause| RowDecodeError::Column {
                statement: "claims_begin_probe_task_run_end_leaf",
                column: "ended_at",
                cause,
            })?;
    let outcome: i16 = row
        .try_get("outcome")
        .map_err(|cause| RowDecodeError::Column {
            statement: "claims_begin_probe_task_run_end_leaf",
            column: "outcome",
            cause,
        })?;
    let ended_by: i16 = row
        .try_get("ended_by")
        .map_err(|cause| RowDecodeError::Column {
            statement: "claims_begin_probe_task_run_end_leaf",
            column: "ended_by",
            cause,
        })?;
    Ok(BeginAttemptOutcome::AlreadyEnded {
        ended_at,
        outcome,
        ended_by,
    })
}

/// What the classification of the items that the begin did not begin reads
/// besides the items.
#[derive(Clone, Copy)]
struct ClassifyFacts<'a> {
    worker_id: i32,
    class_meta: &'a HashMap<i16, RetentionClassMeta>,
    wf_states: &'a HashMap<Uuid, WorkflowStateProbe>,
    is_group_b: bool,
}

/// What the classification of the items that the batch update did not begin
/// asks of the transaction.
struct ClassifyEffects {
    /// An item was already begun: the commit waits for replication.
    need_replication_wait: bool,
    /// A write of the classification owes route or run notices.
    emitted_notices: bool,
}

/// Classifies each of `remaining`, the items that the batch update did not
/// begin, in strict priority order, and writes what a case owes (a release,
/// an end, a park). Runs in the transaction `tx` of the begin.
///
/// Errors: a failed statement or a row outside its contract. The caller rolls
/// the transaction back.
#[compiled_once]
async fn classify_unbegun(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    remaining: Vec<&BeginAttemptItem>,
    facts: &ClassifyFacts<'_>,
    outcomes: &mut HashMap<Uuid, BeginAttemptOutcome>,
) -> Result<ClassifyEffects, BrokerError> {
    let ClassifyFacts {
        worker_id,
        class_meta,
        wf_states,
        is_group_b,
    } = *facts;
    let mut need_replication_wait = false;
    let mut emitted_notices = false;
    let rem_ids: Vec<Uuid> = remaining.iter().map(|i| i.task_run_id).collect();
    let live_rows = query_in(
        tx,
        log,
        &READ_ATTEMPT_QUEUE_FOR_CLASSIFY
            .bind()
            .value(&rem_ids)
            .finish(),
        deadline,
    )
    .await?;

    let mut live_by_id: HashMap<Uuid, LiveQueueRow> = HashMap::with_capacity(live_rows.len());
    for row in &live_rows {
        let id: Uuid = column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "task_run_id")?;
        live_by_id.insert(
            id,
            LiveQueueRow {
                worker_id: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "worker_id")?,
                claim_generation: column(
                    row,
                    &READ_ATTEMPT_QUEUE_FOR_CLASSIFY,
                    "claim_generation",
                )?,
                state: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "state")?,
                due_at: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "due_at")?,
                lease_until: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "lease_until")?,
                begun_at: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "begun_at")?,
                deadline: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "deadline")?,
                stop_cause: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "stop_cause")?,
                stop_requested_at: column(
                    row,
                    &READ_ATTEMPT_QUEUE_FOR_CLASSIFY,
                    "stop_requested_at",
                )?,
                db_now: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "db_now")?,
                db_clock: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "db_clock")?,
            },
        );
    }

    // Each claim that did not begin is settled by a statement of its own, which locks its entry
    // and then other rows, such as the task name of an attempt that was sent alone. Every other
    // writer locks all its entries before such rows. So a begin with several claims does too.
    let claims_not_begun = remaining.iter().filter(|item| {
        live_by_id
            .get(&item.task_run_id)
            .is_some_and(|row| row.state == 2 && row.has_claim_of(worker_id, item))
    });
    if claims_not_begun.count() > 1 {
        lock_entries_of_several_ends(tx, log, &rem_ids, deadline).await?;
    }
    for item in remaining {
        // Case 1: Entry absent -> probe ends leaf (MissingLeaf / AlreadyEnded / LostClaim),
        // or entry present with another owner/generation -> LostClaim.
        let Some(live) = live_by_id.get(&item.task_run_id) else {
            let ended_or_lost =
                probe_ended_task_run_in(tx, log, item, class_meta, deadline).await?;
            outcomes.insert(item.task_run_id, ended_or_lost);
            continue;
        };
        if !live.has_claim_of(worker_id, item) {
            outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
            continue;
        }

        // Case 2: Already begun (`state IN (3, 5)`) under this (worker_id, claim_generation).
        if live.state == 3 || live.state == 5 {
            let Some(begun_at) = live.begun_at else {
                return Err(RowDecodeError::Shape {
                    statement: READ_ATTEMPT_QUEUE_FOR_CLASSIFY.name(),
                    reason: format!(
                        "attempt {} in state {} has NULL begun_at",
                        item.task_run_id, live.state
                    ),
                }
                .into());
            };
            let stop_requested = if live.state == 5 {
                let (Some(stop_cause), Some(stop_requested_at)) =
                    (live.stop_cause, live.stop_requested_at)
                else {
                    return Err(RowDecodeError::Shape {
                        statement: READ_ATTEMPT_QUEUE_FOR_CLASSIFY.name(),
                        reason: format!(
                            "attempt {} in state 5 is missing stop_cause or stop_requested_at",
                            item.task_run_id
                        ),
                    }
                    .into());
                };
                Some(StopRequestFacts {
                    stop_cause: stop_cause_of(
                        READ_ATTEMPT_QUEUE_FOR_CLASSIFY.name(),
                        item.task_run_id,
                        stop_cause,
                    )?,
                    stop_requested_at,
                })
            } else {
                None
            };
            need_replication_wait = true;
            outcomes.insert(
                item.task_run_id,
                BeginAttemptOutcome::AlreadyBegun {
                    begun_at,
                    effective_deadline: live.deadline,
                    stop_requested,
                },
            );
            continue;
        }

        // Anything other than state 2 cannot be reconciled as a claimed-not-begun row.
        if live.state != 2 {
            outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
            continue;
        }

        // Case 3: Lease expired (`lease_until <= perennial_now()`).
        if live.lease_until.is_some_and(|until| until <= live.db_now) {
            let null_delay: Option<i64> = None;
            let rel_stmt = CALL_RELEASE_ATTEMPT
                .bind()
                .value(&item.task_run_id)
                .value(&worker_id)
                .value(&item.claim_generation)
                .value(&null_delay)
                .finish();
            let rel_rows = query_in(tx, log, &rel_stmt, deadline).await?;
            let rel_row = one_row(rel_rows, &CALL_RELEASE_ATTEMPT)?;
            let rel_status: String = column(&rel_row, &CALL_RELEASE_ATTEMPT, "outcome")?;
            if rel_status == "RELEASED" {
                emitted_notices = true;
                outcomes.insert(item.task_run_id, BeginAttemptOutcome::LeaseExpired);
            } else {
                outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
            }
            continue;
        }

        // Case 4: Not due (`due_at > perennial_now()`, e.g., fresh-process probation wait).
        if live.due_at > live.db_now {
            outcomes.insert(
                item.task_run_id,
                BeginAttemptOutcome::NotDue {
                    due_at: live.due_at,
                },
            );
            continue;
        }

        // Case 5: Deadline passed (`deadline <= perennial_clock_timestamp()`).
        if live.deadline.is_some_and(|dl| dl <= live.db_clock) {
            let ends_meta = item.registered_class(class_meta)?;
            let ends_leaf = retention_leaf_name(
                "perennial_task_run_ends",
                item.task_run_id,
                item.retention_class_id,
                ends_meta,
            )?;
            if !regclass_exists_in(tx, log, &ends_leaf, deadline).await? {
                outcomes.insert(
                    item.task_run_id,
                    BeginAttemptOutcome::MissingLeaf {
                        leaf_name: ends_leaf,
                    },
                );
                continue;
            }
            let end_stmt = END_BEGIN_DEADLINE_PASSED
                .bind()
                .value(&item.task_run_id)
                .value(&item.retention_class_id)
                .value(&worker_id)
                .value(&item.claim_generation)
                .finish();
            let end_rows = query_in(tx, log, &end_stmt, deadline).await?;
            let end_row = one_row(end_rows, &END_BEGIN_DEADLINE_PASSED)?;
            let status: String = column(&end_row, &END_BEGIN_DEADLINE_PASSED, "write_status")?;
            let ended_at: Option<DateTime<Utc>> =
                column(&end_row, &END_BEGIN_DEADLINE_PASSED, "ended_at")?;
            let write = begin_end_write_of(END_BEGIN_DEADLINE_PASSED.name(), &status, ended_at)?;
            emitted_notices |= write.owes_notice();
            outcomes.insert(
                item.task_run_id,
                write.into_outcome(|ended_at| BeginAttemptOutcome::DeadlinePassed { ended_at }),
            );
            continue;
        }

        // Cases 6, 7, 8: Group B workflow run state checks.
        if is_group_b {
            let probe = item
                .workflow_run_id
                .and_then(|wf| wf_states.get(&wf))
                .unwrap_or(&WorkflowStateProbe::NotFound);
            match probe {
                WorkflowStateProbe::MissingLeaf(leaf_name) => {
                    outcomes.insert(
                        item.task_run_id,
                        BeginAttemptOutcome::MissingLeaf {
                            leaf_name: leaf_name.clone(),
                        },
                    );
                }
                WorkflowStateProbe::State(2) => {
                    let park_stmt = PARK_CLAIMED_ATTEMPT
                        .bind()
                        .value(&item.task_run_id)
                        .value(&worker_id)
                        .value(&item.claim_generation)
                        .finish();
                    let park_rows = query_in(tx, log, &park_stmt, deadline).await?;
                    if !park_rows.is_empty() {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::RunPaused);
                    } else {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                    }
                }
                WorkflowStateProbe::State(3 | 6) => {
                    let park_stmt = PARK_CLAIMED_ATTEMPT
                        .bind()
                        .value(&item.task_run_id)
                        .value(&worker_id)
                        .value(&item.claim_generation)
                        .finish();
                    let park_rows = query_in(tx, log, &park_stmt, deadline).await?;
                    if !park_rows.is_empty() {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::RunQuarantined);
                    } else {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                    }
                }
                WorkflowStateProbe::State(4 | 5 | 7 | 8 | 9 | 10) => {
                    let ends_meta = item.registered_class(class_meta)?;
                    let ends_leaf = retention_leaf_name(
                        "perennial_task_run_ends",
                        item.task_run_id,
                        item.retention_class_id,
                        ends_meta,
                    )?;
                    if !regclass_exists_in(tx, log, &ends_leaf, deadline).await? {
                        outcomes.insert(
                            item.task_run_id,
                            BeginAttemptOutcome::MissingLeaf {
                                leaf_name: ends_leaf,
                            },
                        );
                        continue;
                    }
                    let end_stmt = END_BEGIN_RUN_ENDING
                        .bind()
                        .value(&item.task_run_id)
                        .value(&item.retention_class_id)
                        .finish();
                    let end_rows = query_in(tx, log, &end_stmt, deadline).await?;
                    let end_row = one_row(end_rows, &END_BEGIN_RUN_ENDING)?;
                    let status: String = column(&end_row, &END_BEGIN_RUN_ENDING, "write_status")?;
                    let ended_at: Option<DateTime<Utc>> =
                        column(&end_row, &END_BEGIN_RUN_ENDING, "ended_at")?;
                    let write = begin_end_write_of(END_BEGIN_RUN_ENDING.name(), &status, ended_at)?;
                    emitted_notices |= write.owes_notice();
                    outcomes.insert(
                        item.task_run_id,
                        write.into_outcome(|ended_at| BeginAttemptOutcome::RunEnding { ended_at }),
                    );
                }
                WorkflowStateProbe::State(_) | WorkflowStateProbe::NotFound => {
                    outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                }
            }
            continue;
        }

        // Fallback if row concurrently mutated between UPDATE and SELECT.
        outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
    }
    Ok(ClassifyEffects {
        need_replication_wait,
        emitted_notices,
    })
}

/// The facts of one group of a begin (Group A: origin other than 4; Group B:
/// origin 4, the owning workflow runs locked under `S(R)`).
struct BeginGroup<'a> {
    worker_id: i32,
    items: &'a [&'a BeginAttemptItem],
    is_group_b: bool,
    /// The run-limit keys that the group locks before any queue row: those of
    /// each limited item that a step or a deadline can end in the transaction.
    limit_lock_ids: Vec<i32>,
    limit_lock_digests: Vec<Uuid>,
}

impl<'a> BeginGroup<'a> {
    fn new(worker_id: i32, items: &'a [&'a BeginAttemptItem], is_group_b: bool) -> Self {
        let mut limit_lock_ids = Vec::new();
        let mut limit_lock_digests = Vec::new();
        for item in items {
            if let (Some(run_limit_id), Some(key_digest)) =
                (item.run_limit_id, item.limit_key_digest)
            {
                if is_group_b || item.deadline.is_some() {
                    limit_lock_ids.push(run_limit_id);
                    limit_lock_digests.push(key_digest);
                }
            }
        }
        Self {
            worker_id,
            items,
            is_group_b,
            limit_lock_ids,
            limit_lock_digests,
        }
    }

    /// Whether the begin runs more than one statement before its update, so
    /// it needs a transaction: the workflow run locks of Group B and the
    /// run-limit locks.
    fn locks_first(&self) -> bool {
        self.is_group_b || !self.limit_lock_ids.is_empty()
    }

    fn distinct_classes(&self) -> Vec<i16> {
        self.items
            .iter()
            .map(|item| item.retention_class_id)
            .collect::<BTreeSet<i16>>()
            .into_iter()
            .collect()
    }
}

/// The ids of `items` that the outcomes of the update do not hold, in
/// ascending order.
fn items_not_begun<'a>(
    items: &[&'a BeginAttemptItem],
    outcomes: &HashMap<Uuid, BeginAttemptOutcome>,
) -> Vec<&'a BeginAttemptItem> {
    let mut remaining: Vec<&BeginAttemptItem> = items
        .iter()
        .copied()
        .filter(|item| !outcomes.contains_key(&item.task_run_id))
        .collect();
    remaining.sort_by_key(|item| item.task_run_id);
    remaining
}

/// The begun outcome of one row of the batch update `statement`.
fn begun_of_row(
    row: &perennial_core_db::db::Row,
    statement: &'static str,
) -> Result<(Uuid, BeginAttemptOutcome), BrokerError> {
    let id: Uuid = decode_named_col(row, statement, "task_run_id")?;
    let begun_at: DateTime<Utc> = decode_named_col(row, statement, "begun_at")?;
    let effective_deadline: Option<DateTime<Utc>> = decode_named_col(row, statement, "deadline")?;
    Ok((
        id,
        BeginAttemptOutcome::Begun {
            begun_at,
            effective_deadline,
        },
    ))
}

fn decode_named_col<'a, T>(
    row: &'a perennial_core_db::db::Row,
    statement: &'static str,
    col: &'static str,
) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col,
            cause,
        })
    })
}

/// The ids and claim generations of the batch update of `update_items`, and the ids
/// of those whose begin clears the deadline.
fn update_values(update_items: &[&BeginAttemptItem]) -> (Vec<Uuid>, Vec<i64>, Vec<Uuid>) {
    (
        update_items.iter().map(|i| i.task_run_id).collect(),
        update_items.iter().map(|i| i.claim_generation).collect(),
        update_items
            .iter()
            .filter(|i| i.clears_deadline_on_begin())
            .map(|i| i.task_run_id)
            .collect(),
    )
}

/// The batch update of a Group A of `items`. A single item has no order, so it takes no lock
/// before its update. Pure.
fn begin_statement_of(items: &[&BeginAttemptItem]) -> &'static TypedStatement {
    match items.len() > 1 {
        true => &BEGIN_UPDATE_BATCH_LOCKED,
        false => &BEGIN_UPDATE_BATCH,
    }
}

/// The entries that a begin of step attempts locks before its first update: those of all
/// `items`. None for a single item, which has no order. Pure.
fn entries_to_lock(items: &[&BeginAttemptItem]) -> Vec<Uuid> {
    match items.len() > 1 {
        true => items.iter().map(|item| item.task_run_id).collect(),
        false => Vec::new(),
    }
}

/// Begins the items of a Group A that needs no lock first: the batch update
/// in autocommit, one round trip. Items that it does not begin are classified
/// in a transaction of their own.
///
/// The update has committed when its reply arrives. A failure of the
/// classification therefore does not fail the group: the begun items stay in
/// the outcomes, and the unbegun items are named in the failure. Their claims
/// stay.
async fn begin_in_autocommit(
    conn: &mut PooledConnection,
    log: StatementLog,
    group: &BeginGroup<'_>,
    deadline: WorkDeadline,
) -> Result<GroupBegun, BrokerError> {
    let mut update_items: Vec<&BeginAttemptItem> = group.items.to_vec();
    update_items.sort_by_key(|item| item.task_run_id);
    let (ids, generations, clears) = update_values(&update_items);
    let statement = begin_statement_of(group.items);
    let bound = statement
        .bind()
        .value(&ids)
        .value(&generations)
        .value(&clears)
        .value(&group.worker_id)
        .finish();
    let rows = query_on(conn, log, &bound, deadline).await?;
    let mut begun = HashMap::with_capacity(group.items.len());
    for row in &rows {
        let (id, outcome) = begun_of_row(row, statement.name())?;
        begun.insert(id, outcome);
    }
    let remaining = items_not_begun(group.items, &begun);
    if remaining.is_empty() {
        return Ok(GroupBegun::complete(begun, false));
    }
    let not_classified: Vec<Uuid> = remaining.iter().map(|item| item.task_run_id).collect();
    match classify_after_update(conn, log, group, deadline, remaining).await {
        Ok((classified, emitted_notices)) => {
            begun.extend(classified);
            Ok(GroupBegun::complete(begun, emitted_notices))
        }
        Err(cause) => Ok(GroupBegun {
            outcomes: begun,
            emitted_notices: false,
            unbegun: UnbegunClassification::Failed(vec![UnbegunClassificationFailure {
                not_classified,
                cause,
            }]),
        }),
    }
}

/// Classifies `remaining` in a transaction of its own, after the update of
/// [`begin_in_autocommit`] has committed. On an error the transaction has
/// rolled back (or its end is unknown) and nothing of the classification
/// stays.
async fn classify_after_update(
    conn: &mut PooledConnection,
    log: StatementLog,
    group: &BeginGroup<'_>,
    deadline: WorkDeadline,
    remaining: Vec<&BeginAttemptItem>,
) -> Result<(HashMap<Uuid, BeginAttemptOutcome>, bool), BrokerError> {
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let class_meta =
        load_retention_classes_in(&mut tx, log, &group.distinct_classes(), deadline).await?;
    let no_states = HashMap::new();
    let facts = ClassifyFacts {
        worker_id: group.worker_id,
        class_meta: &class_meta,
        wf_states: &no_states,
        is_group_b: false,
    };
    let outcomes = HashMap::with_capacity(remaining.len());
    finish_begin(tx, log, deadline, remaining, &facts, outcomes).await
}

/// Classifies `remaining` in `tx`, then commits.
async fn finish_begin(
    mut tx: Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    remaining: Vec<&BeginAttemptItem>,
    facts: &ClassifyFacts<'_>,
    mut outcomes: HashMap<Uuid, BeginAttemptOutcome>,
) -> Result<(HashMap<Uuid, BeginAttemptOutcome>, bool), BrokerError> {
    let mut effects = ClassifyEffects {
        need_replication_wait: false,
        emitted_notices: false,
    };
    if !remaining.is_empty() {
        match classify_unbegun(&mut tx, log, deadline, remaining, facts, &mut outcomes).await {
            Ok(done) => effects = done,
            Err(error) => {
                roll_back(tx, deadline).await?;
                return Err(error);
            }
        }
    }
    if effects.need_replication_wait {
        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await?;
    }
    commit_or_error(tx, deadline).await?;
    Ok((outcomes, effects.emitted_notices))
}

/// Begins a group that locks first (Group B, or a group with run-limit keys)
/// in one `READ COMMITTED` transaction.
#[compiled_once]
async fn begin_in_transaction(
    conn: &mut PooledConnection,
    log: StatementLog,
    group: &BeginGroup<'_>,
    deadline: WorkDeadline,
) -> Result<GroupBegun, BrokerError> {
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    lock_before_update(&mut tx, log, group, deadline).await?;
    let class_meta =
        load_retention_classes_in(&mut tx, log, &group.distinct_classes(), deadline).await?;
    let mut outcomes = HashMap::with_capacity(group.items.len());
    let updated = match group.is_group_b {
        true => update_group_b_in(&mut tx, log, group, &class_meta, &mut outcomes, deadline).await,
        false => update_group_a_in(&mut tx, log, group, &mut outcomes, deadline).await,
    };
    if let Err(error) = updated {
        roll_back(tx, deadline).await?;
        return Err(error);
    }
    let remaining = items_not_begun(group.items, &outcomes);
    let wf_states: HashMap<Uuid, WorkflowStateProbe> =
        match (group.is_group_b, remaining.is_empty()) {
            (true, false) => {
                probe_workflow_states_in(&mut tx, log, &remaining, &class_meta, deadline).await?
            }
            (true, true) | (false, _) => HashMap::new(),
        };
    let facts = ClassifyFacts {
        worker_id: group.worker_id,
        class_meta: &class_meta,
        wf_states: &wf_states,
        is_group_b: group.is_group_b,
    };
    let (outcomes, emitted_notices) =
        finish_begin(tx, log, deadline, remaining, &facts, outcomes).await?;
    Ok(GroupBegun::complete(outcomes, emitted_notices))
}

/// The advisory locks that come before the queue rows: `S(R)` of each owning
/// workflow run of Group B, then the run-limit keys, each in ascending key
/// order.
async fn lock_before_update(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    group: &BeginGroup<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if group.is_group_b {
        let wf_ids = group
            .items
            .iter()
            .map(|item| item.owner_of_step())
            .collect::<Result<Vec<_>, _>>()?;
        let lock_wf = LOCK_WORKFLOW_RUNS_SHARED
            .bind()
            .value(&WORKFLOW_RUN_ADVISORY_LOCK_NS)
            .value(&wf_ids)
            .finish();
        let _ = query_in(tx, log, &lock_wf, deadline).await?;
    }
    if !group.limit_lock_ids.is_empty() {
        let lock_lim = LOCK_RUN_LIMIT_KEYS_EXCL
            .bind()
            .value(&RUN_LIMIT_ADVISORY_LOCK_NS)
            .value(&group.limit_lock_ids)
            .value(&group.limit_lock_digests)
            .finish();
        let _ = query_in(tx, log, &lock_lim, deadline).await?;
    }
    Ok(())
}

/// The batch update of a Group A in a transaction that holds its locks.
async fn update_group_a_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    group: &BeginGroup<'_>,
    outcomes: &mut HashMap<Uuid, BeginAttemptOutcome>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut update_items: Vec<&BeginAttemptItem> = group.items.to_vec();
    update_items.sort_by_key(|item| item.task_run_id);
    let (ids, generations, clears) = update_values(&update_items);
    let statement = begin_statement_of(group.items);
    let bound = statement
        .bind()
        .value(&ids)
        .value(&generations)
        .value(&clears)
        .value(&group.worker_id)
        .finish();
    for row in &query_in(tx, log, &bound, deadline).await? {
        let (id, begun) = begun_of_row(row, statement.name())?;
        outcomes.insert(id, begun);
    }
    Ok(())
}

const BEGIN_UPDATE_STEPS_STATEMENT: &str = "claims_begin_update_batch_steps";

/// The batch update of the step attempts of one workflow run leaf: as
/// [`BEGIN_UPDATE_BATCH`], and only for an owning workflow run in state 1
/// (active). The state and the begin time are read in the update, under the
/// `S(R)` locks that the transaction holds: a begin that waited for a resume
/// begins after it. It locks the entries of `$6` first ([`entries_to_lock`]).
pub fn begin_update_steps_sql(workflow_runs_leaf: &str) -> String {
    format!(
        "{locked_entries}UPDATE perennial.perennial_attempt_queue e \
         SET state = 3, \
             begun_at = greatest(perennial.perennial_clock_timestamp(), e.claimed_at), \
             deadline = {deadline} \
         WHERE e.task_run_id = ANY($1::uuid[]) \
           AND {named_claim} \
           AND e.worker_id = $4 \
           AND e.state = 2 \
           AND e.lease_until > perennial.perennial_now() \
           AND e.due_at <= perennial.perennial_now() \
           AND (e.deadline IS NULL OR e.deadline > perennial.perennial_clock_timestamp()) \
           AND (SELECT w.state FROM perennial.{workflow_runs_leaf} w \
                WHERE w.id = e.workflow_run_id \
                  AND w.retention_class_id = $5) = 1{are_locked} \
         RETURNING e.task_run_id, e.begun_at, e.deadline",
        locked_entries = with_locked_entries!("$6"),
        are_locked = entries_are_locked!(),
        deadline = deadline_after_begin!(),
        named_claim = claim_named_by_the_batch!(),
    )
}

/// The batch update of a Group B: one statement for each leaf of its owning
/// workflow runs. A step attempt that is claimed keeps the range of its owner
/// open, so the leaf of an owner exists; a missing leaf is a defect of the
/// stored data. The first statement locks the entries of all leaves: the order
/// of the leaves is not the order of the task runs.
async fn update_group_b_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    group: &BeginGroup<'_>,
    class_meta: &HashMap<i16, RetentionClassMeta>,
    outcomes: &mut HashMap<Uuid, BeginAttemptOutcome>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut by_leaf: BTreeMap<(i16, String), Vec<&BeginAttemptItem>> = BTreeMap::new();
    for item in group.items {
        let class = item.retention_class_id;
        let meta = item.registered_class(class_meta)?;
        let owner = item.owner_of_step()?;
        let leaf = retention_leaf_name("perennial_workflow_runs", owner, class, meta)?;
        by_leaf.entry((class, leaf)).or_default().push(item);
    }
    let mut to_lock = entries_to_lock(group.items);
    for ((class, leaf), mut update_items) in by_leaf {
        update_items.sort_by_key(|item| item.task_run_id);
        let Some(first) = update_items.first().map(|item| item.task_run_id) else {
            continue;
        };
        let (ids, generations, clears) = update_values(&update_items);
        let sql = begin_update_steps_sql(&leaf);
        let to_lock_now = std::mem::take(&mut to_lock);
        let result = query_leaf_in(
            tx,
            log,
            BEGIN_UPDATE_STEPS_STATEMENT,
            &sql,
            &[
                ParameterType::UuidArray,
                ParameterType::Int8Array,
                ParameterType::UuidArray,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::UuidArray,
            ],
            &[
                &ids,
                &generations,
                &clears,
                &group.worker_id,
                &class,
                &to_lock_now,
            ],
            deadline,
        )
        .await;
        let rows = match result {
            Ok(rows) => rows,
            Err(failure) if is_undefined_table(&failure) => {
                let owner = format!("the workflow run of the claimed step task run {first}");
                return Err(ContractBreach::partition_missing(owner, &leaf).into());
            }
            Err(failure) => return Err(BrokerError::from(failure)),
        };
        for row in &rows {
            let (id, begun) = begun_of_row(row, BEGIN_UPDATE_STEPS_STATEMENT)?;
            outcomes.insert(id, begun);
        }
    }
    Ok(())
}

#[compiled_once]
async fn run_begin_group_tx(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    items: &[&BeginAttemptItem],
    is_group_b: bool,
) -> Result<GroupBegun, BrokerError> {
    if items.is_empty() {
        return Ok(GroupBegun::complete(HashMap::new(), false));
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &BEGIN_UPDATE_BATCH, deadline).await?;
    let group = BeginGroup::new(worker_id, items, is_group_b);
    match group.locks_first() {
        false => begin_in_autocommit(&mut conn, log, &group, deadline).await,
        true => begin_in_transaction(&mut conn, log, &group, deadline).await,
    }
}

/// Begins a batch of claimed attempts owned by `worker_id`.
///
/// Splits items into Group A (`origin != 4`, no workflow run lock) and Group B
/// (`origin = 4`, owning workflow run locked under `S(R)`), running each non-empty
/// group in one synchronous `READ COMMITTED` transaction with full 8-case
/// reconciliation for any item not transitioned `state = 2 -> 3`.
///
/// A Group A with no lock to take first begins in autocommit. If the
/// classification of its unbegun items then fails, the batch still answers:
/// the begun items are in `outcomes`, and `unbegun` names the items without
/// an outcome and the cause. Their claims stay.
pub async fn begin_attempt_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    items: &[BeginAttemptItem],
    drain: NoticeDrain<'_>,
) -> Result<BeginBatchResult, BrokerError> {
    if items.is_empty() {
        return Ok(BeginBatchResult::default());
    }

    let mut group_a: Vec<&BeginAttemptItem> = Vec::new();
    let mut group_b: Vec<&BeginAttemptItem> = Vec::new();
    for item in items {
        if item.is_group_b() {
            group_b.push(item);
        } else {
            group_a.push(item);
        }
    }

    let mut outcomes = HashMap::with_capacity(items.len());
    let mut emitted_notices = false;
    let mut unbegun = UnbegunClassification::Complete;

    if !group_a.is_empty() {
        let begun = run_begin_group_tx(pool, log, worker_id, &group_a, false).await?;
        outcomes.extend(begun.outcomes);
        emitted_notices |= begun.emitted_notices;
        unbegun = begun.unbegun;
    }

    if !group_b.is_empty() {
        match run_begin_group_tx(pool, log, worker_id, &group_b, true).await {
            Ok(begun) => {
                outcomes.extend(begun.outcomes);
                emitted_notices |= begun.emitted_notices;
            }
            Err(cause) if group_a.is_empty() => return Err(cause),
            Err(cause) => {
                let not_classified = group_b.iter().map(|item| item.task_run_id).collect();
                unbegun.push_failure(UnbegunClassificationFailure {
                    not_classified,
                    cause,
                });
            }
        }
    }

    if emitted_notices {
        drain.after_commit();
    }

    Ok(BeginBatchResult { outcomes, unbegun })
}

// ---------------------------------------------------------------------------
// 4. Release unstarted attempt, renew claim leases, poll stop states
// ---------------------------------------------------------------------------

/// Releases a claimed-not-begun (`state = 2`) attempt back to waiting (`state = 1`)
/// via `perennial_release_attempt`, returning its queue/cluster permits and owing a
/// route wake notice.
pub async fn release_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    delay: Option<Duration>,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    let parsed =
        release_attempt_without_drain(pool, log, task_run_id, worker_id, claim_generation, delay)
            .await?;
    if parsed == ReleaseAttemptOutcome::Released {
        drain.after_commit();
    }
    Ok(parsed)
}

/// [`release_attempt`] without the drain of the notice that a release owes: the
/// notice stays in the outbox until the next drain.
pub(crate) async fn release_attempt_without_drain(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    delay: Option<Duration>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    let delay_us: Option<i64> = match delay {
        Some(d) if !d.is_zero() => Some(duration_to_micros_i64(d, "release delay")?),
        _ => None,
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_ATTEMPT, deadline).await?;
    let stmt = CALL_RELEASE_ATTEMPT
        .bind()
        .value(&task_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&delay_us)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    release_attempt_outcome_of(&CALL_RELEASE_ATTEMPT, rows)
}

/// The outcome that `rows`, the answer of the release statement `statement` of
/// a claimed attempt, names.
fn release_attempt_outcome_of(
    statement: &'static TypedStatement,
    rows: Vec<perennial_core_db::db::Row>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    let row = one_row(rows, statement)?;
    let status: String = column(&row, statement, "outcome")?;
    release_attempt_outcome_named(statement, &status)
}

/// The release outcome that the stored word `status` names.
fn release_attempt_outcome_named(
    statement: &'static TypedStatement,
    status: &str,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    match status {
        "RELEASED" => Ok(ReleaseAttemptOutcome::Released),
        "SOURCE_STATE_CONFLICT" => Ok(ReleaseAttemptOutcome::SourceStateConflict),
        "LOST_CLAIM" => Ok(ReleaseAttemptOutcome::LostClaim),
        "TASK_ABSENT" => Ok(ReleaseAttemptOutcome::TaskAbsent),
        other => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unexpected perennial_release_attempt outcome {other:?}"),
        }
        .into()),
    }
}

/// Releases a claimed-not-begun (`state = 2`) attempt back to waiting
/// (`state = 1`) on the `ISOLATED` route of its queue, via
/// `perennial_release_attempt_to_isolated_route`: for a worker whose body of the
/// task does not run on the seats of the route that it claimed. The attempt
/// number, the due time and the priority stay; the permits return and the wake
/// notice of the new route is owed (drained after the commit on `Released`).
///
/// Errors: [`BrokerError`] when the statement fails or its answer is not one
/// of the listed outcomes. The statement is one autocommit transaction: after
/// a lost reply it may have committed, and the same release sent again answers
/// `LostClaim` then.
pub async fn release_attempt_to_isolated_route(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    let statement = &CALL_RELEASE_ATTEMPT_TO_ISOLATED_ROUTE;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let bound = statement
        .bind()
        .value(&task_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let outcome = release_attempt_outcome_of(statement, rows)?;
    if outcome == ReleaseAttemptOutcome::Released {
        drain.after_commit();
    }
    Ok(outcome)
}

/// A claim whose attempt has not begun: the task run, and the generation of the claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimToSendAlone {
    pub task_run_id: Uuid,
    pub claim_generation: i64,
}

/// Sends the claimed-not-begun (`state = 2`) attempts `claims` of tasks that want
/// their attempts alone ([`ClaimedPlacement::leaves_shared_route`]) to the `ISOLATED` route of
/// their queue, in one call of `perennial_send_attempts_alone`. The database decides
/// again under a lock: another claim can have taken the test.
/// The attempt number, the due time and the priority stay; no body has begun. Gives the
/// outcome of each claim. `claims` names each run once.
///
/// Errors: [`BrokerError`] when the statement fails or answers something else than one
/// listed outcome for each claim. The statement is one transaction: nothing moved, or a
/// lost reply hides that all of it did. The same call sent again answers
/// `Ended(LostClaim)` for a claim that moved.
pub async fn send_attempts_alone(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    claims: &[ClaimToSendAlone],
    drain: NoticeDrain<'_>,
) -> Result<HashMap<Uuid, SendAloneOutcome>, BrokerError> {
    let statement = &CALL_SEND_ATTEMPTS_ALONE;
    let run_ids: Vec<Uuid> = claims.iter().map(|claim| claim.task_run_id).collect();
    let generations: Vec<i64> = claims.iter().map(|claim| claim.claim_generation).collect();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let bound = statement
        .bind()
        .value(&run_ids)
        .value(&worker_id)
        .value(&generations)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let mut outcomes = HashMap::with_capacity(rows.len());
    for row in &rows {
        let status: String = column(row, statement, "outcome")?;
        let outcome = match status.as_str() {
            "SHARES" => SendAloneOutcome::Shares,
            released => {
                SendAloneOutcome::Ended(release_attempt_outcome_named(statement, released)?)
            }
        };
        let _first = outcomes.insert(column(row, statement, "task_run_id")?, outcome);
    }
    if outcomes
        .values()
        .any(|outcome| *outcome == SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released))
    {
        drain.after_commit();
    }
    match claims
        .iter()
        .find(|claim| !outcomes.contains_key(&claim.task_run_id))
    {
        None => Ok(outcomes),
        Some(unanswered) => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("no outcome for task run {}", unanswered.task_run_id),
        }
        .into()),
    }
}

/// Releases a begun (`state = 3`) attempt back to waiting (`state = 1`) via
/// `perennial_release_begun_attempt`: the release of a body that returned at a
/// worker drain. Effects: one drain-release row (the attempt began, and this
/// worker released it), then the queue row returns to waiting; its permits
/// return and a route wake notice is owed (drained after the commit on
/// `Released`). It writes no end row, uses no retry and does not touch the
/// run's limit place. A stop, a lost claim, a state conflict and an absent
/// task write no drain-release row.
///
/// Errors: [`BrokerError`] when the statement fails or its answer is not one
/// of the listed outcomes; nothing is known to have changed then, and the
/// release may be sent again.
pub async fn release_begun_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseBegunAttemptOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_BEGUN_ATTEMPT, deadline).await?;
    let stmt = CALL_RELEASE_BEGUN_ATTEMPT
        .bind()
        .value(&task_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_BEGUN_ATTEMPT)?;
    let status: String = column(&row, &CALL_RELEASE_BEGUN_ATTEMPT, "outcome")?;
    let outcome = match status.as_str() {
        "RELEASED" => ReleaseBegunAttemptOutcome::Released,
        "STOP_REQUESTED" => ReleaseBegunAttemptOutcome::StopRequested,
        "SOURCE_STATE_CONFLICT" => ReleaseBegunAttemptOutcome::SourceStateConflict,
        "LOST_CLAIM" => ReleaseBegunAttemptOutcome::LostClaim,
        "TASK_ABSENT" => ReleaseBegunAttemptOutcome::TaskAbsent,
        other => {
            return Err(RowDecodeError::Shape {
                statement: CALL_RELEASE_BEGUN_ATTEMPT.name(),
                reason: format!("unexpected perennial_release_begun_attempt outcome {other:?}"),
            }
            .into())
        }
    };
    if outcome == ReleaseBegunAttemptOutcome::Released {
        drain.after_commit();
    }
    Ok(outcome)
}

/// Releases an attempt that no child process took back to waiting
/// (`state = 1`) via `perennial_release_unreached_attempt`: a claimed one
/// (`state = 2`) or one that the worker parent began (`state = 3`), whichever
/// the row has. Effects: the permits return, a route wake notice is owed
/// (drained after the commit on `Released`), the deadline before the first
/// attempt applies again unless a drain released this attempt before (its body
/// started then), and the attempt is due as `due` says. No row says that the
/// attempt began.
///
/// The caller knows that no body of the attempt started: the fence of this
/// release does not tell a begun attempt that runs from one that reached no
/// child.
///
/// Errors: [`BrokerError`] when the statement fails or its answer is not one
/// of the listed outcomes. The statement is one autocommit transaction: after
/// a lost reply it may have committed, and the same release sent again answers
/// `LostClaim` then.
pub async fn release_unreached_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    due: ReleaseDue,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseUnreachedAttemptOutcome, BrokerError> {
    let delay_us: Option<i64> = match due {
        ReleaseDue::AtOnce => None,
        ReleaseDue::After(delay) => Some(duration_to_micros_i64(delay, "release delay")?),
    };
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_UNREACHED_ATTEMPT, deadline).await?;
    let stmt = CALL_RELEASE_UNREACHED_ATTEMPT
        .bind()
        .value(&task_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&delay_us)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_UNREACHED_ATTEMPT)?;
    let status: String = column(&row, &CALL_RELEASE_UNREACHED_ATTEMPT, "outcome")?;
    let outcome = match status.as_str() {
        "RELEASED" => ReleaseUnreachedAttemptOutcome::Released,
        "STOP_REQUESTED" => ReleaseUnreachedAttemptOutcome::StopRequested,
        "LOST_CLAIM" => ReleaseUnreachedAttemptOutcome::LostClaim,
        "TASK_ABSENT" => ReleaseUnreachedAttemptOutcome::TaskAbsent,
        other => {
            return Err(RowDecodeError::Shape {
                statement: CALL_RELEASE_UNREACHED_ATTEMPT.name(),
                reason: format!("unexpected perennial_release_unreached_attempt outcome {other:?}"),
            }
            .into())
        }
    };
    if outcome == ReleaseUnreachedAttemptOutcome::Released {
        drain.after_commit();
    }
    Ok(outcome)
}

/// Extends `lease_until` for claimed-not-begun (`state = 2`) attempts owned by
/// `worker_id` via `perennial_renew_attempt_leases`.
pub async fn renew_attempt_leases(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    leases: &[(Uuid, i64)],
    lease: Duration,
) -> Result<usize, BrokerError> {
    if leases.is_empty() {
        return Ok(0);
    }
    let lease_us = duration_to_micros_i64(lease, "renew lease")?;
    let mut ids = Vec::with_capacity(leases.len());
    let mut gens = Vec::with_capacity(leases.len());
    for &(id, gen) in leases {
        ids.push(id);
        gens.push(gen);
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RENEW_ATTEMPT_LEASES, deadline).await?;
    let stmt = CALL_RENEW_ATTEMPT_LEASES
        .bind()
        .value(&worker_id)
        .value(&ids)
        .value(&gens)
        .value(&lease_us)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RENEW_ATTEMPT_LEASES)?;
    let renewed: i32 = column(&row, &CALL_RENEW_ATTEMPT_LEASES, "renewed")?;
    usize::try_from(renewed).map_err(|_| {
        RowDecodeError::Shape {
            statement: CALL_RENEW_ATTEMPT_LEASES.name(),
            reason: format!("negative renewed count {renewed}"),
        }
        .into()
    })
}

/// Polls `perennial_attempt_queue` for a set of `(task_run_id, claim_generation)`
/// pairs owned by `worker_id`, classifying each as running, stop-requested
/// (`state = 5`), claimed-not-begun, or claim-lost.
pub async fn poll_attempt_stop_states(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    keys: &[(Uuid, i64)],
) -> Result<HashMap<(Uuid, i64), AttemptStopState>, BrokerError> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let unique_ids: Vec<Uuid> = {
        let mut set = BTreeSet::new();
        for &(id, _) in keys {
            set.insert(id);
        }
        set.into_iter().collect()
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &POLL_ATTEMPT_STOP_STATES, deadline).await?;
    let stmt = POLL_ATTEMPT_STOP_STATES.bind().value(&unique_ids).finish();
    let rows = read_on(&mut conn, log, &stmt, deadline).await?;

    struct RawPollRow {
        worker_id: Option<i32>,
        claim_generation: Option<i64>,
        state: i16,
        stop_cause: Option<i16>,
        stop_requested_at: Option<DateTime<Utc>>,
    }

    let mut by_id: HashMap<Uuid, RawPollRow> = HashMap::with_capacity(rows.len());
    for row in &rows {
        let id: Uuid = column(row, &POLL_ATTEMPT_STOP_STATES, "task_run_id")?;
        by_id.insert(
            id,
            RawPollRow {
                worker_id: column(row, &POLL_ATTEMPT_STOP_STATES, "worker_id")?,
                claim_generation: column(row, &POLL_ATTEMPT_STOP_STATES, "claim_generation")?,
                state: column(row, &POLL_ATTEMPT_STOP_STATES, "state")?,
                stop_cause: column(row, &POLL_ATTEMPT_STOP_STATES, "stop_cause")?,
                stop_requested_at: column(row, &POLL_ATTEMPT_STOP_STATES, "stop_requested_at")?,
            },
        );
    }

    let mut out = HashMap::with_capacity(keys.len());
    for &(task_run_id, claim_generation) in keys {
        let Some(raw) = by_id.get(&task_run_id) else {
            out.insert((task_run_id, claim_generation), AttemptStopState::ClaimLost);
            continue;
        };
        if raw.worker_id != Some(worker_id) || raw.claim_generation != Some(claim_generation) {
            out.insert((task_run_id, claim_generation), AttemptStopState::ClaimLost);
            continue;
        }
        let Some(queue_state) = AttemptQueueState::from_db_code(raw.state) else {
            return Err(RowDecodeError::Shape {
                statement: POLL_ATTEMPT_STOP_STATES.name(),
                reason: format!(
                    "attempt {task_run_id} has the queue state {}, outside its CHECK",
                    raw.state
                ),
            }
            .into());
        };
        let state = match queue_state {
            AttemptQueueState::Begun => AttemptStopState::Running,
            AttemptQueueState::StopRequested => {
                let (Some(stop_cause), Some(stop_requested_at)) =
                    (raw.stop_cause, raw.stop_requested_at)
                else {
                    return Err(RowDecodeError::Shape {
                        statement: POLL_ATTEMPT_STOP_STATES.name(),
                        reason: format!(
                            "attempt {task_run_id} in state 5 is missing stop_cause or stop_requested_at"
                        ),
                    }
                    .into());
                };
                AttemptStopState::StopRequested(StopRequestFacts {
                    stop_cause: stop_cause_of(
                        POLL_ATTEMPT_STOP_STATES.name(),
                        task_run_id,
                        stop_cause,
                    )?,
                    stop_requested_at,
                })
            }
            AttemptQueueState::Claimed => AttemptStopState::ClaimedNotBegun,
            // The fence above matched the worker and the generation, which
            // only a claimed, begun or stopped entry holds
            // (CHECK `perennial_attempt_queue_worker_by_state`).
            AttemptQueueState::Waiting
            | AttemptQueueState::Parked
            | AttemptQueueState::WaitsForLimitPlace
            | AttemptQueueState::ArrivesWhenDue => {
                return Err(RowDecodeError::Shape {
                    statement: POLL_ATTEMPT_STOP_STATES.name(),
                    reason: format!(
                        "attempt {task_run_id} in queue state {} holds a worker and a claim \
                         generation (CHECK perennial_attempt_queue_worker_by_state)",
                        raw.state
                    ),
                }
                .into())
            }
        };
        out.insert((task_run_id, claim_generation), state);
    }

    Ok(out)
}

#[cfg(test)]
mod stop_cause_tests {
    use super::*;

    #[test]
    fn each_stored_stop_cause_decodes_and_another_code_is_a_defect() {
        let attempt = Uuid::from_u128(5);
        // The codes of CHECK perennial_attempt_queue_stop_by_state.
        for (code, cause) in [
            (3, AttemptStopCause::TaskRunCancel),
            (4, AttemptStopCause::WorkflowRunEnding),
            (6, AttemptStopCause::StoppedByWorkflowCode),
            (7, AttemptStopCause::TaskRunCancelByRun),
        ] {
            assert_eq!(stop_cause_of("s", attempt, code).expect("a cause"), cause);
        }
        for code in [0, 1, 2, 5, 8, 9] {
            match stop_cause_of("s", attempt, code) {
                Err(RowDecodeError::Shape { statement, reason }) => {
                    assert_eq!(statement, "s");
                    assert!(reason.contains(&format!("stop cause {code}")), "{reason}");
                }
                other => panic!("expected a shape error, got {other:?}"),
            }
        }
    }

    #[test]
    fn input_keys_by_leaf_groups_keys_without_per_item_leaf_names() {
        use crate::history::identity::uuid7::mint_task_id_at;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let mut class_meta = HashMap::new();
        class_meta.insert(1, RetentionClassMeta::Period { leaf_days: 7 });
        let base_ms = 1_800_000_000_000_i64;
        let keys: Vec<TaskRunInputKey> = (0..64)
            .map(|i| TaskRunInputKey {
                task_run_id: mint_task_id_at(base_ms + i64::from(i) * 1_000).expect("uuid7"),
                retention_class_id: 1,
                attempt: 1,
                workflow_run_id: None,
            })
            .collect();

        let before_one = alloc_count_of_this_thread();
        let grouped_one = input_keys_by_leaf(&keys[..1], &class_meta).expect("group 1");
        let allocs_one = alloc_count_of_this_thread() - before_one;

        let before_64 = alloc_count_of_this_thread();
        let grouped_64 = input_keys_by_leaf(&keys, &class_meta).expect("group 64");
        let allocs_64 = alloc_count_of_this_thread() - before_64;

        assert_eq!(grouped_one.len(), 1);
        assert_eq!(grouped_64.len(), 1);
        assert_eq!(grouped_64[0].1.len(), 64);
        // Adding 63 more keys in the same leaf only grows the Vec (<= 6 reallocs),
        // making 0 additional leaf-name allocations (previously 63 * 3 leaf names).
        let delta = allocs_64.saturating_sub(allocs_one);
        assert!(
            delta <= 8,
            "expected <= 8 extra allocs for 64 vs 1 keys in 1 leaf (allocs_one={allocs_one}, \
             allocs_64={allocs_64}, delta={delta})"
        );
    }

    #[test]
    fn contiguous_seat_ends_happy_path_skips_temp_expected_and_read_vecs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let run_id = Uuid::from_u128(42);
        let attempt = FRESH_RULE_PROBE_DEPTH + 1;
        let rows: Vec<(i16, i16)> = (1..attempt)
            .rev()
            .map(|prev| (prev, SeatEndCode::BodyEnded.to_db_code()))
            .collect();

        let before = alloc_count_of_this_thread();
        let seat_ends = contiguous_seat_ends(run_id, attempt, rows).expect("contiguous");
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(
            seat_ends.len(),
            usize::try_from(FRESH_RULE_PROBE_DEPTH).expect("positive depth")
        );
        // Only the returned Vec<SeatEndCode> allocates (1 alloc vs 3 before).
        assert_eq!(allocs, 1, "expected 1 alloc (output Vec), got {allocs}");
    }
}
