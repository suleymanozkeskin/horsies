//! The claim side of the task lifecycle on the statement layer, one 0004
//! function each:
//! - [`claim_pass`]: `horsies_claim`, one claim pass with a budget per
//!   execution class and the routes of the worker's claim plan.
//! - [`start_attempt`]: `horsies_start_attempt`, the RUNNING write of one
//!   claimed task (and the node write of a workflow task). It writes no
//!   runner beat: the worker's runner beats cover the attempt from its next
//!   pass, and the stale RUNNING rule judges the attempt from its
//!   `started_at` until then. A started workflow task returns the node that
//!   links it ([`RunWorkflow`]).
//! - [`release_claims`]: `horsies_release_claims`, the return of claimed rows
//!   that no child started.
//! - [`release_unstarted_attempt`], with `horsies_release_unstarted_attempt`
//!   of migration 1018: the return of the row of an attempt whose child ran
//!   no task code, CLAIMED or RUNNING with no finalizing marker, which no
//!   claim takes again before its reclaim wait.
//! - [`release_unregistered_claims`], with
//!   `horsies_release_unregistered_claims` of migration 1033: the return of
//!   claims of task names that the worker does not register, while a live
//!   worker that can run them exists, or while the grace of a row that no
//!   live worker can run runs.
//!
//! And one read with no 0004 function:
//! - [`count_queue_starts`]: the start check of soft-cap mode, the count of
//!   each capped queue that has held rows.
//!
//! Each is one statement in autocommit on a [`CorePool`], so its locks end
//! with the statement. The claim pass and the start check are batch work
//! ([`CheckoutClass::Batch`]); the start and the release are per-task writes
//! ([`CheckoutClass::Reserved`]). The start is a child write with the bounds
//! of [`crate::broker::child_writes`].
//!
//! A row that breaks the function's row contract is
//! [`BrokerError::ClaimContract`]; a column that does not decode is
//! [`BrokerError::RowDecode`]; a failed statement is
//! [`BrokerError::Statement`].

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::child_writes::connection_for;
use crate::broker::core_rows::{column, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::config::bounded::BoundedU32;
use crate::core::config::recovery::NoCapableWorkerGraceMs;
use crate::core::config::worker_profile::{
    MAX_ISOLATED_CHILDREN, MAX_SEATS_PER_SHARED_ASYNC_CHILD, MAX_SEATS_PER_SHARED_THREAD_CHILD,
    MAX_SHARED_ASYNC_CHILDREN, MAX_SHARED_THREAD_CHILDREN,
};
use crate::core::lifecycle::OwnedClaim;
use crate::core::task::Execution;
use crate::core::workflow::spec::MAX_WORKFLOW_NODES;
use crate::db::{
    CheckoutClass, CorePool, ParameterType, PooledConnection, Row, TypedStatement, WorkDeadline,
};
use crate::events::{Priority, RunTrace, TraceCarrierText};
use crate::telemetry::trace_carrier::{StoredTraceId, TRACE_ID_BYTES};
use crate::worker::claim_skips::SKIP_SPAN;
use crate::worker::executor::protocol::TaskOrigin;
use crate::worker::retry::RECLAIM_FLOOR;

/// The most rows one release statement takes (the bound of
/// `horsies_release_claims`).
pub const MAX_RELEASED_CLAIMS: usize = 1000;

/// `horsies_claim` (migration 1026). Parameters in order: worker id,
/// queues, queue priorities, queue caps, hard cap mode, budgets, routes,
/// prefetch buffer, claims per worker, claim batch, cluster cap, lease in
/// ms, lock keys, skipped task names, the taken slots or seats of each
/// budget, the live task ids.
static CLAIM_PASS: TypedStatement = TypedStatement::new(
    "claim_pass",
    "SELECT * FROM horsies_claim($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
     $15, $16)",
    &[
        ParameterType::Text,
        ParameterType::Jsonb,
        ParameterType::Jsonb,
        ParameterType::Jsonb,
        ParameterType::Bool,
        ParameterType::Jsonb,
        ParameterType::Jsonb,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Jsonb,
        ParameterType::TextArray,
        ParameterType::Jsonb,
        ParameterType::UuidArray,
    ],
);

/// `horsies_start_attempt`. Parameters in order: task id, worker id, claim
/// generation, pid, host name, process name.
static START_ATTEMPT: TypedStatement = TypedStatement::new(
    "start_attempt",
    "SELECT * FROM horsies_start_attempt($1, $2, $3, $4, $5, $6)",
    &[
        ParameterType::Uuid,
        ParameterType::Text,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// `horsies_release_claims`. Parameters in order: task ids, claim
/// generations, worker id, placement.
static RELEASE_CLAIMS: TypedStatement = TypedStatement::new(
    "release_claims",
    "SELECT * FROM horsies_release_claims($1, $2, $3, $4)",
    &[
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// `horsies_release_unregistered_claims` (migration 1033). Parameters in
/// order: task ids, claim generations, worker id, reclaim delays in seconds,
/// the grace of a row that no live worker can run in milliseconds, the cap
/// of the wait of such a row in milliseconds.
static RELEASE_UNREGISTERED_CLAIMS: TypedStatement = TypedStatement::new(
    "release_unregistered_claims",
    "SELECT * FROM horsies_release_unregistered_claims($1, $2, $3, $4, $5, $6)",
    &[
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::Text,
        ParameterType::Float8Array,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// The widest random part added to [`RECLAIM_FLOOR`] in the wait of a row
/// that the return of an unregistered claim sent back, drawn per
/// row. The rows of one return come back spread over this span, not at one
/// instant, so they do not reach the next claims as one block.
pub(crate) const UNREGISTERED_RECLAIM_JITTER: Duration = Duration::from_secs(1);

/// The longest wait of a row that the return of an unregistered claim sent
/// back to wait for a worker that can run it (`AWAITING_CAPABLE_WORKER`).
/// Each wait of such a row is as long as the time that it waited so far, at
/// least its reclaim delay, and at most this cap: [`SKIP_SPAN`]. A worker that
/// can run the row publishes that at its liveness take, before its first
/// claim; the row then waits at most the rest of its current wait. A longer
/// cap would save no claim of the workers that skip the name (each claims
/// it at most once per [`SKIP_SPAN`]) and would make the row later.
pub(crate) const AWAITING_RETURN_DELAY_CAP: Duration = SKIP_SPAN;

/// [`AWAITING_RETURN_DELAY_CAP`] in milliseconds, the unit of the return
/// statement (1 to 86,400,000 there).
const AWAITING_RETURN_DELAY_CAP_MS: i64 = {
    let millis = AWAITING_RETURN_DELAY_CAP.as_millis();
    assert!(millis >= 1);
    assert!(millis <= 86_400_000);
    millis as i64
};

/// `horsies_release_unstarted_attempt`. Parameters in order: task id, claim
/// generation, worker id, reclaim delay in seconds.
static RELEASE_UNSTARTED_ATTEMPT: TypedStatement = TypedStatement::new(
    "release_unstarted_attempt",
    "SELECT * FROM horsies_release_unstarted_attempt($1, $2, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Text,
        ParameterType::Float8,
    ],
);

/// The start check of soft-cap mode, one row per queue that has a row it
/// counts: the queue's RUNNING rows on every worker, and its rows CLAIMED by
/// the worker at one of the given claims. Parameters in order: the queues,
/// the worker id, the task ids and the claim generations of the claims.
static COUNT_QUEUE_STARTS: TypedStatement = TypedStatement::new(
    "count_queue_starts",
    "SELECT t.queue_name::text AS queue_name, \
            count(*) FILTER (WHERE t.status = 'RUNNING') AS running, \
            count(*) FILTER (WHERE t.status = 'CLAIMED') AS started_not_running \
     FROM horsies_tasks t \
     WHERE t.queue_name = ANY($1::text[]) \
       AND (t.status = 'RUNNING' \
            OR (t.status = 'CLAIMED' \
                AND t.claimed_by_worker_id = $2 \
                AND (t.id, t.claimed_at) IN ( \
                    SELECT s.id, s.claimed_at \
                    FROM unnest($3::uuid[], $4::timestamptz[]) AS s(id, claimed_at)))) \
     GROUP BY t.queue_name",
    &[
        ParameterType::TextArray,
        ParameterType::Text,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
    ],
);

// ---------------------------------------------------------------------------
// Claim pass
// ---------------------------------------------------------------------------

/// The budgets and routes of one claim pass: the capacity of each budget
/// class, and the budget class that each served row class claims into
/// (Python `ClaimPlan`). Every route names a budget that the pass holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimClasses {
    budgets: HashMap<Execution, u32>,
    routes: HashMap<Execution, Execution>,
}

/// A route names a budget class that the claim pass does not hold. The
/// worker builds both maps from one claim plan, so this is a defect of the
/// plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the route of {} rows names the budget {}, which the claim pass does not hold",
    .row_class.as_str(),
    .budget_class.as_str()
)]
pub struct UnheldBudget {
    pub row_class: Execution,
    pub budget_class: Execution,
}

impl ClaimClasses {
    /// The classes of a pass. A worker that serves nothing passes two empty
    /// maps.
    ///
    /// Errors: [`UnheldBudget`] for the first route whose budget class has no
    /// budget.
    pub fn new(
        budgets: HashMap<Execution, u32>,
        routes: HashMap<Execution, Execution>,
    ) -> Result<ClaimClasses, UnheldBudget> {
        match routes
            .iter()
            .find(|(_, budget_class)| !budgets.contains_key(budget_class))
        {
            Some((row_class, budget_class)) => Err(UnheldBudget {
                row_class: *row_class,
                budget_class: *budget_class,
            }),
            None => Ok(ClaimClasses { budgets, routes }),
        }
    }

    /// `p_budgets`: `{budget class: capacity}`.
    fn budgets_json(&self) -> serde_json::Value {
        serde_json::Value::Object(
            self.budgets
                .iter()
                .map(|(class, capacity)| (class.as_str().to_owned(), (*capacity).into()))
                .collect(),
        )
    }

    /// `p_routes`: `{row class: budget class}`.
    fn routes_json(&self) -> serde_json::Value {
        serde_json::Value::Object(
            self.routes
                .iter()
                .map(|(row_class, budget_class)| {
                    (
                        row_class.as_str().to_owned(),
                        budget_class.as_str().to_owned().into(),
                    )
                })
                .collect(),
        )
    }
}

/// The arguments of one claim pass.
#[derive(Debug, Clone)]
pub struct ClaimPassRequest {
    pub worker_id: String,
    /// The queues of the pass, in claim order.
    pub queues: Vec<String>,
    /// The priority of each served queue.
    pub queue_priority: HashMap<String, i32>,
    /// `max_concurrency` of the capped queues only.
    pub queue_max_concurrency: HashMap<String, u32>,
    /// `prefetch_buffer == 0`: the budgets count RUNNING and live CLAIMED rows.
    pub hard_cap_mode: bool,
    pub classes: ClaimClasses,
    pub prefetch_buffer: u32,
    pub max_claim_per_worker: u32,
    pub max_claim_batch: u32,
    pub cluster_wide_cap: Option<u32>,
    /// The lease of every claim of the pass. Every claim has a lease (the
    /// function refuses a lease that is not above 0).
    pub claim_lease_ms: NonZeroU32,
    /// The advisory keys of the cap accounting; the function takes them in
    /// ascending order.
    pub lock_keys: Vec<i64>,
    /// The task names whose rows the pass neither plans nor takes.
    pub skipped_task_names: SkippedTaskNames,
    /// What the children of the claiming worker take now: the slots or
    /// seats of each budget, and the live tasks, whose rows the pass neither
    /// plans nor takes.
    pub local_taken: LocalTaken,
}

/// The most task names that one claim pass skips: the bound of
/// `p_skip_task_names` of `horsies_claim` (migration 1020).
pub(crate) const MAX_SKIPPED_TASK_NAMES: usize = 256;

/// The task names that one claim pass does not take
/// (`p_skip_task_names` of `horsies_claim`): rows of these names are
/// neither planned nor taken, from either arm. At most 256 names
/// (`MAX_SKIPPED_TASK_NAMES`), each once. A worker skips a name for a
/// bounded span after it returned a row of that name to the queue because
/// another worker can run it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedTaskNames {
    names: Vec<String>,
}

/// More distinct task names than one claim pass skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a claim pass skips at most {MAX_SKIPPED_TASK_NAMES} task names, not {given}")]
pub(crate) struct TooManySkippedTaskNames {
    pub(crate) given: usize,
}

impl SkippedTaskNames {
    /// A pass that skips no task name.
    pub fn none() -> SkippedTaskNames {
        SkippedTaskNames { names: Vec::new() }
    }

    /// The distinct names of `names`, in their first order. Pure.
    ///
    /// Errors: [`TooManySkippedTaskNames`] for more than
    /// [`MAX_SKIPPED_TASK_NAMES`] distinct names.
    pub(crate) fn of_names(
        names: impl IntoIterator<Item = String>,
    ) -> Result<SkippedTaskNames, TooManySkippedTaskNames> {
        let mut seen: HashSet<String> = HashSet::new();
        let distinct: Vec<String> = names
            .into_iter()
            .filter(|name| seen.insert(name.clone()))
            .collect();
        match distinct.len() <= MAX_SKIPPED_TASK_NAMES {
            true => Ok(SkippedTaskNames { names: distinct }),
            false => Err(TooManySkippedTaskNames {
                given: distinct.len(),
            }),
        }
    }

    /// The names, each once.
    #[cfg(test)]
    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }
}

/// The most live tasks of one claim pass: the most seats of one worker
/// profile, [`MAX_ISOLATED_CHILDREN`] isolated children,
/// [`MAX_SHARED_ASYNC_CHILDREN`] × [`MAX_SEATS_PER_SHARED_ASYNC_CHILD`]
/// shared async seats and [`MAX_SHARED_THREAD_CHILDREN`] ×
/// [`MAX_SEATS_PER_SHARED_THREAD_CHILD`] shared thread seats (1,287,168).
/// The bound of `p_live_task_ids` of `horsies_claim` (migration 1026).
pub(crate) const MAX_LIVE_TASK_IDS: usize = (MAX_ISOLATED_CHILDREN
    + MAX_SHARED_ASYNC_CHILDREN * MAX_SEATS_PER_SHARED_ASYNC_CHILD
    + MAX_SHARED_THREAD_CHILDREN * MAX_SEATS_PER_SHARED_THREAD_CHILD)
    as usize;

/// The slots or seats of each budget class that are taken on the claiming
/// worker now (`p_local_taken` of `horsies_claim`): by a run, by a child
/// that may still run the code of an ended run (its exit is not seen yet),
/// by a task that waits for a child, and by a row held for its queue cap.
/// A run whose row stale recovery or another claim moved keeps its slot or
/// seat taken until its child can no longer run it, so this count can be
/// above the worker's rows in flight. A kind of child that the worker does
/// not run has 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TakenPerBudget {
    pub(crate) isolated: u32,
    pub(crate) shared_async: u32,
    pub(crate) shared_thread: u32,
}

impl TakenPerBudget {
    /// The slots or seats of the budget `class` that are taken.
    fn of(&self, class: Execution) -> u32 {
        match class {
            Execution::Isolated => self.isolated,
            Execution::SharedAsync => self.shared_async,
            Execution::SharedThread => self.shared_thread,
        }
    }

    /// These counts and `other`, budget by budget. Pure.
    pub(crate) fn and(self, other: TakenPerBudget) -> TakenPerBudget {
        TakenPerBudget {
            isolated: self.isolated.saturating_add(other.isolated),
            shared_async: self.shared_async.saturating_add(other.shared_async),
            shared_thread: self.shared_thread.saturating_add(other.shared_thread),
        }
    }

    /// One taken slot or seat of the budget `class`. Pure.
    pub(crate) fn one_of(class: Execution) -> TakenPerBudget {
        let none = TakenPerBudget::default();
        match class {
            Execution::Isolated => TakenPerBudget {
                isolated: 1,
                ..none
            },
            Execution::SharedAsync => TakenPerBudget {
                shared_async: 1,
                ..none
            },
            Execution::SharedThread => TakenPerBudget {
                shared_thread: 1,
                ..none
            },
        }
    }
}

/// What the children of the claiming worker take now, for one claim pass:
/// the slots or seats of each budget ([`TakenPerBudget`]), and the distinct
/// ids of the live tasks: a task that a child of the worker runs, or that a
/// child may still run because its exit is not seen yet (the run ended, was
/// stopped, or left work on its loop). The pass counts a budget as taken by
/// the greater of its rows in flight and these slots or seats, and takes no
/// row of a live task: the next attempt of a task never starts on the
/// worker while a child of it may still run an earlier attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTaken {
    taken: TakenPerBudget,
    live_task_ids: Vec<Uuid>,
}

/// More live tasks than one claim pass sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a claim pass sends at most {MAX_LIVE_TASK_IDS} live tasks, not {given}")]
pub(crate) struct TooManyLiveTasks {
    pub(crate) given: usize,
}

impl LocalTaken {
    /// A pass whose caller runs no task: each budget is taken by its rows in
    /// flight alone, and the pass leaves out no task. The claim pass of the
    /// Python binding, whose caller dispatches the rows itself.
    pub fn none() -> LocalTaken {
        LocalTaken {
            taken: TakenPerBudget::default(),
            live_task_ids: Vec::new(),
        }
    }

    /// What the children of a worker take: `taken`, and the distinct ids of
    /// `live_task_ids` in their first order. Pure.
    ///
    /// Errors: [`TooManyLiveTasks`] for more than [`MAX_LIVE_TASK_IDS`]
    /// distinct ids.
    pub(crate) fn of_children(
        taken: TakenPerBudget,
        live_task_ids: impl IntoIterator<Item = Uuid>,
    ) -> Result<LocalTaken, TooManyLiveTasks> {
        let mut seen: HashSet<Uuid> = HashSet::new();
        let distinct: Vec<Uuid> = live_task_ids
            .into_iter()
            .filter(|task_id| seen.insert(*task_id))
            .collect();
        match distinct.len() <= MAX_LIVE_TASK_IDS {
            true => Ok(LocalTaken {
                taken,
                live_task_ids: distinct,
            }),
            false => Err(TooManyLiveTasks {
                given: distinct.len(),
            }),
        }
    }

    /// `p_local_taken`: `{budget class: taken slots or seats}` for each
    /// budget of `classes`, so the function reads one count per budget of
    /// the pass.
    fn taken_json(&self, classes: &ClaimClasses) -> serde_json::Value {
        serde_json::Value::Object(
            classes
                .budgets
                .keys()
                .map(|class| (class.as_str().to_owned(), self.taken.of(*class).into()))
                .collect(),
        )
    }

    /// The taken slots or seats of each budget.
    #[cfg(test)]
    pub(crate) fn taken(&self) -> TakenPerBudget {
        self.taken
    }

    /// The live task ids, each once.
    #[cfg(test)]
    pub(crate) fn live_task_ids(&self) -> &[Uuid] {
        &self.live_task_ids
    }
}

/// One row the pass claimed: everything the worker needs to dispatch it and
/// to write a failed attempt with no read before the write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedRow {
    pub id: Uuid,
    pub task_name: String,
    pub queue_name: String,
    /// The encoded task input as one JSON value, as the send wrote it.
    pub input: String,
    pub task_options: Option<String>,
    pub execution: Execution,
    pub task_origin: TaskOrigin,
    /// The claim generation of this claim.
    pub claimed_at: DateTime<Utc>,
    /// The retries the row used before this claim, from 0.
    pub retry_count: i32,
    pub max_retries: i32,
    /// The trace carrier that the send stored on the row
    /// (`trace_carrier`), for the run frame of each attempt.
    pub trace: RunTrace,
    /// The trace id that the send stored on the row (`trace_id`), for the
    /// log records of each attempt.
    pub trace_id: StoredTraceId,
    /// The priority of the row's queue: 1 is claimed first, 100 last.
    pub priority: Priority,
    /// When the row was due: its send, the end of its send delay, or its
    /// retry time (database clock). `claimed_at - enqueued_at` is its wait
    /// in the queue.
    pub enqueued_at: DateTime<Utc>,
    /// When this worker read the claim result.
    pub read: ClaimRead,
}

/// When the worker read a claim result: the monotonic time, where the
/// durations that start at the claim begin, and the wall time of the
/// worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimRead {
    pub at: tokio::time::Instant,
    pub wall: DateTime<Utc>,
}

impl ClaimRead {
    /// The read at this moment.
    pub fn now() -> Self {
        Self {
            at: tokio::time::Instant::now(),
            wall: Utc::now(),
        }
    }
}

/// Whether the pass took every row of its plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimTake {
    /// The pass took every planned row, or planned none.
    Full,
    /// The pass took fewer rows than it planned (rows locked by another
    /// session, for example); `short_by` rows were left.
    Short { short_by: NonZeroU32 },
}

/// What one claim pass returned: the claimed rows in claim order and
/// whether the take was short.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimPass {
    pub claimed: Vec<ClaimedRow>,
    pub take: ClaimTake,
}

/// The columns of one `horsies_claim` row, as returned.
#[derive(Debug, Clone, Default)]
struct ClaimWireRow {
    row_kind: String,
    id: Option<Uuid>,
    task_name: Option<String>,
    queue_name: Option<String>,
    input: Option<String>,
    task_options: Option<String>,
    execution: Option<String>,
    task_origin: Option<String>,
    claimed_at: Option<DateTime<Utc>>,
    retry_count: Option<i32>,
    max_retries: Option<i32>,
    trace_carrier: Option<String>,
    trace_id: Option<Vec<u8>>,
    priority: Option<i32>,
    enqueued_at: Option<DateTime<Utc>>,
    short_by: Option<i32>,
}

/// Run one claim pass: `horsies_claim` on `pool`, as batch work.
///
/// Claims rows (CLAIMED, a new claim generation, a lease) in the same
/// statement; writes nothing else. Does not dispatch, start or release a
/// row.
///
/// Errors: [`BrokerError::InvalidClaimArgument`] for a count that the
/// function's integer arguments cannot hold (refused, never clamped; nothing
/// sent); [`BrokerError::Statement`]; [`BrokerError::RowDecode`];
/// [`BrokerError::ClaimContract`] for rows that break the claim's row
/// contract. After `OutcomeUnknown` the pass may have claimed rows; they
/// return to the queue when their lease expires.
pub(crate) async fn claim_pass(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimPassRequest,
) -> Result<ClaimPass, BrokerError> {
    let prefetch_buffer = claim_integer("prefetch_buffer", request.prefetch_buffer)?;
    let max_claim_per_worker = claim_integer("max_claim_per_worker", request.max_claim_per_worker)?;
    let max_claim_batch = claim_integer("max_claim_batch", request.max_claim_batch)?;
    let cluster_wide_cap = request
        .cluster_wide_cap
        .map(|cap| claim_integer("cluster_wide_cap", cap))
        .transpose()?;
    let queues = serde_json::to_value(&request.queues)?;
    let queue_priority = serde_json::to_value(&request.queue_priority)?;
    let queue_max_concurrency = serde_json::to_value(&request.queue_max_concurrency)?;
    let lock_keys = serde_json::to_value(&request.lock_keys)?;
    let budgets = request.classes.budgets_json();
    let routes = request.classes.routes_json();
    let local_taken = request.local_taken.taken_json(&request.classes);
    let lease_ms = i64::from(request.claim_lease_ms.get());
    let statement = &CLAIM_PASS;
    let bound = statement
        .bind()
        .value(&request.worker_id)
        .value(&queues)
        .value(&queue_priority)
        .value(&queue_max_concurrency)
        .value(&request.hard_cap_mode)
        .value(&budgets)
        .value(&routes)
        .value(&prefetch_buffer)
        .value(&max_claim_per_worker)
        .value(&max_claim_batch)
        .value(&cluster_wide_cap)
        .value(&lease_ms)
        .value(&lock_keys)
        .value(&request.skipped_task_names.names)
        .value(&local_taken)
        .value(&request.local_taken.live_task_ids)
        .finish();
    log.log(statement);
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let wire = rows
        .iter()
        .map(|row| claim_wire_row(row, statement))
        .collect::<Result<Vec<_>, _>>()?;
    let pass = decode_claim_pass(wire, ClaimRead::now()).map_err(BrokerError::ClaimContract)?;
    tracing::debug!(
        worker_id = %request.worker_id,
        count = pass.claimed.len(),
        take = ?pass.take,
        "claim pass completed",
    );
    Ok(pass)
}

/// A count as the function's `integer` argument.
fn claim_integer(name: &str, value: u32) -> Result<i32, BrokerError> {
    i32::try_from(value).map_err(|_| {
        BrokerError::InvalidClaimArgument(format!(
            "{name} = {value} exceeds the claim function's integer range (max {})",
            i32::MAX
        ))
    })
}

fn claim_wire_row(row: &Row, statement: &TypedStatement) -> Result<ClaimWireRow, BrokerError> {
    Ok(ClaimWireRow {
        row_kind: column(row, statement, "row_kind")?,
        id: column(row, statement, "id")?,
        task_name: column(row, statement, "task_name")?,
        queue_name: column(row, statement, "queue_name")?,
        input: column(row, statement, "input")?,
        task_options: column(row, statement, "task_options")?,
        execution: column(row, statement, "execution")?,
        task_origin: column(row, statement, "task_origin")?,
        claimed_at: column(row, statement, "claimed_at")?,
        retry_count: column(row, statement, "retry_count")?,
        max_retries: column(row, statement, "max_retries")?,
        trace_carrier: column(row, statement, "trace_carrier")?,
        trace_id: column(row, statement, "trace_id")?,
        priority: column(row, statement, "priority")?,
        enqueued_at: column(row, statement, "enqueued_at")?,
        short_by: column(row, statement, "short_by")?,
    })
}

/// The claimed rows in claim order and at most one `SHORT` row; each
/// claimed row carries `read`, when the worker read the result. Pure but
/// the warning of a stored carrier over its bound ([`stored_trace_of`]).
///
/// Errors: the contract breach as text: a row kind other than `CLAIMED` and
/// `SHORT`, a second `SHORT` row, a `CLAIMED` row with a column missing or
/// with `short_by`, a `SHORT` row with a task column or a count that is not
/// above 0, an unknown execution class, a retry count below 0, a priority
/// outside 1 to 100.
fn decode_claim_pass(rows: Vec<ClaimWireRow>, read: ClaimRead) -> Result<ClaimPass, String> {
    let mut claimed = Vec::with_capacity(rows.len());
    let mut take = ClaimTake::Full;
    for row in rows {
        match row.row_kind.as_str() {
            "CLAIMED" => claimed.push(decode_claimed_row(row, read)?),
            "SHORT" => {
                let short_by = decode_short_row(row)?;
                take = match take {
                    ClaimTake::Full => ClaimTake::Short { short_by },
                    ClaimTake::Short { .. } => {
                        return Err("horsies_claim returned a second SHORT row".to_owned())
                    }
                };
            }
            other => return Err(format!("horsies_claim returned row kind {other:?}")),
        }
    }
    Ok(ClaimPass { claimed, take })
}

fn decode_claimed_row(row: ClaimWireRow, read: ClaimRead) -> Result<ClaimedRow, String> {
    if row.short_by.is_some() {
        return Err("a CLAIMED row of horsies_claim carries short_by".to_owned());
    }
    let required = |name: &str| format!("a CLAIMED row of horsies_claim has no {name}");
    let id = row.id.ok_or_else(|| required("id"))?;
    let execution_text = row.execution.ok_or_else(|| required("execution"))?;
    // Python `parse_row_class` (`clients/python/horsies/core/worker/row_class.py:75-88`):
    // the refusal names the task and the stored value.
    let execution = Execution::from_stored(&execution_text).ok_or_else(|| {
        format!(
            "a CLAIMED row of horsies_claim: claimed task {id} has execution \
             {execution_text:?}, which is not an Execution value"
        )
    })?;
    let task_origin_text = row.task_origin.ok_or_else(|| required("task_origin"))?;
    let task_origin = TaskOrigin::parse(&task_origin_text).map_err(|refusal| {
        format!("a CLAIMED row of horsies_claim: claimed task {id}: {refusal}")
    })?;
    // The table holds `retry_count >= 0` and `priority BETWEEN 1 AND 100`.
    let retry_count = row.retry_count.ok_or_else(|| required("retry_count"))?;
    if retry_count < 0 {
        return Err(format!(
            "a CLAIMED row of horsies_claim: claimed task {id} has retry count {retry_count}"
        ));
    }
    let stored_priority = row.priority.ok_or_else(|| required("priority"))?;
    let priority = u32::try_from(stored_priority)
        .ok()
        .and_then(|priority| Priority::try_from(priority).ok())
        .ok_or_else(|| {
            format!(
                "a CLAIMED row of horsies_claim: claimed task {id} has priority \
                 {stored_priority}, outside 1 to 100"
            )
        })?;
    Ok(ClaimedRow {
        id,
        task_name: row.task_name.ok_or_else(|| required("task_name"))?,
        queue_name: row.queue_name.ok_or_else(|| required("queue_name"))?,
        input: row.input.ok_or_else(|| required("input"))?,
        task_options: row.task_options,
        execution,
        task_origin,
        claimed_at: row.claimed_at.ok_or_else(|| required("claimed_at"))?,
        retry_count,
        max_retries: row.max_retries.ok_or_else(|| required("max_retries"))?,
        trace: stored_trace_of(id, row.trace_carrier),
        trace_id: stored_trace_id_of(id, row.trace_id),
        priority,
        enqueued_at: row.enqueued_at.ok_or_else(|| required("enqueued_at"))?,
        read,
    })
}

/// The trace of a claimed row from its stored `trace_carrier`: no carrier
/// for `NULL`, else the carrier text.
///
/// The send stores a carrier of at most
/// [`crate::telemetry::trace_carrier::MAX_TRACE_CARRIER_BYTES`] bytes, so a
/// stored text over [`crate::events::MAX_EVENT_TRACE_CARRIER_CHARS`]
/// characters was not written by a send. A trace never fails a claim: the
/// row runs with no carrier, and a warning names the task and the length.
fn stored_trace_of(task_id: Uuid, trace_carrier: Option<String>) -> RunTrace {
    let Some(text) = trace_carrier else {
        return RunTrace::NoCarrier;
    };
    match TraceCarrierText::new(text) {
        Ok(text) => RunTrace::Carrier { text },
        Err(over) => {
            tracing::warn!(
                task_id = %task_id,
                chars = over.chars,
                bound = over.bound,
                "claimed task {task_id} has a stored trace carrier of {} characters, over the \
                 bound of {}; the attempt runs with no carrier",
                over.chars,
                over.bound,
            );
            RunTrace::NoCarrier
        }
    }
}

/// The trace id of a row from its stored `trace_id`: none for `NULL`, else
/// the 16 bytes. The table holds 16 bytes; another length was not written by
/// a send, and it does not fail the read (the claim, the stale RUNNING scan):
/// the row reads with no trace id, and a warning names the task and the
/// length.
pub(crate) fn stored_trace_id_of(task_id: Uuid, trace_id: Option<Vec<u8>>) -> StoredTraceId {
    let Some(bytes) = trace_id else {
        return StoredTraceId::NoTraceId;
    };
    match <[u8; TRACE_ID_BYTES]>::try_from(bytes.as_slice()) {
        Ok(id) => StoredTraceId::TraceId(id),
        Err(_other_length) => {
            tracing::warn!(
                task_id = %task_id,
                bytes = bytes.len(),
                "task {task_id} has a stored trace id of {} bytes, not {TRACE_ID_BYTES}; \
                 its log records carry no trace id",
                bytes.len(),
            );
            StoredTraceId::NoTraceId
        }
    }
}

fn decode_short_row(row: ClaimWireRow) -> Result<NonZeroU32, String> {
    let ClaimWireRow {
        row_kind: _,
        id,
        task_name,
        queue_name,
        input,
        task_options,
        execution,
        task_origin,
        claimed_at,
        retry_count,
        max_retries,
        trace_carrier,
        trace_id,
        priority,
        enqueued_at,
        short_by,
    } = row;
    let task_columns = [
        id.is_some(),
        task_name.is_some(),
        queue_name.is_some(),
        input.is_some(),
        task_options.is_some(),
        execution.is_some(),
        task_origin.is_some(),
        claimed_at.is_some(),
        retry_count.is_some(),
        max_retries.is_some(),
        trace_carrier.is_some(),
        trace_id.is_some(),
        priority.is_some(),
        enqueued_at.is_some(),
    ];
    if task_columns.contains(&true) {
        return Err("a SHORT row of horsies_claim carries a task column".to_owned());
    }
    let short_by = short_by.ok_or("a SHORT row of horsies_claim has no short_by")?;
    u32::try_from(short_by)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(|| format!("a SHORT row of horsies_claim has short_by {short_by}"))
}

// ---------------------------------------------------------------------------
// Start
// ---------------------------------------------------------------------------

/// The RUNNING write of one claimed task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartAttempt {
    pub task_id: Uuid,
    /// The worker and the claim generation that hold the row.
    pub fence: OwnedClaim,
    /// The process that runs the task.
    pub worker_pid: i32,
    pub worker_hostname: String,
    pub worker_process_name: String,
}

impl StartAttempt {
    /// The start of `task_id` under `fence` by the process `worker_pid` on
    /// `worker_hostname`: the process name is `worker-<pid>`. Pure.
    pub fn of_process(
        task_id: Uuid,
        fence: OwnedClaim,
        worker_pid: i32,
        worker_hostname: String,
    ) -> StartAttempt {
        StartAttempt {
            task_id,
            fence,
            worker_pid,
            worker_hostname,
            worker_process_name: format!("worker-{worker_pid}"),
        }
    }
}

/// Why a start wrote nothing: the first reason that holds, in the
/// function's order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMiss {
    /// The row is CLAIMED by this worker (any claim generation) and its
    /// `good_until` passed: the expiry applies.
    DeadlinePassed,
    /// The row is absent, or its status, owner or claim generation differs.
    NotHeld,
    /// The claim of this generation expired.
    LeaseExpired,
    /// The workflow of the task is PAUSED.
    RunPaused,
    /// The workflow of the task is CANCELLED.
    RunCancelled,
    /// The workflow of the task is EXPIRED (a paused workflow that passed its
    /// age policy).
    RunExpired,
    /// No live node links the workflow task.
    NodeNotLinked,
}

impl StartMiss {
    /// The function's `miss_reason` text of this miss.
    pub const fn as_str(self) -> &'static str {
        match self {
            StartMiss::DeadlinePassed => "DEADLINE_PASSED",
            StartMiss::NotHeld => "NOT_HELD",
            StartMiss::LeaseExpired => "LEASE_EXPIRED",
            StartMiss::RunPaused => "RUN_PAUSED",
            StartMiss::RunCancelled => "RUN_CANCELLED",
            StartMiss::RunExpired => "RUN_EXPIRED",
            StartMiss::NodeNotLinked => "NODE_NOT_LINKED",
        }
    }

    fn from_wire(value: &str) -> Option<StartMiss> {
        match value {
            "DEADLINE_PASSED" => Some(StartMiss::DeadlinePassed),
            "NOT_HELD" => Some(StartMiss::NotHeld),
            "LEASE_EXPIRED" => Some(StartMiss::LeaseExpired),
            "RUN_PAUSED" => Some(StartMiss::RunPaused),
            "RUN_CANCELLED" => Some(StartMiss::RunCancelled),
            "RUN_EXPIRED" => Some(StartMiss::RunExpired),
            "NODE_NOT_LINKED" => Some(StartMiss::NodeNotLinked),
            _ => None,
        }
    }
}

/// The largest index of a workflow node: a workflow spec holds at most
/// [`MAX_WORKFLOW_NODES`] nodes, numbered from 0.
pub const MAX_WORKFLOW_NODE_INDEX: u32 = MAX_WORKFLOW_NODES as u32 - 1;

/// The index of a node in its workflow spec.
pub type WorkflowNodeIndex = BoundedU32<0, MAX_WORKFLOW_NODE_INDEX>;

/// The workflow node that links a started task, read with the node row that
/// the start locks and the workflow row that its guards read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunWorkflow {
    /// No workflow node links the task: a task of a send or a schedule. A
    /// workflow task with no linked node does not start
    /// ([`StartMiss::NodeNotLinked`]).
    NotInWorkflow,
    /// The node at `node_index` of the workflow `workflow_id` links the
    /// task. `root_workflow_id` is the top-level workflow of its tree: the
    /// workflow itself for a top-level workflow, its root for a
    /// sub-workflow at any depth.
    InWorkflow {
        workflow_id: Uuid,
        node_index: WorkflowNodeIndex,
        root_workflow_id: Uuid,
    },
}

/// What the start reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartOutcome {
    /// The row is RUNNING (and, for a workflow task, its node RUNNING),
    /// from `started_at` on the database clock. `workflow` is the node that
    /// links the task.
    Started {
        started_at: DateTime<Utc>,
        workflow: RunWorkflow,
    },
    /// Nothing was written.
    Missed(StartMiss),
}

/// Until when a start may send its statement, judged after the pool gave
/// the connection (Python's `start_check`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartWindow {
    /// The start sends its statement whenever the pool gives the connection.
    Open,
    /// The start sends no statement once this instant has passed: the
    /// deadline of the run fired while the start waited for a connection.
    Until(std::time::Instant),
}

/// What a start with a [`StartWindow`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowedStart {
    /// The statement ran.
    Ran(StartOutcome),
    /// The window closed while the start waited for a connection: no
    /// statement ran, so the row stays CLAIMED (Python
    /// `DeadlineBeforeStart`).
    WindowClosed,
}

/// Start one claimed task: `horsies_start_attempt` on `pool`, as a child
/// write within `deadline`, the deadline of its start attempt
/// ([`crate::broker::child_writes::connection_for`]). Writes the RUNNING
/// row and the node write in one statement, or nothing on a miss. Does not expire the row or stop the task on a miss;
/// that is the caller's next step, within the same deadline.
///
/// Errors: [`BrokerError::Statement`]: nothing sent (a failed checkout, or
/// `deadline` passed first); refused, a cancel at the bound included
/// (nothing written: the cancelled start does not commit later); or
/// `OutcomeUnknown` (the row may be RUNNING; the same start sent again
/// misses with `NotHeld`, the row being no longer CLAIMED).
/// [`BrokerError::RowDecode`]; [`BrokerError::ClaimContract`] when the
/// function does not return exactly one row of its contract.
pub(crate) async fn start_attempt(
    pool: &CorePool,
    log: StatementLog,
    command: &StartAttempt,
    deadline: WorkDeadline,
) -> Result<StartOutcome, BrokerError> {
    let mut connection = connection_for(pool, START_ATTEMPT.name(), deadline).await?;
    start_on(&mut connection, log, command, deadline).await
}

/// [`start_attempt`] with a window: after the pool gave the connection, a
/// closed window ends the start with no statement
/// ([`WindowedStart::WindowClosed`]).
///
/// Errors: as [`start_attempt`].
pub(crate) async fn start_attempt_within(
    pool: &CorePool,
    log: StatementLog,
    command: &StartAttempt,
    window: StartWindow,
    deadline: WorkDeadline,
) -> Result<WindowedStart, BrokerError> {
    let mut connection = connection_for(pool, START_ATTEMPT.name(), deadline).await?;
    match window {
        StartWindow::Until(run_deadline) if std::time::Instant::now() >= run_deadline => {
            Ok(WindowedStart::WindowClosed)
        }
        StartWindow::Until(_) | StartWindow::Open => {
            start_on(&mut connection, log, command, deadline)
                .await
                .map(WindowedStart::Ran)
        }
    }
}

/// Run `horsies_start_attempt` on a checked-out connection within the
/// deadline of its start attempt and decode its row. Errors: as
/// [`start_attempt`].
async fn start_on(
    connection: &mut PooledConnection,
    log: StatementLog,
    command: &StartAttempt,
    deadline: WorkDeadline,
) -> Result<StartOutcome, BrokerError> {
    let statement = &START_ATTEMPT;
    let bound = statement
        .bind()
        .value(&command.task_id)
        .value(&command.fence.worker_id)
        .value(&command.fence.claimed_at)
        .value(&command.worker_pid)
        .value(&command.worker_hostname)
        .value(&command.worker_process_name)
        .finish();
    log.log(statement);
    let rows = connection.query(&bound, deadline).await?;
    let [row] = rows.as_slice() else {
        return Err(BrokerError::ClaimContract(format!(
            "horsies_start_attempt returned {} rows for task {}; it returns one",
            rows.len(),
            command.task_id
        )));
    };
    let outcome: String = column(row, statement, "outcome")?;
    let miss_reason: Option<String> = column(row, statement, "miss_reason")?;
    let started_at: Option<DateTime<Utc>> = column(row, statement, "started_at")?;
    let workflow = StartWorkflowColumns {
        workflow_id: column(row, statement, "workflow_id")?,
        workflow_task_index: column(row, statement, "workflow_task_index")?,
        root_workflow_id: column(row, statement, "root_workflow_id")?,
    };
    decode_start(&outcome, miss_reason.as_deref(), started_at, workflow).map_err(|detail| {
        BrokerError::ClaimContract(format!(
            "horsies_start_attempt for task {}: {detail}",
            command.task_id
        ))
    })
}

/// The workflow columns of one start row, as returned.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct StartWorkflowColumns {
    workflow_id: Option<Uuid>,
    workflow_task_index: Option<i32>,
    root_workflow_id: Option<Uuid>,
}

/// The outcome of one start row. Pure.
///
/// Errors: the contract breach as text: an outcome other than `STARTED`
/// with `started_at` and `MISSED` with a known `miss_reason`, a miss with a
/// workflow column, and the workflow columns that [`started_workflow`]
/// refuses.
fn decode_start(
    outcome: &str,
    miss_reason: Option<&str>,
    started_at: Option<DateTime<Utc>>,
    workflow: StartWorkflowColumns,
) -> Result<StartOutcome, String> {
    match (outcome, miss_reason, started_at) {
        ("STARTED", None, Some(started_at)) => Ok(StartOutcome::Started {
            started_at,
            workflow: started_workflow(workflow)?,
        }),
        ("MISSED", Some(reason), None) => match workflow == StartWorkflowColumns::default() {
            true => StartMiss::from_wire(reason)
                .map(StartOutcome::Missed)
                .ok_or_else(|| format!("unknown miss reason {reason:?}")),
            false => Err(format!("a miss carries the workflow columns {workflow:?}")),
        },
        (outcome, miss_reason, started_at) => Err(format!(
            "outcome {outcome:?} with miss_reason {miss_reason:?} and started_at {started_at:?}"
        )),
    }
}

/// The workflow node of a started task: none when the three columns are
/// NULL (a plain task), the node when the three are set. Pure.
///
/// The start reads the three with one node row and its workflow row, and
/// the workflow start writes each node index from a spec of at most
/// [`MAX_WORKFLOW_NODES`] nodes.
///
/// Errors: the contract breach as text: some columns NULL and others set,
/// or a node index outside 0 to [`MAX_WORKFLOW_NODE_INDEX`].
fn started_workflow(columns: StartWorkflowColumns) -> Result<RunWorkflow, String> {
    match (
        columns.workflow_id,
        columns.workflow_task_index,
        columns.root_workflow_id,
    ) {
        (None, None, None) => Ok(RunWorkflow::NotInWorkflow),
        (Some(workflow_id), Some(stored_index), Some(root_workflow_id)) => {
            let node_index = u32::try_from(stored_index)
                .ok()
                .and_then(|index| WorkflowNodeIndex::try_from(index).ok())
                .ok_or_else(|| {
                    format!(
                        "a started task has node index {stored_index}, outside 0 to \
                         {MAX_WORKFLOW_NODE_INDEX}"
                    )
                })?;
            Ok(RunWorkflow::InWorkflow {
                workflow_id,
                node_index,
                root_workflow_id,
            })
        }
        (workflow_id, workflow_task_index, root_workflow_id) => Err(format!(
            "a started task has workflow_id {workflow_id:?}, workflow_task_index \
             {workflow_task_index:?} and root_workflow_id {root_workflow_id:?}: the three are set \
             together or not at all"
        )),
    }
}

// ---------------------------------------------------------------------------
// Start check
// ---------------------------------------------------------------------------

/// The arguments of one start check of soft-cap mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueStartCheck {
    pub worker_id: String,
    /// The capped queues that have held rows.
    pub queues: Vec<String>,
    /// The claims (task id, claim generation) of capped queues that the
    /// worker submitted and whose outcome write has not ended.
    pub started: Vec<(Uuid, DateTime<Utc>)>,
}

/// The count of each queue of a start check: its RUNNING rows on every
/// worker, plus the started claims of the check that are still CLAIMED
/// because their child has not set them RUNNING yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueStarts {
    counts: HashMap<String, u64>,
}

impl QueueStarts {
    /// The counts of the queues that have one. A queue with no counted row
    /// is absent.
    pub fn new(counts: HashMap<String, u64>) -> QueueStarts {
        QueueStarts { counts }
    }

    /// The count of `queue_name`; 0 when the statement counted no row of it.
    pub fn of(&self, queue_name: &str) -> u64 {
        self.counts.get(queue_name).copied().unwrap_or(0)
    }

    /// Every counted queue with its count. A queue with no counted row is
    /// absent.
    pub fn into_counts(self) -> HashMap<String, u64> {
        self.counts
    }
}

/// Count the queues of `check`: one statement on `pool`, as batch work.
/// Reads only; locks nothing. The counts are read without a lock, so a
/// start of another worker in the same instant is not seen.
///
/// Errors: [`BrokerError::Statement`]; [`BrokerError::RowDecode`];
/// [`BrokerError::ClaimContract`] for a queue counted twice, a queue that
/// the check did not name, or a negative count.
pub(crate) async fn count_queue_starts(
    pool: &CorePool,
    log: StatementLog,
    check: &QueueStartCheck,
) -> Result<QueueStarts, BrokerError> {
    let task_ids: Vec<Uuid> = check.started.iter().map(|(task_id, _)| *task_id).collect();
    let claimed_ats: Vec<DateTime<Utc>> = check
        .started
        .iter()
        .map(|(_, claimed_at)| *claimed_at)
        .collect();
    let statement = &COUNT_QUEUE_STARTS;
    let bound = statement
        .bind()
        .value(&check.queues)
        .value(&check.worker_id)
        .value(&task_ids)
        .value(&claimed_ats)
        .finish();
    log.log(statement);
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let wire = rows
        .iter()
        .map(|row| -> Result<(String, i64, i64), BrokerError> {
            Ok((
                column::<String>(row, statement, "queue_name")?,
                column::<i64>(row, statement, "running")?,
                column::<i64>(row, statement, "started_not_running")?,
            ))
        })
        .collect::<Result<Vec<_>, BrokerError>>()?;
    decode_queue_starts(&check.queues, wire).map_err(BrokerError::ClaimContract)
}

/// The count of each queue: RUNNING plus started and not RUNNING. Pure.
///
/// Errors: the contract breach as text: a queue counted twice, a queue that
/// `queues` does not name, a negative count.
fn decode_queue_starts(
    queues: &[String],
    rows: Vec<(String, i64, i64)>,
) -> Result<QueueStarts, String> {
    let mut counts: HashMap<String, u64> = HashMap::with_capacity(rows.len());
    for (queue_name, running, started_not_running) in rows {
        if !queues.contains(&queue_name) {
            return Err(format!(
                "count_queue_starts counted queue {queue_name:?}, which the check did not name"
            ));
        }
        let (Ok(running_rows), Ok(started_rows)) =
            (u64::try_from(running), u64::try_from(started_not_running))
        else {
            return Err(format!(
                "count_queue_starts counted {running} RUNNING and {started_not_running} started \
                 rows of queue {queue_name:?}"
            ));
        };
        match counts.entry(queue_name) {
            Entry::Occupied(counted) => {
                return Err(format!(
                    "count_queue_starts counted queue {:?} twice",
                    counted.key()
                ))
            }
            Entry::Vacant(counted) => {
                let _count = counted.insert(running_rows + started_rows);
            }
        }
    }
    Ok(QueueStarts { counts })
}

// ---------------------------------------------------------------------------
// Release
// ---------------------------------------------------------------------------

/// Where a released row runs next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleasePlacement {
    /// The row keeps its execution class. No wake.
    SameClass,
    /// The row moves to the `ISOLATED` class; each queue of a released row
    /// gets one `class` wake.
    Isolated,
}

impl ReleasePlacement {
    fn as_sql(self) -> &'static str {
        match self {
            ReleasePlacement::SameClass => "SAME_CLASS",
            ReleasePlacement::Isolated => "ISOLATED",
        }
    }
}

/// The claims of one release: at most [`MAX_RELEASED_CLAIMS`] rows, each
/// task once, each with the claim generation it was claimed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseBatch {
    task_ids: Vec<Uuid>,
    claimed_ats: Vec<DateTime<Utc>>,
}

/// A release batch that the function refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReleaseBatchError {
    #[error("a release takes at most {} rows, got {count}", MAX_RELEASED_CLAIMS)]
    TooManyRows { count: usize },
    #[error("task {task_id} is in the release twice")]
    RepeatedTask { task_id: Uuid },
}

impl ReleaseBatch {
    /// The batch of `claims`, in their order.
    ///
    /// Errors: [`ReleaseBatchError`]; nothing is built.
    pub fn new(claims: &[(Uuid, DateTime<Utc>)]) -> Result<ReleaseBatch, ReleaseBatchError> {
        if claims.len() > MAX_RELEASED_CLAIMS {
            return Err(ReleaseBatchError::TooManyRows {
                count: claims.len(),
            });
        }
        let mut seen = HashSet::with_capacity(claims.len());
        if let Some((task_id, _)) = claims.iter().find(|(task_id, _)| !seen.insert(*task_id)) {
            return Err(ReleaseBatchError::RepeatedTask { task_id: *task_id });
        }
        Ok(ReleaseBatch {
            task_ids: claims.iter().map(|(task_id, _)| *task_id).collect(),
            claimed_ats: claims.iter().map(|(_, claimed_at)| *claimed_at).collect(),
        })
    }

    /// Whether the batch holds no claim.
    pub fn is_empty(&self) -> bool {
        self.task_ids.is_empty()
    }
}

/// The return of claimed rows that no child started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseClaims {
    pub worker_id: String,
    pub batch: ReleaseBatch,
    pub placement: ReleasePlacement,
}

/// What the release did with one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseOutcome {
    /// The row was CLAIMED by this worker at its claim generation and is
    /// PENDING again with every claim and run field cleared.
    Released,
    /// The row is absent, or is not CLAIMED by this worker at this claim
    /// generation (a re-claimed row included). It was not touched.
    NotHeld,
}

/// Release claimed rows: `horsies_release_claims` on `pool`, as a per-task
/// write with the bounds of the pool and the connection. Writes no attempt
/// row. Returns one outcome per input row, in the input order.
///
/// Errors: [`BrokerError::Statement`]; [`BrokerError::RowDecode`];
/// [`BrokerError::ClaimContract`] when the rows do not answer each input
/// row exactly once. After `OutcomeUnknown` the rows may be released; the
/// same release sent again answers `NotHeld` for each released row.
pub(crate) async fn release_claims(
    pool: &CorePool,
    log: StatementLog,
    command: &ReleaseClaims,
) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
    release_on(pool, log, command).await
}

/// Run one release with the bounds of the pool and decode its rows.
/// Errors: as [`release_claims`].
async fn release_on(
    pool: &CorePool,
    log: StatementLog,
    command: &ReleaseClaims,
) -> Result<Vec<(Uuid, ReleaseOutcome)>, BrokerError> {
    let placement = command.placement.as_sql();
    let statement = &RELEASE_CLAIMS;
    let bound = statement
        .bind()
        .value(&command.batch.task_ids)
        .value(&command.batch.claimed_ats)
        .value(&command.worker_id)
        .value(&placement)
        .finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, pool.end_write_deadline())
        .await?;
    let wire = rows
        .iter()
        .map(|row| -> Result<(i64, Uuid, String), BrokerError> {
            Ok((
                column::<i64>(row, statement, "ordinality")?,
                column::<Uuid>(row, statement, "task_id")?,
                column::<String>(row, statement, "outcome")?,
            ))
        })
        .collect::<Result<Vec<_>, BrokerError>>()?;
    decode_release(&command.batch.task_ids, wire).map_err(BrokerError::ClaimContract)
}

/// One outcome per input row, in the input order. Pure.
fn decode_release(
    task_ids: &[Uuid],
    rows: Vec<(i64, Uuid, String)>,
) -> Result<Vec<(Uuid, ReleaseOutcome)>, String> {
    decode_by_position(task_ids, rows, |outcome: String| match outcome.as_str() {
        "RELEASED" => Ok(ReleaseOutcome::Released),
        "NOT_HELD" => Ok(ReleaseOutcome::NotHeld),
        other => Err(format!("unknown release outcome {other:?}")),
    })
}

/// One outcome per input row, in the input order, each decoded from its
/// wire answer by `decode`: rows of `(ordinality, task id, answer)` that
/// answer each input row exactly once. Pure.
fn decode_by_position<W, T: Copy>(
    task_ids: &[Uuid],
    rows: Vec<(i64, Uuid, W)>,
    decode: impl Fn(W) -> Result<T, String>,
) -> Result<Vec<(Uuid, T)>, String> {
    let mut by_position: Vec<Option<T>> = vec![None; task_ids.len()];
    for (ordinality, task_id, outcome) in rows {
        let position = usize::try_from(ordinality)
            .ok()
            .and_then(|ordinality| ordinality.checked_sub(1))
            .filter(|position| *position < task_ids.len())
            .ok_or_else(|| format!("ordinality {ordinality} outside 1..={}", task_ids.len()))?;
        if task_ids[position] != task_id {
            return Err(format!(
                "ordinality {ordinality} names task {task_id}, the input holds {}",
                task_ids[position]
            ));
        }
        let decoded = decode(outcome)?;
        if by_position[position].replace(decoded).is_some() {
            return Err(format!("ordinality {ordinality} answered twice"));
        }
    }
    task_ids
        .iter()
        .zip(by_position)
        .enumerate()
        .map(|(position, (task_id, outcome))| match outcome {
            Some(outcome) => Ok((*task_id, outcome)),
            None => Err(format!("ordinality {} has no answer", position + 1)),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Return of unregistered claims
// ---------------------------------------------------------------------------

/// The wait of one returned row before its next claim (its
/// `next_retry_at`): [`RECLAIM_FLOOR`] plus `jitter_fraction` of
/// [`UNREGISTERED_RECLAIM_JITTER`], in seconds. Without a wait, the row is
/// at the head of the claim order, and the next pass of a worker that does
/// not register its name takes it again at once. The wait is not a bound on
/// the row's latency: the row goes to the first worker that claims it after
/// the wait, and a worker that cannot run it skips its name for
/// [`crate::worker::claim_skips::SKIP_SPAN`] after the return. Pure.
///
/// Panics: a fraction outside `0.0..=1.0`, a defect of the caller's draw.
pub(crate) fn unregistered_reclaim_delay_seconds(jitter_fraction: f64) -> f64 {
    assert!(
        (0.0..=1.0).contains(&jitter_fraction),
        "the jitter fraction {jitter_fraction} is outside 0..=1"
    );
    RECLAIM_FLOOR.as_secs_f64() + jitter_fraction * UNREGISTERED_RECLAIM_JITTER.as_secs_f64()
}

/// The return of claims of task names that the worker does not register:
/// each row with its wait before the next claim, in seconds, in the order
/// of the batch, and the grace of a row that no live worker can run (the
/// worker's `no_capable_worker_grace_ms`).
#[derive(Debug, Clone, PartialEq)]
pub struct ReturnUnregistered {
    pub worker_id: String,
    pub batch: ReleaseBatch,
    pub reclaim_delays_s: Vec<f64>,
    pub no_capable_worker_grace: NoCapableWorkerGraceMs,
}

/// What the return of an unregistered claim did with one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnregisteredReturn {
    /// `RELEASED`: a live, not draining worker that registers the name,
    /// claims the queue and serves the class exists (or one whose lock is
    /// free within its regain bound): the row is PENDING again, not claimed
    /// before its wait, with no attempt charged, and its wait for a capable
    /// worker (if any) ended.
    Released,
    /// `AWAITING_CAPABLE_WORKER`: no worker can run the row, and its grace
    /// runs: the row is PENDING again, not claimed before its wait (which
    /// grows with the time waited, up to [`AWAITING_RETURN_DELAY_CAP`]), with
    /// no attempt charged. `since` is the database time of the first return
    /// of its current wait that found no such worker.
    AwaitingCapableWorker { since: DateTime<Utc> },
    /// `NO_CAPABLE_WORKER`: no worker can run the row, and the grace is 0 or
    /// passed; this worker keeps the claim and dispatches it, and the child
    /// fails it as before.
    NoCapableWorker,
    /// `NOT_HELD`: the row is absent, or is not CLAIMED by this worker at
    /// this claim generation. It was not touched.
    NotHeld,
}

/// Return claims of unregistered task names:
/// `horsies_release_unregistered_claims` on `pool`, as a per-task write with
/// the bounds of the pool and the connection, with the grace of the command
/// and the cap [`AWAITING_RETURN_DELAY_CAP`]. Writes no attempt row.
/// Returns one outcome per input row, in the input order.
///
/// Errors: [`BrokerError::Statement`]; [`BrokerError::RowDecode`];
/// [`BrokerError::ClaimContract`] when the rows do not answer each input
/// row exactly once, an awaiting row has no time or another row has one, or
/// the batch and the delays differ in length. After `OutcomeUnknown` the rows
/// may be returned; the same return sent again answers `NotHeld` for each
/// returned row.
pub(crate) async fn release_unregistered_claims(
    pool: &CorePool,
    log: StatementLog,
    command: &ReturnUnregistered,
) -> Result<Vec<(Uuid, UnregisteredReturn)>, BrokerError> {
    if command.reclaim_delays_s.len() != command.batch.task_ids.len() {
        return Err(BrokerError::ClaimContract(format!(
            "the return of {} unregistered claims carries {} reclaim delays",
            command.batch.task_ids.len(),
            command.reclaim_delays_s.len(),
        )));
    }
    let grace_ms = i64::from(command.no_capable_worker_grace.get());
    let cap_ms = AWAITING_RETURN_DELAY_CAP_MS;
    let statement = &RELEASE_UNREGISTERED_CLAIMS;
    let bound = statement
        .bind()
        .value(&command.batch.task_ids)
        .value(&command.batch.claimed_ats)
        .value(&command.worker_id)
        .value(&command.reclaim_delays_s)
        .value(&grace_ms)
        .value(&cap_ms)
        .finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, pool.end_write_deadline())
        .await?;
    let wire = rows
        .iter()
        .map(
            |row| -> Result<(i64, Uuid, UnregisteredWire), BrokerError> {
                Ok((
                    column::<i64>(row, statement, "ordinality")?,
                    column::<Uuid>(row, statement, "task_id")?,
                    UnregisteredWire {
                        outcome: column::<String>(row, statement, "outcome")?,
                        awaiting_since: column::<Option<DateTime<Utc>>>(
                            row,
                            statement,
                            "awaiting_since",
                        )?,
                    },
                ))
            },
        )
        .collect::<Result<Vec<_>, BrokerError>>()?;
    decode_unregistered_return(&command.batch.task_ids, wire).map_err(BrokerError::ClaimContract)
}

/// One row of the return of unregistered claims as the statement answers
/// it: the outcome text and the start of the wait, which only
/// `AWAITING_CAPABLE_WORKER` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UnregisteredWire {
    outcome: String,
    awaiting_since: Option<DateTime<Utc>>,
}

/// One outcome per input row of a return of unregistered claims, in the
/// input order. An awaiting row without its time, or a time on another
/// outcome, breaks the contract. Pure.
fn decode_unregistered_return(
    task_ids: &[Uuid],
    rows: Vec<(i64, Uuid, UnregisteredWire)>,
) -> Result<Vec<(Uuid, UnregisteredReturn)>, String> {
    decode_by_position(task_ids, rows, |wire: UnregisteredWire| {
        match (wire.outcome.as_str(), wire.awaiting_since) {
            ("RELEASED", None) => Ok(UnregisteredReturn::Released),
            ("AWAITING_CAPABLE_WORKER", Some(since)) => {
                Ok(UnregisteredReturn::AwaitingCapableWorker { since })
            }
            ("NO_CAPABLE_WORKER", None) => Ok(UnregisteredReturn::NoCapableWorker),
            ("NOT_HELD", None) => Ok(UnregisteredReturn::NotHeld),
            ("AWAITING_CAPABLE_WORKER", None) => {
                Err("an AWAITING_CAPABLE_WORKER answer carries no awaiting_since".to_owned())
            }
            (outcome @ ("RELEASED" | "NO_CAPABLE_WORKER" | "NOT_HELD"), Some(since)) => {
                Err(format!("a {outcome} answer carries awaiting_since {since}"))
            }
            (other, _) => Err(format!("unknown unregistered return outcome {other:?}")),
        }
    })
}

// ---------------------------------------------------------------------------
// Release of an unstarted attempt
// ---------------------------------------------------------------------------

/// The state from which the release of an unstarted attempt returned its
/// row to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnstartedReleased {
    /// `RELEASED_CLAIMED`: the row was CLAIMED; the start did not commit.
    FromClaimed,
    /// `RELEASED_STARTED`: the row was RUNNING with no finalizing marker; the
    /// start committed and its reply was lost.
    FromRunning,
}

impl UnstartedReleased {
    /// The answer of `horsies_release_unstarted_attempt` for this state.
    pub(crate) fn answer(self) -> &'static str {
        match self {
            UnstartedReleased::FromClaimed => "RELEASED_CLAIMED",
            UnstartedReleased::FromRunning => "RELEASED_STARTED",
        }
    }
}

/// What the release of an unstarted attempt did with its row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnstartedRelease {
    /// The row is PENDING again in its class with every claim and run field
    /// cleared; no attempt row was written.
    Released(UnstartedReleased),
    /// `NOT_HELD`: the row is absent, or is not CLAIMED or RUNNING with no
    /// marker at this owner and claim generation. It was not touched.
    NotHeld,
}

/// Release the row of an attempt whose child ran no task code:
/// `horsies_release_unstarted_attempt` for `claim` of `task_id` on `pool`,
/// as a per-task write within `deadline`. Writes no attempt row. The
/// released row is not claimed again before `reclaim_wait` passed
/// (`next_retry_at`, on the database clock); the caller picks the wait
/// (`crate::worker::unstarted_reclaim::reclaim_delay`).
///
/// Errors: [`BrokerError::Statement`]; [`BrokerError::RowDecode`];
/// [`BrokerError::ClaimContract`] when the call does not answer with one
/// row of a known outcome. After `OutcomeUnknown` the row may be released;
/// the same release sent again answers [`UnstartedRelease::NotHeld`].
pub(crate) async fn release_unstarted_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_id: Uuid,
    claim: &OwnedClaim,
    reclaim_wait: Duration,
    deadline: WorkDeadline,
) -> Result<UnstartedRelease, BrokerError> {
    let statement = &RELEASE_UNSTARTED_ATTEMPT;
    let reclaim_wait_s = reclaim_wait.as_secs_f64();
    let bound = statement
        .bind()
        .value(&task_id)
        .value(&claim.claimed_at)
        .value(&claim.worker_id)
        .value(&reclaim_wait_s)
        .finish();
    log.log(statement);
    let rows = pool
        .query(CheckoutClass::Reserved, &bound, deadline)
        .await?;
    let answers = rows
        .iter()
        .map(|row| -> Result<String, BrokerError> {
            Ok(column::<String>(row, statement, "outcome")?)
        })
        .collect::<Result<Vec<String>, BrokerError>>()?;
    decode_unstarted_release(task_id, &answers).map_err(BrokerError::ClaimContract)
}

/// The one answer of the release of an unstarted attempt of `task_id`.
/// Pure.
fn decode_unstarted_release(task_id: Uuid, answers: &[String]) -> Result<UnstartedRelease, String> {
    let [answer] = answers else {
        return Err(format!(
            "the release of the unstarted attempt of task {task_id} answered {} rows, not 1",
            answers.len()
        ));
    };
    match answer.as_str() {
        "RELEASED_CLAIMED" => Ok(UnstartedRelease::Released(UnstartedReleased::FromClaimed)),
        "RELEASED_STARTED" => Ok(UnstartedRelease::Released(UnstartedReleased::FromRunning)),
        "NOT_HELD" => Ok(UnstartedRelease::NotHeld),
        other => Err(format!(
            "unknown outcome {other:?} of the release of the unstarted attempt of task {task_id}"
        )),
    }
}

#[cfg(test)]
mod tests;
