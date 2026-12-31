//! The claim passes of attempts and of wake-ups: one take statement that
//! locks the live worker row, claims the due entries and decrements the permit
//! stripes that they use ([`super::take_sql`]).
//!
//! A pass takes one of two paths:
//! - Autocommit, one round trip: the statement runs asked to claim only
//!   when no permit pool exists for the served queues and the cluster. When a
//!   pool exists the statement claims nothing and says so.
//! - A transaction, when a pool exists: the stripes of each pool are locked
//!   with `SKIP LOCKED` (the pass never waits for a stripe), then the take
//!   statement claims with the stripes that it holds and consumes them, then
//!   `COMMIT`.
//!
//! A pass that finds the cluster or every served queue without a free permit
//! reads the worker row once, so that a dead worker still answers
//! `worker_live = false` before any exhaustion.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use tokio::time::Instant;
use uuid::Uuid;

use super::left::{LeftInRoutes, NextDue};
use super::take_sql::{
    not_held_by_worker, CLAIM_ATTEMPTS_CAPPED, CLAIM_ATTEMPTS_SIMPLE, CLAIM_WAKE_UPS_CAPPED,
    CLAIM_WAKE_UPS_SIMPLE,
};
use super::{
    commit_or_error, duration_to_micros_i64, release_attempt_without_drain, ClaimAttemptsOutcome,
    ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsOutcome, ClaimWakeUpsRequest,
    ClaimedAttempt, ClaimedPlacement, ClaimedWakeUp, SentAlone, WakeUpClaimRouteInput,
};
use crate::broker::core_rows::{
    checkout_batch, column, one_row, query_in, query_on, read_on, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkerRegistration;
use crate::workflow_engine::unbegun_wake_up::release_wake_up_unhosted;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    BoundStatement, CorePool, IsolationLevel, ParameterType, PooledConnection, Row, Transaction,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::width::usize_of_u32;

#[cfg(any(test, feature = "test-support"))]
pub mod order_tests;

/// The most stripes that one statement of more stripes locks.
const MORE_STRIPES_PER_STATEMENT: usize = 64;

/// Locks the live row of the registration `$1` (number), `$2` (start time).
pub static LOCK_LIVE_WORKER_FOR_SHARE: TypedStatement = TypedStatement::new(
    "claims_lock_live_worker_for_share",
    "SELECT worker_id \
     FROM perennial.perennial_workers \
     WHERE worker_id = $1 \
       AND booted_at = $2 \
       AND dead_at IS NULL \
       AND stopped_at IS NULL \
     FOR SHARE",
    &[ParameterType::Int4, ParameterType::Timestamptz],
);

/// The permit pools of the cluster and of the served queues, in ascending
/// pool order, each with its first stripe that has a free permit (locked,
/// `SKIP LOCKED`), and how many are free in the pool, in locked stripes too.
static LOCK_PERMIT_POOLS_WITH_FIRST_STRIPE: TypedStatement = TypedStatement::new(
    "claims_lock_permit_pools_first_stripes",
    "SELECT p.pool_id, p.kind, p.queue_id, s.stripe, s.free, \
            ( \
                SELECT coalesce(sum(every.free), 0) \
                FROM perennial.perennial_queue_permit_stripes every \
                WHERE every.pool_id = p.pool_id AND every.free > 0 \
            )::int8 AS free_in_pool \
     FROM ( \
         SELECT pool_id, kind, queue_id \
         FROM perennial.perennial_queue_permit_pools \
         WHERE kind = 2 \
            OR (kind = 1 AND queue_id = ANY($1::int2[])) \
         ORDER BY pool_id \
     ) p \
     LEFT JOIN LATERAL ( \
         SELECT stripe, free \
         FROM perennial.perennial_queue_permit_stripes \
         WHERE pool_id = p.pool_id \
           AND free > 0 \
         ORDER BY stripe \
         LIMIT 1 \
         FOR UPDATE SKIP LOCKED \
     ) s ON true \
     ORDER BY p.pool_id",
    &[ParameterType::Int2Array],
);

static LOCK_MORE_FREE_STRIPES: TypedStatement = TypedStatement::new(
    "claims_lock_more_free_stripes",
    "SELECT stripe, free \
     FROM perennial.perennial_queue_permit_stripes \
     WHERE pool_id = $1 \
       AND stripe > $2 \
       AND free > 0 \
     ORDER BY stripe \
     LIMIT $3 \
     FOR UPDATE SKIP LOCKED",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

/// What the pools of a pass locked in one pool.
#[derive(Debug, Default)]
struct LockedPoolStripes {
    stripes: Vec<(i16, i32)>,
    total_free: usize,
    /// The free permits of the pool, also those in stripes that this pass could not lock.
    free_in_pool: usize,
}

impl LockedPoolStripes {
    fn add(&mut self, stripe: i16, free: i32) {
        if free > 0 {
            self.stripes.push((stripe, free));
            self.total_free = self
                .total_free
                // `free` is above zero here.
                .saturating_add(usize_of_u32(free.unsigned_abs()));
        }
    }
}

/// The kind of a permit pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PermitPoolKind {
    /// The pool of one queue.
    Queue { queue_id: i16 },
    /// The pool of the cluster.
    Cluster,
}

/// One route of a pass: the three facts of a route that the take reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassRoute {
    pub route_id: i32,
    pub queue_id: i16,
    pub queue_priority: i16,
}

/// The values that one take statement binds.
#[derive(Debug, Default)]
pub struct TakeBindings {
    route_ids: Vec<i32>,
    queue_ids: Vec<i16>,
    queue_priorities: Vec<i16>,
    queue_limits: Vec<i32>,
    needs_per_queue_cap: bool,
    effective_limit: i32,
    /// The queues with a limit. The next two lists hold, for each of them, the place
    /// (from 1) in `queue_slot_stripes` where its slots begin, and how many it has.
    queue_slot_queues: Vec<i16>,
    queue_slot_firsts: Vec<i32>,
    queue_slot_counts: Vec<i32>,
    /// The stripe of each slot, queue after queue.
    queue_slot_stripes: Vec<i16>,
    /// The stripe of each slot of the cluster: entry `n` of a claim uses slot `n`.
    cluster_slot_stripes: Vec<i16>,
    queue_pool_queues: Vec<i16>,
    queue_pool_ids: Vec<i16>,
    cluster_pool_id: Option<i16>,
    only_without_permit_pools: bool,
    exhausted_queue_ids: Vec<i16>,
}

impl TakeBindings {
    /// The bindings of a pass that holds no stripe: every route claims up to
    /// `limit`, and the statement claims only when no pool exists.
    fn without_permits(routes: &[PassRoute], limit: ClaimLimit) -> Self {
        Self {
            route_ids: routes.iter().map(|route| route.route_id).collect(),
            queue_ids: routes.iter().map(|route| route.queue_id).collect(),
            queue_priorities: routes.iter().map(|route| route.queue_priority).collect(),
            effective_limit: limit.as_i32(),
            only_without_permit_pools: true,
            ..Self::default()
        }
    }
}

/// What the rows of one take statement hold.
pub struct TakeRows<C> {
    pub flags: TakeFlags,
    pub claimed: Vec<C>,
}

/// What each row of a take statement tells about the whole take.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TakeFlags {
    pub worker_found: bool,
    /// The take read a due entry. When it claimed none, another session held it locked.
    saw_due: bool,
    pools_exist: bool,
    /// How far the first later due time is away on the clock of the database;
    /// none when no entry waits for one, or when the statement claimed as many
    /// entries as it may.
    next_due_seconds: Option<f64>,
}

/// What a claim pass found, before it is put in the outcome of its kind.
pub(super) struct PassParts<C> {
    claimed: Vec<C>,
    worker_live: bool,
    cluster_permits_exhausted: bool,
    exhausted_queue_ids: Vec<i16>,
    left: LeftInRoutes,
}

impl<C> PassParts<C> {
    fn worker_gone() -> Self {
        Self {
            claimed: Vec::new(),
            worker_live: false,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
            left: LeftInRoutes::NotRead,
        }
    }

    fn idle(worker_live: bool) -> Self {
        Self {
            claimed: Vec::new(),
            worker_live,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
            left: LeftInRoutes::NotRead,
        }
    }
}

/// One kind of claim pass: attempts or wake-ups.
pub trait ClaimKind {
    type Claimed;

    fn registration(&self) -> WorkerRegistration;
    fn limit(&self) -> ClaimLimit;
    fn routes(&self) -> Vec<PassRoute>;
    /// The take statement of `bindings`, bound.
    fn bound<'a>(
        &'a self,
        bindings: &'a TakeBindings,
    ) -> (&'static TypedStatement, BoundStatement<'a>);
    /// Decodes the rows of the take statement `statement`.
    fn decode(
        &self,
        statement: &'static TypedStatement,
        rows: &[Row],
    ) -> Result<TakeRows<Self::Claimed>, BrokerError>;
    /// Gives back the entries that the rows of an autocommit take claimed and
    /// that the pass refuses to hand out (a row outside its contract): each
    /// returns to waiting with its permits. An entry that cannot be given
    /// back is logged and stays claimed until its lease runs out.
    fn give_back(
        &self,
        pool: &CorePool,
        log: StatementLog,
        rows: &[Row],
    ) -> impl std::future::Future<Output = ()> + Send;
}

/// The flags of a take, read from its first row.
fn take_flags(statement: &'static TypedStatement, rows: &[Row]) -> Result<TakeFlags, BrokerError> {
    let first = rows.first().ok_or_else(|| RowDecodeError::Shape {
        statement: statement.name(),
        reason: "a take statement answers at least one row".to_owned(),
    })?;
    Ok(TakeFlags {
        worker_found: column(first, statement, "worker_found")?,
        saw_due: column(first, statement, "saw_due")?,
        pools_exist: column(first, statement, "pools_exist")?,
        next_due_seconds: column(first, statement, "next_due_seconds")?,
    })
}

fn execution_mode_of(
    statement: &'static TypedStatement,
    row: &Row,
    entity: &'static str,
    id: Uuid,
) -> Result<ExecutionMode, BrokerError> {
    let code: i16 = column(row, statement, "execution_mode")?;
    ExecutionMode::from_db_code(code).ok_or_else(|| {
        RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("claimed {entity} {id} has unknown execution_mode code {code}"),
        }
        .into()
    })
}

/// The attempts claim pass.
pub(super) struct AttemptsPass<'a> {
    request: &'a ClaimAttemptsRequest,
    lease_us: i64,
    skipped_task_name_ids: &'a [i32],
}

impl<'a> AttemptsPass<'a> {
    fn new(request: &'a ClaimAttemptsRequest, lease_us: i64) -> Self {
        Self {
            request,
            lease_us,
            skipped_task_name_ids: request.skipped_task_name_ids.as_slice(),
        }
    }
}

impl ClaimKind for AttemptsPass<'_> {
    type Claimed = ClaimedAttempt;

    fn registration(&self) -> WorkerRegistration {
        self.request.registration
    }

    fn limit(&self) -> ClaimLimit {
        self.request.limit
    }

    fn routes(&self) -> Vec<PassRoute> {
        self.request
            .routes
            .iter()
            .map(|route: &ClaimRouteInput| PassRoute {
                route_id: route.route_id,
                queue_id: route.queue_id,
                queue_priority: route.queue_priority,
            })
            .collect()
    }

    fn bound<'a>(&'a self, b: &'a TakeBindings) -> (&'static TypedStatement, BoundStatement<'a>) {
        let request = self.request;
        match b.needs_per_queue_cap {
            true => (
                &CLAIM_ATTEMPTS_CAPPED,
                CLAIM_ATTEMPTS_CAPPED
                    .bind()
                    .value(&b.route_ids)
                    .value(&b.queue_ids)
                    .value(&b.queue_priorities)
                    .value(&b.queue_limits)
                    .value(&self.skipped_task_name_ids)
                    .value(&b.effective_limit)
                    .value(&request.registration.worker_id)
                    .value(&self.lease_us)
                    .value(&b.queue_slot_queues)
                    .value(&b.queue_slot_firsts)
                    .value(&b.queue_slot_stripes)
                    .value(&b.queue_slot_counts)
                    .value(&b.cluster_slot_stripes)
                    .value(&b.queue_pool_queues)
                    .value(&b.queue_pool_ids)
                    .value(&b.cluster_pool_id)
                    .value(&b.only_without_permit_pools)
                    .value(&request.runs_held_by_worker)
                    .value(&request.registration.booted_at)
                    .finish(),
            ),
            false => (
                &CLAIM_ATTEMPTS_SIMPLE,
                CLAIM_ATTEMPTS_SIMPLE
                    .bind()
                    .value(&b.route_ids)
                    .value(&b.queue_ids)
                    .value(&b.queue_priorities)
                    .value(&self.skipped_task_name_ids)
                    .value(&b.effective_limit)
                    .value(&request.registration.worker_id)
                    .value(&self.lease_us)
                    .value(&b.queue_slot_queues)
                    .value(&b.queue_slot_firsts)
                    .value(&b.queue_slot_stripes)
                    .value(&b.queue_slot_counts)
                    .value(&b.cluster_slot_stripes)
                    .value(&b.queue_pool_queues)
                    .value(&b.queue_pool_ids)
                    .value(&b.cluster_pool_id)
                    .value(&b.only_without_permit_pools)
                    .value(&request.runs_held_by_worker)
                    .value(&request.registration.booted_at)
                    .finish(),
            ),
        }
    }

    fn decode(
        &self,
        statement: &'static TypedStatement,
        rows: &[Row],
    ) -> Result<TakeRows<ClaimedAttempt>, BrokerError> {
        let flags = take_flags(statement, rows)?;
        let mut claimed = Vec::new();
        for row in rows {
            let task_run_id: Option<Uuid> = column(row, statement, "task_run_id")?;
            let Some(task_run_id) = task_run_id else {
                continue;
            };
            claimed.push(ClaimedAttempt {
                task_run_id,
                workflow_run_id: column(row, statement, "workflow_run_id")?,
                limit_key_digest: column(row, statement, "limit_key_digest")?,
                due_at: column(row, statement, "due_at")?,
                claimed_at: column(row, statement, "claimed_at")?,
                lease_until: column(row, statement, "lease_until")?,
                claim_generation: column(row, statement, "claim_generation")?,
                deadline: column(row, statement, "deadline")?,
                route_id: column(row, statement, "route_id")?,
                queue_id: column(row, statement, "queue_id")?,
                execution_mode: execution_mode_of(statement, row, "task run", task_run_id)?,
                task_name_id: column(row, statement, "task_name_id")?,
                task_name: column(row, statement, "task_name")?,
                run_limit_id: column(row, statement, "run_limit_id")?,
                priority: column(row, statement, "priority")?,
                attempt: column(row, statement, "attempt")?,
                claims: column(row, statement, "claims")?,
                origin: column(row, statement, "origin")?,
                suspect_count: column(row, statement, "suspect_count")?,
                sent_alone: SentAlone::from_db_code(column(row, statement, "sent_alone")?)
                    .ok_or_else(|| RowDecodeError::Shape {
                        statement: statement.name(),
                        reason: format!(
                            "claimed task run {task_run_id} has unknown sent_alone code"
                        ),
                    })?,
                placement: ClaimedPlacement::from_answer(column(row, statement, "task_placement")?)
                    .ok_or_else(|| RowDecodeError::Shape {
                        statement: statement.name(),
                        reason: format!(
                            "claimed task run {task_run_id} has unknown task_placement code"
                        ),
                    })?,
                retention_class_id: column(row, statement, "retention_class_id")?,
                queue_stripe: column(row, statement, "queue_stripe")?,
                cluster_stripe: column(row, statement, "cluster_stripe")?,
            });
        }
        Ok(TakeRows { flags, claimed })
    }

    async fn give_back(&self, pool: &CorePool, log: StatementLog, rows: &[Row]) {
        let statement = &CLAIM_ATTEMPTS_SIMPLE;
        for row in rows {
            let key: Option<(Option<Uuid>, i64)> = column(row, statement, "task_run_id")
                .and_then(|id| Ok((id, column(row, statement, "claim_generation")?)))
                .ok();
            let Some((Some(task_run_id), claim_generation)) = key else {
                continue;
            };
            let released = release_attempt_without_drain(
                pool,
                log,
                task_run_id,
                self.request.registration.worker_id,
                claim_generation,
                None,
            )
            .await;
            if let Err(error) = released {
                // The claim row holds no step position: the record names the
                // task run and its attempt.
                tracing::warn!(
                    %task_run_id,
                    attempt = column::<i16>(row, statement, "attempt").ok(),
                    %error,
                    "a claimed attempt that a refused claim pass read could not be given back: {error}"
                );
            }
        }
    }
}

/// The wake-ups claim pass.
pub struct WakeUpsPass<'a> {
    pub request: &'a ClaimWakeUpsRequest,
}

impl ClaimKind for WakeUpsPass<'_> {
    type Claimed = ClaimedWakeUp;

    fn registration(&self) -> WorkerRegistration {
        self.request.registration
    }

    fn limit(&self) -> ClaimLimit {
        self.request.limit
    }

    fn routes(&self) -> Vec<PassRoute> {
        self.request
            .routes
            .iter()
            .map(|route: &WakeUpClaimRouteInput| PassRoute {
                route_id: route.route_id,
                queue_id: route.queue_id,
                queue_priority: route.queue_priority,
            })
            .collect()
    }

    fn bound<'a>(&'a self, b: &'a TakeBindings) -> (&'static TypedStatement, BoundStatement<'a>) {
        let WorkerRegistration {
            worker_id,
            booted_at,
        } = &self.request.registration;
        match b.needs_per_queue_cap {
            true => (
                &CLAIM_WAKE_UPS_CAPPED,
                CLAIM_WAKE_UPS_CAPPED
                    .bind()
                    .value(&b.route_ids)
                    .value(&b.queue_ids)
                    .value(&b.queue_priorities)
                    .value(&b.queue_limits)
                    .value(&b.effective_limit)
                    .value(worker_id)
                    .value(&b.queue_slot_queues)
                    .value(&b.queue_slot_firsts)
                    .value(&b.queue_slot_stripes)
                    .value(&b.queue_slot_counts)
                    .value(&b.cluster_slot_stripes)
                    .value(&b.queue_pool_queues)
                    .value(&b.queue_pool_ids)
                    .value(&b.cluster_pool_id)
                    .value(&b.only_without_permit_pools)
                    .value(&self.request.runs_held_by_worker)
                    .value(booted_at)
                    .finish(),
            ),
            false => (
                &CLAIM_WAKE_UPS_SIMPLE,
                CLAIM_WAKE_UPS_SIMPLE
                    .bind()
                    .value(&b.route_ids)
                    .value(&b.queue_ids)
                    .value(&b.queue_priorities)
                    .value(&b.effective_limit)
                    .value(worker_id)
                    .value(&b.queue_slot_queues)
                    .value(&b.queue_slot_firsts)
                    .value(&b.queue_slot_stripes)
                    .value(&b.queue_slot_counts)
                    .value(&b.cluster_slot_stripes)
                    .value(&b.queue_pool_queues)
                    .value(&b.queue_pool_ids)
                    .value(&b.cluster_pool_id)
                    .value(&b.only_without_permit_pools)
                    .value(&self.request.runs_held_by_worker)
                    .value(booted_at)
                    .finish(),
            ),
        }
    }

    fn decode(
        &self,
        statement: &'static TypedStatement,
        rows: &[Row],
    ) -> Result<TakeRows<ClaimedWakeUp>, BrokerError> {
        let flags = take_flags(statement, rows)?;
        let mut claimed = Vec::new();
        for row in rows {
            let workflow_run_id: Option<Uuid> = column(row, statement, "workflow_run_id")?;
            let Some(workflow_run_id) = workflow_run_id else {
                continue;
            };
            claimed.push(ClaimedWakeUp {
                workflow_run_id,
                limit_key_digest: column(row, statement, "limit_key_digest")?,
                due_at: column(row, statement, "due_at")?,
                claimed_at: column(row, statement, "claimed_at")?,
                claim_generation: column(row, statement, "claim_generation")?,
                route_id: column(row, statement, "route_id")?,
                queue_id: column(row, statement, "queue_id")?,
                execution_mode: execution_mode_of(statement, row, "workflow run", workflow_run_id)?,
                workflow_version_id: column(row, statement, "workflow_version_id")?,
                workflow_name: column(row, statement, "workflow_name")?,
                workflow_version: column(row, statement, "workflow_version")?,
                run_limit_id: column(row, statement, "run_limit_id")?,
                priority: column(row, statement, "priority")?,
                retention_class_id: column(row, statement, "retention_class_id")?,
                queue_stripe: column(row, statement, "queue_stripe")?,
                cluster_stripe: column(row, statement, "cluster_stripe")?,
            });
        }
        Ok(TakeRows { flags, claimed })
    }

    async fn give_back(&self, pool: &CorePool, log: StatementLog, rows: &[Row]) {
        let statement = &CLAIM_WAKE_UPS_SIMPLE;
        for row in rows {
            let key = column::<Option<Uuid>>(row, statement, "workflow_run_id")
                .and_then(|id| {
                    Ok((
                        id,
                        column::<i16>(row, statement, "retention_class_id")?,
                        column::<i64>(row, statement, "claim_generation")?,
                    ))
                })
                .ok();
            let Some((Some(workflow_run_id), retention_class_id, claim_generation)) = key else {
                continue;
            };
            let released = release_wake_up_unhosted(
                pool,
                log,
                workflow_run_id,
                retention_class_id,
                self.request.registration.worker_id,
                claim_generation,
                None,
                None,
            )
            .await;
            if let Err(error) = released {
                tracing::warn!(
                    %workflow_run_id,
                    wake_up_generation = claim_generation,
                    %error,
                    "a claimed wake-up that a refused claim pass read could not be given back: {error}"
                );
            }
        }
    }
}

/// Claims for `kind`. Never `COMMIT`s more than one transaction and never
/// waits for a permit stripe.
///
/// Errors: the failure of a statement, or a row that breaks the contract of
/// its statement. After an error nothing is claimed or the transaction rolls
/// back with the connection.
pub(super) async fn run_claim_pass<K: ClaimKind>(
    pool: &CorePool,
    log: StatementLog,
    kind: &K,
) -> Result<PassParts<K::Claimed>, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_LIVE_WORKER_FOR_SHARE, deadline).await?;
    let routes = kind.routes();
    let first = TakeBindings::without_permits(&routes, kind.limit());
    let (statement, bound) = kind.bound(&first);
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let answered_at = Instant::now();
    let taken = match kind.decode(statement, &rows) {
        Ok(taken) => taken,
        Err(refused) => {
            kind.give_back(pool, log, &rows).await;
            return Err(refused);
        }
    };
    match (taken.flags.worker_found, taken.flags.pools_exist) {
        (false, _) => Ok(PassParts::worker_gone()),
        (true, false) => Ok(PassParts {
            left: left_without_permits(&taken, kind.limit(), answered_at),
            claimed: taken.claimed,
            worker_live: true,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
        }),
        (true, true) => {
            let look = Look::read(statement, &rows, &taken.flags, answered_at)?;
            let due = look.due_routes(&routes);
            if due.is_empty() {
                return Ok(PassParts {
                    left: look.left_with_nothing_to_claim(),
                    cluster_permits_exhausted: look.cluster_is_full,
                    exhausted_queue_ids: look.full_queue_ids,
                    ..PassParts::idle(true)
                });
            }
            claim_under_permits(&mut conn, log, kind, &due, &look, deadline).await
        }
    }
}

/// What the first statement of a pass read, without a lock, when a permit pool exists.
struct Look {
    /// The queues with a free permit, or with no cap, that have a due entry.
    due_queue_ids: Vec<i16>,
    /// The cluster has no free permit: no queue was read.
    cluster_is_full: bool,
    /// The queues with no free permit: they were not read. A permit that comes back after the
    /// snapshot of the statement owes a notice, which commits with it.
    full_queue_ids: Vec<i16>,
    /// The first later due time in every queue that was read.
    next_due: NextDue,
}

impl Look {
    fn read(
        statement: &'static TypedStatement,
        rows: &[Row],
        flags: &TakeFlags,
        answered_at: Instant,
    ) -> Result<Self, BrokerError> {
        let first = rows.first().ok_or_else(|| RowDecodeError::Shape {
            statement: statement.name(),
            reason: "a take statement answers at least one row".to_owned(),
        })?;
        Ok(Self {
            due_queue_ids: column(first, statement, "due_queue_ids")?,
            cluster_is_full: column(first, statement, "cluster_is_full")?,
            full_queue_ids: column(first, statement, "full_queue_ids")?,
            next_due: NextDue::from_seconds_away(flags.next_due_seconds, answered_at),
        })
    }

    /// `exhausted`, found under the locks, with the queues that were full before. Pure.
    fn with_full_queues(&self, exhausted: Vec<i16>) -> Vec<i16> {
        self.full_queue_ids
            .iter()
            .copied()
            .chain(exhausted)
            .collect()
    }

    /// What kept the served queues that were not read. Pure.
    fn refusal(&self) -> PermitRefusal {
        match (self.cluster_is_full, self.full_queue_ids.is_empty()) {
            (true, _) => PermitRefusal::NoneFreeInCluster,
            (false, false) => PermitRefusal::NoneFree,
            (false, true) => PermitRefusal::NoQueue,
        }
    }

    /// What a pass left that found no due entry in the queues that it read. A queue without a
    /// free permit can have one. Pure.
    fn left_with_nothing_to_claim(&self) -> LeftInRoutes {
        match self.refusal() {
            PermitRefusal::NoQueue => LeftInRoutes::NoneDue(self.next_due),
            kept @ (PermitRefusal::NoneFree
            | PermitRefusal::NoneFreeInCluster
            | PermitRefusal::FreeButHeld) => kept.left(self.next_due),
        }
    }

    /// The routes of the queues that have a due entry. Pure.
    fn due_routes(&self, routes: &[PassRoute]) -> Vec<PassRoute> {
        routes
            .iter()
            .filter(|route| self.due_queue_ids.contains(&route.queue_id))
            .copied()
            .collect()
    }
}

/// The pass of a cluster or a served queue with a permit pool: one
/// transaction that locks the stripes, takes and commits. `routes` are those of the queues
/// with a due entry, as `look` found them.
async fn claim_under_permits<K: ClaimKind>(
    conn: &mut PooledConnection,
    log: StatementLog,
    kind: &K,
    routes: &[PassRoute],
    look: &Look,
    deadline: WorkDeadline,
) -> Result<PassParts<K::Claimed>, BrokerError> {
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let plan = plan_permits(&mut tx, log, routes, kind.limit(), deadline).await?;
    let (bindings, refusal, free) = match plan {
        PermitPlan::NothingToClaim {
            cluster_permits_exhausted,
            exhausted_queue_ids,
            refusal,
        } => {
            let live = worker_is_live(&mut tx, log, kind.registration(), deadline).await?;
            roll_back(tx, deadline).await?;
            return Ok(match live {
                false => PassParts::worker_gone(),
                true => PassParts {
                    cluster_permits_exhausted,
                    exhausted_queue_ids: look.with_full_queues(exhausted_queue_ids),
                    left: refusal.and(look.refusal()).left(look.next_due),
                    ..PassParts::idle(true)
                },
            });
        }
        PermitPlan::Claim(bindings, refusal, free) => (bindings, refusal, free),
    };
    let (statement, bound) = kind.bound(&bindings);
    let rows = query_in(&mut tx, log, &bound, deadline).await?;
    let answered_at = Instant::now();
    let taken = kind.decode(statement, &rows)?;
    if !taken.flags.worker_found {
        roll_back(tx, deadline).await?;
        return Ok(PassParts::worker_gone());
    }
    commit_or_error(tx, deadline).await?;
    Ok(PassParts {
        left: left_under_permits(
            &taken,
            free,
            refusal.and(look.refusal()),
            look.next_due,
            answered_at,
        ),
        claimed: taken.claimed,
        worker_live: true,
        cluster_permits_exhausted: false,
        exhausted_queue_ids: look.with_full_queues(bindings.exhausted_queue_ids),
    })
}

/// What a take of at most `limit` entries, answered at `answered_at`, left in
/// its routes when no permit bounds it. Pure.
fn left_without_permits<C>(
    taken: &TakeRows<C>,
    limit: ClaimLimit,
    answered_at: Instant,
) -> LeftInRoutes {
    if taken.claimed.len() >= limit.get() {
        return LeftInRoutes::MoreCanBeDue;
    }
    let next_due = NextDue::from_seconds_away(taken.flags.next_due_seconds, answered_at);
    match taken.claimed.is_empty() && taken.flags.saw_due {
        true => LeftInRoutes::QueueWithoutPermit(next_due),
        false => LeftInRoutes::NoneDue(next_due),
    }
}

/// What a take under permits, answered at `answered_at`, left in its routes. A
/// take that claimed an entry can have left a due one: the pass claims only
/// under the stripes that no other session had locked. When it used every free permit, no claim
/// can follow before one comes back, and its return is told. `refusal` is what kept the due
/// queues that it did not read; `look` is the first later due time of every served queue,
/// also of those that the take did not read. Pure.
fn left_under_permits<C>(
    taken: &TakeRows<C>,
    free: FreeInPools,
    refusal: PermitRefusal,
    look: NextDue,
    answered_at: Instant,
) -> LeftInRoutes {
    let next_due =
        NextDue::from_seconds_away(taken.flags.next_due_seconds, answered_at).earlier(look);
    if !taken.claimed.is_empty() {
        return free.left_after(taken.claimed.len(), next_due);
    }
    match (refusal, taken.flags.saw_due) {
        (PermitRefusal::NoQueue, false) => LeftInRoutes::NoneDue(next_due),
        (PermitRefusal::NoQueue, true) => LeftInRoutes::QueueWithoutPermit(next_due),
        (
            PermitRefusal::NoneFree | PermitRefusal::NoneFreeInCluster | PermitRefusal::FreeButHeld,
            _,
        ) => refusal.left(next_due),
    }
}

/// Why the plan of a pass left out a queue with a due entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PermitRefusal {
    /// It left out none.
    NoQueue,
    /// The permits of the queue are all taken. The return of one is told.
    NoneFree,
    /// The permits of the cluster are all taken. The return of one is told.
    NoneFreeInCluster,
    /// A permit is free in a stripe that another session has locked.
    FreeButHeld,
}

impl PermitRefusal {
    /// The refusal by the pool of the cluster, of which the pass holds no permit. Pure.
    const fn by_the_cluster(stripes: &LockedPoolStripes) -> Self {
        match stripes.free_in_pool {
            1.. => Self::FreeButHeld,
            0 => Self::NoneFreeInCluster,
        }
    }

    /// The refusal by the pool of a queue, of which the pass holds no permit. Pure.
    const fn by(stripes: &LockedPoolStripes) -> Self {
        match stripes.free_in_pool {
            1.. => Self::FreeButHeld,
            0 => Self::NoneFree,
        }
    }

    /// The refusal that decides for both: a full cluster keeps every entry, whatever a queue
    /// has; else the one that asks for the sooner claim. Pure.
    const fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::NoneFreeInCluster, _) | (_, Self::NoneFreeInCluster) => Self::NoneFreeInCluster,
            (Self::FreeButHeld, _) | (_, Self::FreeButHeld) => Self::FreeButHeld,
            (Self::NoneFree, _) | (_, Self::NoneFree) => Self::NoneFree,
            (Self::NoQueue, Self::NoQueue) => Self::NoQueue,
        }
    }

    /// What a pass that this refusal kept from every due entry left. Pure.
    const fn left(self, next_due: NextDue) -> LeftInRoutes {
        match self {
            Self::FreeButHeld => LeftInRoutes::FreePermitHeld(next_due),
            Self::NoneFreeInCluster => LeftInRoutes::ClusterWithoutPermit(next_due),
            Self::NoneFree | Self::NoQueue => LeftInRoutes::QueueWithoutPermit(next_due),
        }
    }
}

/// Locks the row of `registration` for share: whether it is live. A row of the same
/// number with another start time is another worker.
async fn worker_is_live(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    registration: WorkerRegistration,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &LOCK_LIVE_WORKER_FOR_SHARE
            .bind()
            .value(&registration.worker_id)
            .value(&registration.booted_at)
            .finish(),
        deadline,
    )
    .await?;
    Ok(!rows.is_empty())
}

/// What the stripes of a pass allow.
enum PermitPlan {
    /// The cluster has no free permit, or no served queue has one.
    NothingToClaim {
        cluster_permits_exhausted: bool,
        exhausted_queue_ids: Vec<i16>,
        refusal: PermitRefusal,
    },
    /// The bindings of the take, and what kept the queues that it does not read.
    Claim(Box<TakeBindings>, PermitRefusal, FreeInPools),
}

/// The permits that were free when the pass planned its take, in locked stripes too. `None`:
/// no cap bounds the claim there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FreeInPools {
    cluster: Option<usize>,
    /// Over the pools of the queues of the take; `None` when one of these queues has no cap.
    queues: Option<usize>,
}

impl FreeInPools {
    fn of(locked: &LockedPermits, routes: &[(PassRoute, usize)]) -> Self {
        let queue_ids: BTreeSet<i16> = routes.iter().map(|(route, _)| route.queue_id).collect();
        Self {
            cluster: locked.cluster.as_ref().map(|pool| pool.free_in_pool),
            queues: queue_ids
                .iter()
                .map(|queue_id| locked.queues.get(queue_id).map(|pool| pool.free_in_pool))
                .sum(),
        }
    }

    /// What a take of `claimed` entries, at least one, left. No queue gives more entries than
    /// it has free permits, so the sum over the queues is enough. Pure.
    fn left_after(self, claimed: usize, next_due: NextDue) -> LeftInRoutes {
        let all_used = |free: Option<usize>| free.is_some_and(|free| free <= claimed);
        match (all_used(self.cluster), all_used(self.queues)) {
            (true, _) => LeftInRoutes::ClusterWithoutPermit(next_due),
            (false, true) => LeftInRoutes::QueueWithoutPermit(next_due),
            (false, false) => LeftInRoutes::MoreCanBeDue,
        }
    }
}

/// What the pools of a pass locked.
#[derive(Default)]
struct LockedPermits {
    cluster_pool_id: Option<i16>,
    cluster: Option<LockedPoolStripes>,
    queue_pool_ids: HashMap<i16, i16>,
    queues: HashMap<i16, LockedPoolStripes>,
}

/// Locks the stripes of the pools in `routes`, then plans the take.
async fn plan_permits(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    routes: &[PassRoute],
    limit: ClaimLimit,
    deadline: WorkDeadline,
) -> Result<PermitPlan, BrokerError> {
    let want = limit.get();
    let locked = lock_permits(tx, log, routes, want, deadline).await?;
    let effective_limit = match &locked.cluster {
        Some(cluster) if cluster.total_free == 0 => {
            return Ok(PermitPlan::NothingToClaim {
                cluster_permits_exhausted: true,
                exhausted_queue_ids: Vec::new(),
                refusal: PermitRefusal::by_the_cluster(cluster),
            });
        }
        Some(cluster) => ClaimLimit::try_from(want.min(cluster.total_free))
            .expect("cluster_free >= 1 and want <= i32::MAX"),
        None => limit,
    };
    let refusal = exhausted_by(&locked);
    let (eligible, exhausted_queue_ids) = eligible_routes(routes, &locked, effective_limit.get());
    if eligible.is_empty() {
        return Ok(PermitPlan::NothingToClaim {
            cluster_permits_exhausted: false,
            exhausted_queue_ids,
            refusal,
        });
    }
    let free = FreeInPools::of(&locked, &eligible);
    let bindings = bindings_of(&eligible, &locked, effective_limit, exhausted_queue_ids);
    Ok(PermitPlan::Claim(Box::new(bindings), refusal, free))
}

/// The pools of `routes` and their locked stripes: the first stripe of each
/// pool in one statement, more stripes of a pool while it holds fewer free
/// permits than `want`.
async fn lock_permits(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    routes: &[PassRoute],
    want: usize,
    deadline: WorkDeadline,
) -> Result<LockedPermits, BrokerError> {
    let distinct_queues: Vec<i16> = routes
        .iter()
        .map(|route| route.queue_id)
        .collect::<BTreeSet<i16>>()
        .into_iter()
        .collect();
    let statement = &LOCK_PERMIT_POOLS_WITH_FIRST_STRIPE;
    let rows = query_in(
        tx,
        log,
        &statement.bind().value(&distinct_queues).finish(),
        deadline,
    )
    .await?;
    let mut locked = LockedPermits::default();
    let mut last_stripes: Vec<(PermitPoolKind, i16, i16)> = Vec::with_capacity(rows.len());
    for row in &rows {
        let pool_id: i16 = column(row, statement, "pool_id")?;
        let kind = pool_kind_of(statement, row)?;
        let free_in_pool: i64 = column(row, statement, "free_in_pool")?;
        let mut stripes = LockedPoolStripes::default();
        let first_stripe: Option<i16> = column(row, statement, "stripe")?;
        let first_free: Option<i32> = column(row, statement, "free")?;
        if let (Some(stripe), Some(free)) = (first_stripe, first_free) {
            stripes.add(stripe, free);
            last_stripes.push((kind, pool_id, stripe));
        }
        // The CHECK of the stripes keeps `free` at zero or above.
        stripes.free_in_pool = usize::try_from(free_in_pool).unwrap_or(0);
        record_pool(&mut locked, kind, pool_id, stripes);
    }
    for (kind, pool_id, first_stripe) in last_stripes {
        let slot = pool_slot(&mut locked, kind);
        lock_more_stripes(tx, log, pool_id, first_stripe, want, slot, deadline).await?;
    }
    Ok(locked)
}

fn pool_kind_of(
    statement: &'static TypedStatement,
    row: &Row,
) -> Result<PermitPoolKind, BrokerError> {
    let kind: i16 = column(row, statement, "kind")?;
    let queue_id: Option<i16> = column(row, statement, "queue_id")?;
    match (kind, queue_id) {
        (2, _) => Ok(PermitPoolKind::Cluster),
        (1, Some(queue_id)) => Ok(PermitPoolKind::Queue { queue_id }),
        (other, _) => Err(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("unknown permit pool kind {other}, or a queue pool with no queue"),
        }
        .into()),
    }
}

fn record_pool(
    locked: &mut LockedPermits,
    kind: PermitPoolKind,
    pool_id: i16,
    stripes: LockedPoolStripes,
) {
    match kind {
        PermitPoolKind::Cluster => {
            locked.cluster_pool_id = Some(pool_id);
            locked.cluster = Some(stripes);
        }
        PermitPoolKind::Queue { queue_id } => {
            locked.queue_pool_ids.insert(queue_id, pool_id);
            locked.queues.insert(queue_id, stripes);
        }
    }
}

/// The locked stripes that `kind` names. A pool that the statement listed is
/// always recorded before its stripes grow.
fn pool_slot(locked: &mut LockedPermits, kind: PermitPoolKind) -> &mut LockedPoolStripes {
    match kind {
        PermitPoolKind::Cluster => locked
            .cluster
            .get_or_insert_with(LockedPoolStripes::default),
        PermitPoolKind::Queue { queue_id } => locked.queues.entry(queue_id).or_default(),
    }
}

/// Locks more stripes of `pool_id` after `after_stripe`, in ascending order,
/// until the pool holds `want` free permits or has no more.
async fn lock_more_stripes(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pool_id: i16,
    after_stripe: i16,
    want: usize,
    stripes: &mut LockedPoolStripes,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut last_stripe = after_stripe;
    while stripes.total_free < want {
        let remaining = want.saturating_sub(stripes.total_free);
        let fetch_limit =
            i32::try_from(remaining.min(MORE_STRIPES_PER_STATEMENT)).unwrap_or(i32::MAX);
        let statement = &LOCK_MORE_FREE_STRIPES;
        let rows = query_in(
            tx,
            log,
            &statement
                .bind()
                .value(&pool_id)
                .value(&last_stripe)
                .value(&fetch_limit)
                .finish(),
            deadline,
        )
        .await?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            let stripe: i16 = column(row, statement, "stripe")?;
            let free: i32 = column(row, statement, "free")?;
            last_stripe = stripe;
            stripes.add(stripe, free);
            if stripes.total_free >= want {
                break;
            }
        }
    }
    Ok(())
}

/// What kept the queues of which the pass holds no permit. Pure.
fn exhausted_by(locked: &LockedPermits) -> PermitRefusal {
    locked
        .queues
        .values()
        .filter(|stripes| stripes.total_free == 0)
        .map(PermitRefusal::by)
        .fold(PermitRefusal::NoQueue, PermitRefusal::and)
}

/// The routes that can claim, each with its limit, and the served queues
/// without a free permit. Pure.
fn eligible_routes(
    routes: &[PassRoute],
    locked: &LockedPermits,
    effective_limit: usize,
) -> (Vec<(PassRoute, usize)>, Vec<i16>) {
    let mut exhausted_queue_ids = Vec::new();
    let mut eligible = Vec::with_capacity(routes.len());
    let mut seen_exhausted = BTreeSet::new();
    for &route in routes {
        match locked.queues.get(&route.queue_id) {
            Some(stripes) if stripes.total_free == 0 => {
                if seen_exhausted.insert(route.queue_id) {
                    exhausted_queue_ids.push(route.queue_id);
                }
            }
            Some(stripes) => eligible.push((route, stripes.total_free.min(effective_limit))),
            None => eligible.push((route, effective_limit)),
        }
    }
    eligible.sort_by_key(|(route, _)| (route.queue_priority, route.route_id));
    (eligible, exhausted_queue_ids)
}

/// Appends the stripe of each slot of the locked stripes directly into `out`:
/// one slot for each free permit, up to `cap`, in ascending stripe order.
/// Returns the number of slots appended. Pure.
fn push_slots(stripes: &LockedPoolStripes, cap: usize, out: &mut Vec<i16>) -> usize {
    let start = out.len();
    let mut left = cap;
    for &(stripe, free) in &stripes.stripes {
        if left == 0 {
            break;
        }
        let free_slots = usize::try_from(free.max(0)).unwrap_or(0);
        let take = free_slots.min(left);
        out.resize(out.len() + take, stripe);
        left -= take;
    }
    out.len() - start
}

/// The bindings of the take of `eligible` with the stripes in `locked`. Pure.
fn bindings_of(
    eligible: &[(PassRoute, usize)],
    locked: &LockedPermits,
    effective_limit: ClaimLimit,
    exhausted_queue_ids: Vec<i16>,
) -> TakeBindings {
    let effective_usize = effective_limit.get();
    let total_queue_slots: usize = locked
        .queues
        .values()
        .map(|stripes| stripes.total_free.min(effective_usize))
        .sum();
    let mut bindings = TakeBindings {
        route_ids: eligible.iter().map(|(route, _)| route.route_id).collect(),
        queue_ids: eligible.iter().map(|(route, _)| route.queue_id).collect(),
        queue_priorities: eligible
            .iter()
            .map(|(route, _)| route.queue_priority)
            .collect(),
        queue_limits: eligible
            .iter()
            .map(|(_, limit)| i32::try_from(*limit).expect("route limit <= ClaimLimit <= i32::MAX"))
            .collect(),
        needs_per_queue_cap: eligible.iter().any(|(_, limit)| *limit < effective_usize),
        effective_limit: effective_limit.as_i32(),
        cluster_pool_id: locked.cluster_pool_id,
        exhausted_queue_ids,
        queue_slot_queues: Vec::with_capacity(locked.queues.len()),
        queue_slot_firsts: Vec::with_capacity(locked.queues.len()),
        queue_slot_counts: Vec::with_capacity(locked.queues.len()),
        queue_slot_stripes: Vec::with_capacity(total_queue_slots),
        queue_pool_queues: Vec::with_capacity(locked.queue_pool_ids.len()),
        queue_pool_ids: Vec::with_capacity(locked.queue_pool_ids.len()),
        ..TakeBindings::default()
    };
    if let Some(cluster) = &locked.cluster {
        let cap = cluster.total_free.min(effective_usize);
        bindings.cluster_slot_stripes.reserve(cap);
        let _ = push_slots(cluster, cap, &mut bindings.cluster_slot_stripes);
    }
    for (&queue_id, stripes) in &locked.queues {
        let cap = stripes.total_free.min(effective_usize);
        let place = |slots: usize| i32::try_from(slots).expect("the slots of one claim fit an i32");
        let first = place(bindings.queue_slot_stripes.len() + 1);
        let count = push_slots(stripes, cap, &mut bindings.queue_slot_stripes);
        bindings.queue_slot_queues.push(queue_id);
        bindings.queue_slot_firsts.push(first);
        bindings.queue_slot_counts.push(place(count));
    }
    for (&queue_id, &pool_id) in &locked.queue_pool_ids {
        bindings.queue_pool_queues.push(queue_id);
        bindings.queue_pool_ids.push(pool_id);
    }
    bindings
}

impl From<PassParts<ClaimedAttempt>> for ClaimAttemptsOutcome {
    fn from(parts: PassParts<ClaimedAttempt>) -> Self {
        Self {
            claimed: parts.claimed,
            worker_live: parts.worker_live,
            cluster_permits_exhausted: parts.cluster_permits_exhausted,
            exhausted_queue_ids: parts.exhausted_queue_ids,
            left: parts.left,
        }
    }
}

impl From<PassParts<ClaimedWakeUp>> for ClaimWakeUpsOutcome {
    fn from(parts: PassParts<ClaimedWakeUp>) -> Self {
        Self {
            claimed: parts.claimed,
            worker_live: parts.worker_live,
            cluster_permits_exhausted: parts.cluster_permits_exhausted,
            exhausted_queue_ids: parts.exhausted_queue_ids,
            left: parts.left,
        }
    }
}

/// Claims up to `request.limit` due waiting attempts for `request.registration`.
///
/// Enforces:
/// - the live registration (`perennial_workers ... booted_at = $n AND dead_at IS NULL AND
///   stopped_at IS NULL FOR SHARE`): a claim of a lost registration takes nothing;
///   locked inside the take statement before any queue row
/// - queue pauses (`perennial_queue_pauses`)
/// - queue and cluster permit stripes (`perennial_queue_permit_pools` /
///   `perennial_queue_permit_stripes`), locked with `SKIP LOCKED`
/// - skipped task names (`NOT coalesce(e.task_name_id = ANY($skipped), false)`)
/// - the task runs that the worker holds (`e.task_run_id <> ALL($held)`)
/// - route priority ordering `(queue_priority, priority, due_at, task_run_id)`
///   with `FOR UPDATE SKIP LOCKED`
///
/// Round trips: 1 when no served queue and no cluster has a permit pool; with
/// a pool, that one, `BEGIN`, the pool statement, the take and `COMMIT`.
pub async fn claim_attempts(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimAttemptsRequest,
) -> Result<ClaimAttemptsOutcome, BrokerError> {
    if request.routes.is_empty() {
        return Ok(PassParts::idle(true).into());
    }
    let lease_us = duration_to_micros_i64(request.lease, "claim lease")?;
    let pass = AttemptsPass::new(request, lease_us);
    Ok(run_claim_pass(pool, log, &pass).await?.into())
}

/// Whether any due, unclaimed, unparked attempt of the given routes is ready
/// to claim right now (the eligibility predicates of `CLAIM_ATTEMPTS_SIMPLE`,
/// minus permit pools and worker liveness).
static HAS_DUE_UNCLAIMED_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_has_due_unclaimed_attempt",
    concat!(
        "SELECT EXISTS ( \
         SELECT 1 \
         FROM unnest($1::int4[], $2::int2[]) AS r(route_id, queue_id) \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         AND EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = r.route_id \
               AND e.priority = rp.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($3::int4[]), false) \
             ",
        not_held_by_worker!("4"),
        " \
         ) \
     ) AS has_due",
    ),
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

/// Whether at least one due attempt of `routes` (not in `skipped_task_name_ids`,
/// not paused, not parked, not past deadline, and not in `runs_held_by_worker`,
/// the task runs whose earlier attempt the claiming worker still holds) is
/// still unclaimed.
pub async fn has_due_unclaimed_attempt(
    pool: &CorePool,
    log: StatementLog,
    routes: &[ClaimRouteInput],
    skipped_task_name_ids: &[i32],
    runs_held_by_worker: &[Uuid],
) -> Result<bool, BrokerError> {
    if routes.is_empty() {
        return Ok(false);
    }
    let route_ids: Vec<i32> = routes.iter().map(|route| route.route_id).collect();
    let queue_ids: Vec<i16> = routes.iter().map(|route| route.queue_id).collect();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &HAS_DUE_UNCLAIMED_ATTEMPT, deadline).await?;
    let bound = HAS_DUE_UNCLAIMED_ATTEMPT
        .bind()
        .value(&route_ids)
        .value(&queue_ids)
        .value(&skipped_task_name_ids)
        .value(&runs_held_by_worker)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &HAS_DUE_UNCLAIMED_ATTEMPT)?;
    Ok(column(&row, &HAS_DUE_UNCLAIMED_ATTEMPT, "has_due")?)
}

/// Whether any due, unclaimed, unparked wake-up of the given routes is ready to
/// claim right now (the eligibility predicates of the simple take of wake-ups,
/// minus permit pools and worker liveness).
static HAS_DUE_UNCLAIMED_WAKE_UP: TypedStatement = TypedStatement::new(
    "claims_has_due_unclaimed_wake_up",
    "SELECT EXISTS ( \
         SELECT 1 \
         FROM unnest($1::int4[], $2::int2[]) AS r(route_id, queue_id) \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         AND EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_wake_up_queue e \
             WHERE e.route_id = r.route_id \
               AND e.priority = rp.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND e.workflow_run_id <> ALL($3::uuid[]) \
         ) \
     ) AS has_due",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

/// Whether at least one due wake-up of `routes` (not paused, not parked, and not
/// of `runs_held_by_worker`, the runs whose earlier wake-up the claiming worker
/// still holds) is still unclaimed.
///
/// Errors: [`BrokerError`] of the checkout or the statement; nothing was written.
pub async fn has_due_unclaimed_wake_up(
    pool: &CorePool,
    log: StatementLog,
    routes: &[WakeUpClaimRouteInput],
    runs_held_by_worker: &[Uuid],
) -> Result<bool, BrokerError> {
    if routes.is_empty() {
        return Ok(false);
    }
    let route_ids: Vec<i32> = routes.iter().map(|route| route.route_id).collect();
    let queue_ids: Vec<i16> = routes.iter().map(|route| route.queue_id).collect();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &HAS_DUE_UNCLAIMED_WAKE_UP, deadline).await?;
    let bound = HAS_DUE_UNCLAIMED_WAKE_UP
        .bind()
        .value(&route_ids)
        .value(&queue_ids)
        .value(&runs_held_by_worker)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &HAS_DUE_UNCLAIMED_WAKE_UP)?;
    Ok(column(&row, &HAS_DUE_UNCLAIMED_WAKE_UP, "has_due")?)
}

/// Claims up to `request.limit` due waiting wake-ups for `request.registration`,
/// as [`claim_attempts`] claims attempts.
pub async fn claim_wake_ups(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimWakeUpsRequest,
) -> Result<ClaimWakeUpsOutcome, BrokerError> {
    if request.routes.is_empty() {
        return Ok(PassParts::idle(true).into());
    }
    let pass = WakeUpsPass { request };
    Ok(run_claim_pass(pool, log, &pass).await?.into())
}

#[cfg(test)]
mod take_perf_tests {
    use super::*;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    #[test]
    fn bindings_of_writes_queue_slots_without_per_queue_temp_vecs() {
        let eligible: Vec<(PassRoute, usize)> = (1_i16..=16)
            .map(|q| {
                (
                    PassRoute {
                        route_id: i32::from(q),
                        queue_id: q,
                        queue_priority: 1,
                    },
                    8,
                )
            })
            .collect();
        let mut locked = LockedPermits::default();
        for q in 1_i16..=16 {
            locked.queues.insert(
                q,
                LockedPoolStripes {
                    stripes: vec![(0, 4), (1, 4)],
                    total_free: 8,
                    free_in_pool: 8,
                },
            );
            locked.queue_pool_ids.insert(q, q);
        }
        let limit = ClaimLimit::from_constant(8);

        let before = alloc_count_of_this_thread();
        let bindings = bindings_of(&eligible, &locked, limit, Vec::new());
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(bindings.queue_slot_queues.len(), 16);
        assert_eq!(bindings.queue_slot_stripes.len(), 16 * 8);
        // 10 output Vecs in TakeBindings (4 route/queue/prio/limit + 4 queue_slot_* + 2 queue_pool_*).
        // Previously +16 per-queue temp Vecs from slots_of + reallocs.
        assert_eq!(
            allocs, 10,
            "expected exactly 10 output Vec allocs (0 per-queue temp Vecs), got {allocs}"
        );
    }
}
