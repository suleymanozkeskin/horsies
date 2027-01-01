//! The queue permit pools that a registration writes: one pool for each
//! capped queue and one for a capped cluster, each with its counter stripes.
//!
//! The capacities of a pool sum to its limit, or to the permits in use while
//! more entries run than the limit allows. No permit of such a pool is free,
//! and `perennial_return_permits` gives up each returned permit above the
//! limit, so the claims obey a lowered cap from the registration on.
//!
//! A new pool counts the entries that run when it is made: every claimed
//! attempt and wake-up of the queue (or of the cluster) gets a stripe of it.
//! A claim statement that started before the registration committed sees no
//! pool, so its entries hold no permit.
//!
//! An owner whose newest registration declares no cap has no pool. An entry
//! that still names a stripe of a removed pool returns nothing, and a later
//! pool of the same owner gives it a new stripe.
//!
//! A changed cap that leaves a permit free, and a removed cap, owe the notice of a free
//! permit, as a return does.
//!
//! Locks, in the order of every other transaction (entries, task names, permits):
//!
//! 1. Before the registration locks a task name, [`make_new_pools`] locks the claimed
//!    entries of all owners of new pools: every attempt by its id, then every wake-up by
//!    its id. An end batch, a lease renewal and the reaper lock the entries of several
//!    queues in the same order. It counts only these entries: a count that found an entry
//!    claimed since would lock it out of this order. Such an entry holds no permit, as one
//!    of a claim that started before the commit. The stripes of a new pool are new rows,
//!    so no other transaction holds one.
//! 2. After every other write, [`change_stored_pools`] locks every stripe of each pool
//!    that changes, in ascending (pool, stripe) order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use tokio_postgres::{Row, Transaction};
use uuid::Uuid;

use super::{
    distribute_permits, next_smallint_id, resolve_stripe_count, PermitPoolKind, RegistrationError,
    RegistryInvariant,
};

#[cfg(any(test, feature = "test-support"))]
pub mod tests;

/// What a permit pool caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum PoolOwner {
    Queue { queue_id: i16 },
    Cluster,
}

impl PoolOwner {
    const QUEUE_KIND: i16 = PermitPoolKind::Queue.as_i16();
    const CLUSTER_KIND: i16 = PermitPoolKind::Cluster.as_i16();

    /// The owner of a stored pool row. Pure.
    ///
    /// Errors: a kind outside the closed set; a queue pool with no queue.
    fn stored(kind: i16, queue_id: Option<i16>) -> Result<Self, RegistrationError> {
        match (kind, queue_id) {
            (Self::QUEUE_KIND, Some(queue_id)) => Ok(Self::Queue { queue_id }),
            (Self::QUEUE_KIND, None) => Err(RegistrationError::InvariantBroken(
                RegistryInvariant::PermitPoolWithoutQueue,
            )),
            (Self::CLUSTER_KIND, _) => Ok(Self::Cluster),
            (code, _) => Err(RegistrationError::StoredCodeUnexpected {
                column: "perennial_queue_permit_pools.kind",
                code,
            }),
        }
    }

    const fn kind(self) -> PermitPoolKind {
        match self {
            Self::Queue { .. } => PermitPoolKind::Queue,
            Self::Cluster => PermitPoolKind::Cluster,
        }
    }

    /// The `queue_id` column of the pool row.
    const fn queue_id(self) -> Option<i16> {
        match self {
            Self::Queue { queue_id } => Some(queue_id),
            Self::Cluster => None,
        }
    }
}

/// The cap that a registration declares for an owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeclaredCap {
    Unlimited,
    AtMost(PermitCap),
}

impl DeclaredCap {
    /// The cap of a declaration: its limit and its configured stripe count.
    /// Pure.
    ///
    /// Errors: [`RegistrationError::InvalidDeclaration`] for a limit or a
    /// stripe count outside its range.
    pub fn of(limit: Option<i32>, stripes: Option<i16>) -> Result<Self, RegistrationError> {
        limit.map_or(Ok(Self::Unlimited), |limit| {
            Ok(Self::AtMost(PermitCap {
                limit,
                stripe_count: resolve_stripe_count("permit pool", limit, stripes)?,
            }))
        })
    }
}

/// At most `limit` claimed or running entries at once, counted in
/// `stripe_count` stripes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PermitCap {
    limit: i32,
    stripe_count: i16,
}

/// One stored pool row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StoredPool {
    pool_id: i16,
    owner: PoolOwner,
    cap: PermitCap,
}

/// The permits of one stripe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StripePermits {
    capacity: i32,
    free: i32,
}

impl StripePermits {
    const fn in_use(self) -> i32 {
        self.capacity - self.free
    }
}

/// The stripes of one pool, by number.
type Stripes = BTreeMap<i16, StripePermits>;

/// The permits in use of one pool, by stripe.
type InUse = BTreeMap<i16, i32>;

const READ_POOLS_SQL: &str = "SELECT pool_id, kind, queue_id, permit_limit, stripe_count \
     FROM perennial.perennial_queue_permit_pools \
     ORDER BY pool_id";

const READ_STRIPES_SQL: &str = "SELECT stripe, capacity, free \
     FROM perennial.perennial_queue_permit_stripes \
     WHERE pool_id = $1 \
     ORDER BY stripe";

const LOCK_STRIPES_SQL: &str = "SELECT stripe, capacity, free \
     FROM perennial.perennial_queue_permit_stripes \
     WHERE pool_id = $1 \
     ORDER BY stripe \
     FOR UPDATE";

const INSERT_POOL_SQL: &str = "INSERT INTO perennial.perennial_queue_permit_pools \
         (pool_id, permit_limit, queue_id, kind, stripe_count) \
     VALUES ($1, $2, $3, $4, $5)";

const UPDATE_POOL_SQL: &str = "UPDATE perennial.perennial_queue_permit_pools \
     SET permit_limit = $2, stripe_count = $3 \
     WHERE pool_id = $1";

const OWE_PERMIT_NOTICE_SQL: &str =
    "SELECT perennial.perennial_owe_permit_notice($1::int2, $2::int2)";

const DELETE_POOL_SQL: &str =
    "DELETE FROM perennial.perennial_queue_permit_pools WHERE pool_id = $1";

const WRITE_STRIPES_SQL: &str = "INSERT INTO perennial.perennial_queue_permit_stripes \
         (pool_id, stripe, capacity, free) \
     SELECT $1::int2, s.stripe, s.capacity, s.free \
     FROM unnest($2::int2[], $3::int4[], $4::int4[]) AS s(stripe, capacity, free) \
     ON CONFLICT (pool_id, stripe) DO UPDATE \
     SET capacity = EXCLUDED.capacity, free = EXCLUDED.free";

const DELETE_OTHER_STRIPES_SQL: &str = "DELETE FROM perennial.perennial_queue_permit_stripes \
     WHERE pool_id = $1 AND stripe <> ALL ($2::int2[])";

/// A queue table: its claimed entries hold permits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueTable {
    Attempts,
    WakeUps,
}

/// The names of a queue table in its statements.
struct QueueTableNames {
    table: &'static str,
    id: &'static str,
    /// The condition of a claimed entry: the predicate of the index that holds the claimed
    /// entries of the table. For a wake-up, a worker is there exactly when a claim time is
    /// there (CHECKs of the table).
    is_claimed: &'static str,
}

impl QueueTable {
    const fn names(self) -> QueueTableNames {
        match self {
            Self::Attempts => QueueTableNames {
                table: "perennial_attempt_queue",
                id: "task_run_id",
                is_claimed: "q.claimed_at IS NOT NULL",
            },
            Self::WakeUps => QueueTableNames {
                table: "perennial_wake_up_queue",
                id: "workflow_run_id",
                is_claimed: "q.worker_id IS NOT NULL",
            },
        }
    }
}

/// The claimed entries that this registration locked for its new pools.
struct LockedEntries {
    attempts: Vec<Uuid>,
    wake_ups: Vec<Uuid>,
}

impl LockedEntries {
    fn of(&self, table: QueueTable) -> &[Uuid] {
        match table {
            QueueTable::Attempts => &self.attempts,
            QueueTable::WakeUps => &self.wake_ups,
        }
    }
}

/// The permit pools after [`make_new_pools`]: what [`change_stored_pools`] has to do.
pub(super) struct PoolsToChange {
    /// The pool of each owner that had none.
    made: BTreeMap<PoolOwner, i16>,
    /// The pools that were stored before, by id, with the cap that the owner declares now.
    stored: BTreeMap<i16, (StoredPool, DeclaredCap)>,
}

/// Makes the pool of each owner in `declared` that has a cap and no pool, and counts the
/// entries that run. Changes no stored pool. Does not commit. The caller holds the lock of
/// the registry order, so no other transaction makes a pool before
/// [`change_stored_pools`].
///
/// Errors: [`RegistrationError::Statement`];
/// [`RegistrationError::RegistryIdRangeExhausted`] for a new pool with no
/// free id; a stored pool row outside its CHECKs.
pub(super) async fn make_new_pools(
    tx: &Transaction<'_>,
    declared: &BTreeMap<PoolOwner, DeclaredCap>,
) -> Result<PoolsToChange, RegistrationError> {
    let mut stored: BTreeMap<PoolOwner, StoredPool> = BTreeMap::new();
    for row in tx.query(READ_POOLS_SQL, &[]).await? {
        let pool = stored_pool(&row)?;
        let _none = stored.insert(pool.owner, pool);
    }

    let mut new: BTreeMap<PoolOwner, PermitCap> = BTreeMap::new();
    let mut changes = PoolsToChange {
        made: BTreeMap::new(),
        stored: BTreeMap::new(),
    };
    for (&owner, &cap) in declared {
        match (stored.get(&owner), cap) {
            (Some(&pool), cap) => {
                let _none = changes.stored.insert(pool.pool_id, (pool, cap));
            }
            (None, DeclaredCap::AtMost(cap)) => {
                let _none = new.insert(owner, cap);
            }
            (None, DeclaredCap::Unlimited) => {}
        }
    }
    if new.is_empty() {
        return Ok(changes);
    }
    let locked = LockedEntries {
        attempts: lock_running(tx, QueueTable::Attempts, &new).await?,
        wake_ups: lock_running(tx, QueueTable::WakeUps, &new).await?,
    };
    for (owner, cap) in new {
        let pool_id = create_pool(tx, owner, cap, &locked).await?;
        let _none = changes.made.insert(owner, pool_id);
    }
    Ok(changes)
}

/// Makes the stored pools of `pools` agree with their caps. Returns the pool of each
/// capped owner, the new ones too. Writes nothing for an owner whose pool agrees already.
/// Does not commit.
///
/// Errors: [`RegistrationError::Statement`].
pub(super) async fn change_stored_pools(
    tx: &Transaction<'_>,
    pools: PoolsToChange,
) -> Result<BTreeMap<PoolOwner, i16>, RegistrationError> {
    let PoolsToChange {
        made: mut pool_ids,
        stored,
    } = pools;
    for (pool, cap) in stored.into_values() {
        match cap {
            DeclaredCap::AtMost(cap) => {
                change_pool(tx, pool, cap).await?;
                let _none = pool_ids.insert(pool.owner, pool.pool_id);
            }
            DeclaredCap::Unlimited => {
                remove_pool(tx, pool.pool_id).await?;
                owe_permit_notice(tx, pool.owner).await?;
            }
        }
    }
    Ok(pool_ids)
}

fn stored_pool(row: &Row) -> Result<StoredPool, RegistrationError> {
    Ok(StoredPool {
        pool_id: row.try_get("pool_id")?,
        owner: PoolOwner::stored(row.try_get("kind")?, row.try_get("queue_id")?)?,
        cap: PermitCap {
            limit: row.try_get("permit_limit")?,
            stripe_count: row.try_get("stripe_count")?,
        },
    })
}

/// Locks the claimed entries of `table` of every owner in `new`, in the order of their ids,
/// and gives the ids.
async fn lock_running(
    tx: &Transaction<'_>,
    table: QueueTable,
    new: &BTreeMap<PoolOwner, PermitCap>,
) -> Result<Vec<Uuid>, RegistrationError> {
    let queues: Vec<i16> = new.keys().filter_map(|owner| owner.queue_id()).collect();
    let of_the_cluster = new.contains_key(&PoolOwner::Cluster);
    let rows = tx
        .query(&lock_running_sql(table), &[&of_the_cluster, &queues])
        .await?;
    let ids: Result<Vec<Uuid>, _> = rows.iter().map(|row| row.try_get("id")).collect();
    Ok(ids?)
}

/// The statement that locks the claimed entries of `table`: every one when `$1`, else those
/// of the queues `$2`. Pure.
///
/// It reads the ids first and has no order there, so no PostgreSQL version walks the primary
/// key of the whole queue to save the sort. An entry that another transaction gave back while
/// this one waited for its lock is left out: the condition of a claimed entry stands at the
/// lock too.
fn lock_running_sql(table: QueueTable) -> String {
    let QueueTableNames {
        table,
        id,
        is_claimed,
    } = table.names();
    format!(
        "WITH claimed AS MATERIALIZED ( \
             SELECT q.{id} AS id \
             FROM perennial.{table} q \
             WHERE {is_claimed} \
               AND ($1::boolean OR q.route_id IN ( \
                   SELECT r.route_id FROM perennial.perennial_claim_routes r \
                   WHERE r.queue_id = ANY($2::int2[]) \
               )) \
         ) \
         SELECT q.{id} AS id \
         FROM perennial.{table} q \
         WHERE q.{id} = ANY(ARRAY(SELECT c.id FROM claimed c)) \
           AND {is_claimed} \
         ORDER BY q.{id} \
         FOR UPDATE OF q"
    )
}

/// Inserts the pool of `owner` and counts its entries in `locked`.
async fn create_pool(
    tx: &Transaction<'_>,
    owner: PoolOwner,
    cap: PermitCap,
    locked: &LockedEntries,
) -> Result<i16, RegistrationError> {
    let pool_id = next_smallint_id(tx, "perennial_queue_permit_pools", "pool_id").await?;
    let _inserted = tx
        .execute(
            INSERT_POOL_SQL,
            &[
                &pool_id,
                &cap.limit,
                &owner.queue_id(),
                &owner.kind().as_i16(),
                &cap.stripe_count,
            ],
        )
        .await?;
    let mut in_use = InUse::new();
    for table in [QueueTable::Attempts, QueueTable::WakeUps] {
        let counted = tx
            .query(
                &count_running_sql(table, owner),
                &[&cap.stripe_count, &locked.of(table)],
            )
            .await?;
        for row in &counted {
            let stripe: i16 = row.try_get("stripe")?;
            let running: i32 = row.try_get("in_use")?;
            *in_use.entry(stripe).or_insert(0) += running;
        }
    }
    write_stripes(tx, pool_id, &planned_stripes(cap, &in_use)).await?;
    Ok(pool_id)
}

/// The statement that gives each entry `$2` of `table` under `owner` a stripe from 1 to
/// `$1`, in turn, and counts them by stripe. The caller holds the locks of `$2`. Pure.
fn count_running_sql(table: QueueTable, owner: PoolOwner) -> String {
    let QueueTableNames { table, id, .. } = table.names();
    let (stripe_column, of_owner) = match owner {
        PoolOwner::Queue { queue_id } => (
            "queue_stripe",
            format!(
                "AND q.route_id IN ( \
                     SELECT r.route_id FROM perennial.perennial_claim_routes r \
                     WHERE r.queue_id = {queue_id} \
                 ) "
            ),
        ),
        PoolOwner::Cluster => ("cluster_stripe", String::new()),
    };
    format!(
        "WITH running AS ( \
             SELECT q.{id} \
             FROM perennial.{table} q \
             WHERE q.{id} = ANY($2::uuid[]) {of_owner}\
         ), \
         placed AS ( \
             SELECT {id}, ((row_number() OVER (ORDER BY {id}) - 1) % $1::int2::bigint + 1)::int2 AS stripe \
             FROM running \
         ), \
         counted AS ( \
             UPDATE perennial.{table} q \
             SET {stripe_column} = p.stripe \
             FROM placed p \
             WHERE q.{id} = p.{id} \
             RETURNING p.stripe \
         ) \
         SELECT stripe, count(*)::int4 AS in_use FROM counted GROUP BY stripe"
    )
}

/// Gives `pool` the cap `cap`: the permits in use stay with their stripes.
async fn change_pool(
    tx: &Transaction<'_>,
    pool: StoredPool,
    cap: PermitCap,
) -> Result<(), RegistrationError> {
    let read = stripes_of(&tx.query(READ_STRIPES_SQL, &[&pool.pool_id]).await?)?;
    if pool.cap == cap && read == planned_stripes(cap, &in_use_of(&read)) {
        return Ok(());
    }
    let locked = stripes_of(&tx.query(LOCK_STRIPES_SQL, &[&pool.pool_id]).await?)?;
    let _updated = tx
        .execute(
            UPDATE_POOL_SQL,
            &[&pool.pool_id, &cap.limit, &cap.stripe_count],
        )
        .await?;
    let planned = planned_stripes(cap, &in_use_of(&locked));
    write_stripes(tx, pool.pool_id, &planned).await?;
    if planned.values().any(|permits| permits.free > 0) {
        owe_permit_notice(tx, pool.owner).await?;
    }
    Ok(())
}

/// Owes the notice that a permit of `owner` is free: a raised or a removed cap lets a worker
/// claim an entry that it was refused for.
async fn owe_permit_notice(
    tx: &Transaction<'_>,
    owner: PoolOwner,
) -> Result<(), RegistrationError> {
    let _owed = tx
        .query(
            OWE_PERMIT_NOTICE_SQL,
            &[&owner.kind().as_i16(), &owner.queue_id()],
        )
        .await?;
    Ok(())
}

/// Deletes the pool `pool_id` with its stripes, after the claims and the
/// returns that hold one of them.
async fn remove_pool(tx: &Transaction<'_>, pool_id: i16) -> Result<(), RegistrationError> {
    let _locked = tx.query(LOCK_STRIPES_SQL, &[&pool_id]).await?;
    write_stripes(tx, pool_id, &Stripes::new()).await?;
    let _deleted = tx.execute(DELETE_POOL_SQL, &[&pool_id]).await?;
    Ok(())
}

/// Makes the stripes of the pool `pool_id` exactly `stripes`.
async fn write_stripes(
    tx: &Transaction<'_>,
    pool_id: i16,
    stripes: &Stripes,
) -> Result<(), RegistrationError> {
    let numbers: Vec<i16> = stripes.keys().copied().collect();
    let capacities: Vec<i32> = stripes.values().map(|permits| permits.capacity).collect();
    let free: Vec<i32> = stripes.values().map(|permits| permits.free).collect();
    let _deleted = tx
        .execute(DELETE_OTHER_STRIPES_SQL, &[&pool_id, &numbers])
        .await?;
    let _written = tx
        .execute(WRITE_STRIPES_SQL, &[&pool_id, &numbers, &capacities, &free])
        .await?;
    Ok(())
}

fn stripes_of(rows: &[Row]) -> Result<Stripes, RegistrationError> {
    rows.iter()
        .map(|row| -> Result<(i16, StripePermits), RegistrationError> {
            let permits = StripePermits {
                capacity: row.try_get("capacity")?,
                free: row.try_get("free")?,
            };
            Ok((row.try_get("stripe")?, permits))
        })
        .collect()
}

fn in_use_of(stripes: &Stripes) -> InUse {
    stripes
        .iter()
        .map(|(&stripe, permits)| (stripe, permits.in_use()))
        .collect()
}

/// The stripes of a pool of `cap` with the permits `in_use`. Pure.
///
/// Each stripe keeps its permits in use. The permits that the limit leaves
/// go to the stripes `1..=stripe_count` in ascending order, each up to its
/// even share of the limit: the shares above the permits in use sum to at
/// least the permits left, so every one of them is given. A stripe with no
/// permit is left out.
fn planned_stripes(cap: PermitCap, in_use: &InUse) -> Stripes {
    let running: i64 = in_use.values().map(|&permits| i64::from(permits)).sum();
    let mut left = i32::try_from(i64::from(cap.limit) - running)
        .unwrap_or(0)
        .max(0);
    let mut stripes: Stripes = in_use
        .iter()
        .map(|(&stripe, &permits)| {
            (
                stripe,
                StripePermits {
                    capacity: permits,
                    free: 0,
                },
            )
        })
        .collect();
    for (stripe, share) in distribute_permits(cap.limit, cap.stripe_count) {
        let permits = stripes.entry(stripe).or_insert(StripePermits {
            capacity: 0,
            free: 0,
        });
        let free = (share - permits.capacity).max(0).min(left);
        permits.capacity += free;
        permits.free = free;
        left -= free;
    }
    stripes.retain(|_, permits| permits.capacity > 0);
    stripes
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_write_of_the_permit_stripes_is_linear() {
        assert_linear_in_the_batch(
            "",
            &["perennial_queue_permit_stripes"],
            &[BatchStatement {
                name: "WRITE_STRIPES_SQL",
                sql: WRITE_STRIPES_SQL,
                members: &["s"],
            }],
        )
        .await;
    }
}
