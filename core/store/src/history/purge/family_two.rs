//! The purge of the ended trees of a workflow-family range.
//!
//! One pass reads pages of ended roots in `(ended_at, id)` order from the
//! leaf-local roots index, keeps the trees that pass the eligibility check
//! without any lock, packs them into batches ([`super::trees`]), and deletes
//! each batch in one transaction. The transaction follows the lock order of
//! the engine and waits for none of its locks:
//! 1. the workflow run rows, ascending id, `FOR UPDATE SKIP LOCKED`;
//! 2. the workflow run advisory locks (`LOCK_NS_WORKFLOW_RUN`), ascending
//!    key, tried;
//! 3. the id range lock (`LOCK_NS_ID_RANGE`), tried.
//!
//! Then the eligibility check runs again, in a snapshot taken after the
//! locks, and then the deletes, children first, the workflow runs last. A
//! tree that lost a row lock or an advisory lock, or that fails the second
//! check, stays whole: nothing of a tree is deleted partly, except the
//! chunks of a tree that is larger than one transaction (bottom-up, root
//! last), and the parts of a run whose rows are too many for one statement.
//! The root is the only way to find the rest of a tree, so a chunk that stays
//! keeps the chunks after it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};
use std::num::{NonZeroU32, NonZeroUsize};

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{query_unnamed_in, read_unnamed_on};
use crate::history::errors::HistoryError;
use crate::history::names::WORKFLOW_RUNS_TABLE;
use crate::history::outcomes::PartitionUnitFailure;
use crate::history::partitions::catalog::{checkout_maintenance, unnamed_column};
use crate::history::partitions::retirement::try_id_range_lock_in;
use crate::history::purge::deletes::{delete_runs_in, RowLimit, RunIds, RunRows};
use crate::history::purge::places::{PageCursor, PurgePlaces};
use crate::history::purge::range::RangeJob;
use crate::history::purge::report::{PurgeEnd, PurgedCounts};
use crate::history::purge::tree_sql::{
    eligible_roots_statement, members_statement, root_page_statement,
};
use crate::history::purge::trees::{
    half_of_batch, pack_batches, BatchLimits, DeleteUnit, TaskMember, TreeMembers, WorkflowMember,
};
use crate::history::purge::walk::{DeleteSize, EndedRun, FamilyOutcome, HalfBatch, RangeWalk};
use perennial_core_db::db::{IsolationLevel, ParameterType, Transaction};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::length::postgres_millis_setting;

const ROOT_PAGE: &str = "purge_read_root_page";
const MEMBERS: &str = "purge_read_tree_members";
const ELIGIBLE: &str = "purge_check_eligible_roots";
const LOCK_ROWS: &str = "purge_lock_workflow_run_rows";
const LOCK_KEYS: &str = "purge_try_workflow_run_locks";
const RANGE_PURGING: &str = "purge_check_range_purging";
const SET_TIMEOUT: &str = "purge_set_statement_timeout";
const DELETE_BATCH: &str = "purge_delete_trees";

/// The batch of a delete in parts: one workflow run and one task run.
const ONE_RUN: BatchLimits = BatchLimits {
    trees: NonZeroUsize::MIN,
    workflow_runs: NonZeroUsize::MIN,
    task_runs: NonZeroUsize::MIN,
};

/// How one delete transaction ended.
enum BatchEnd {
    Committed { counts: PurgedCounts, rows: RunRows },
    RangeLockHeldByAnotherSession,
    RangeLeftPurgeStates,
}

/// How the deletes of the trees of one page ended.
enum PageEnd {
    /// Every tree of the page was deleted or kept.
    Handled,
    /// The page is read again from the place of the range: the server refused
    /// a batch, or a run has rows left.
    ReadAgain,
    /// The pass over the range ends.
    PassEnded(PurgeEnd),
}

/// The bounds of a batch from the options of `job`. Pure.
fn limits_of(job: RangeJob<'_>) -> BatchLimits {
    let size = |count: NonZeroU32| NonZeroUsize::try_from(count).unwrap_or(NonZeroUsize::MAX);
    BatchLimits {
        trees: size(job.options.trees_per_batch),
        workflow_runs: size(job.options.workflow_runs_per_batch),
        task_runs: size(job.options.task_runs_per_batch),
    }
}

/// The bounds of a page and its batches at `size`. Pure.
fn limits_at(size: DeleteSize<BatchLimits>) -> BatchLimits {
    match size {
        DeleteSize::Runs(limits) => limits,
        DeleteSize::RowsOfOneRun(_) => ONE_RUN,
    }
}

/// `limits` with half of `trees` trees, or `None` for one tree. Pure.
fn half_of_trees(limits: BatchLimits, trees: usize) -> Option<BatchLimits> {
    match trees {
        0 | 1 => None,
        trees => NonZeroUsize::new(trees / 2).map(|trees| BatchLimits { trees, ..limits }),
    }
}

/// Purges the ended trees of one workflow-family range from its place in
/// `places`, within the bounds of the options. A tree that cannot be read or
/// deleted alone is recorded in `failures`, and the pass goes on behind it.
///
/// Errors: a statement failed for a cause that is not of a batch
/// ([`HistoryError::Statement`]). A failed delete transaction rolled back:
/// nothing of its batch is deleted, and the batches before it are committed.
pub(super) async fn purge_workflow_family(
    job: RangeJob<'_>,
    places: &mut PurgePlaces,
    failures: &mut Vec<PartitionUnitFailure>,
) -> Result<FamilyOutcome, HistoryError> {
    let limits = limits_of(job);
    let one_tree = BatchLimits {
        trees: NonZeroUsize::MIN,
        ..limits
    };
    let mut walk = RangeWalk::new(job, places, failures, limits, one_tree);
    let bound = job.options.max_batches_per_pass.get();
    let mut deletes_left = bound;

    for _page in 0..bound {
        let limits = limits_at(walk.size);
        let roots = read_root_page(job, walk.place(), limits.trees).await?;
        let Some(last) = roots.last().copied() else {
            return Ok(walk.reached_the_last_run());
        };
        let trees = match eligible_trees(job, &roots).await {
            Ok(trees) => trees,
            Err(error) => {
                walk.read_failed(error, half_of_trees(limits, roots.len()), last)?;
                continue;
            }
        };
        match delete_trees(&mut walk, &roots, &trees, &mut deletes_left).await? {
            PageEnd::Handled => {
                walk.counts.kept += roots.len().saturating_sub(trees.len());
                walk.move_behind(last);
            }
            PageEnd::ReadAgain => continue,
            PageEnd::PassEnded(end) => return Ok(walk.ended(end)),
        }
        if roots.len() < limits.trees.get() {
            return Ok(walk.reached_the_last_run());
        }
    }
    Ok(walk.ended(PurgeEnd::BoundSpent))
}

/// Deletes the eligible `trees` of a page of `roots`, batch by batch, at the
/// size of `walk`, while `deletes_left` lasts.
///
/// Errors: as [`purge_workflow_family`].
async fn delete_trees(
    walk: &mut RangeWalk<'_, BatchLimits>,
    roots: &[EndedRun],
    trees: &[TreeMembers],
    deletes_left: &mut u32,
) -> Result<PageEnd, HistoryError> {
    let limits = limits_at(walk.size);
    let mut kept_tree: Option<Uuid> = None;
    for batch in pack_batches(trees, limits) {
        let Some(unit) = batch.last() else { continue };
        if kept_tree == Some(unit.root_id) {
            continue;
        }
        let Some(root) = roots.iter().copied().find(|root| root.id == unit.root_id) else {
            return Err(ContractBreach::impossible(
                format!("the tree of workflow run {}", unit.root_id),
                "it is not on the page that it was read for",
            )
            .into());
        };
        let Some(left) = deletes_left.checked_sub(1) else {
            return Ok(PageEnd::PassEnded(PurgeEnd::BoundSpent));
        };
        *deletes_left = left;
        match run_batch(walk.job, &batch, walk.size.row_limit()).await {
            Ok(BatchEnd::Committed { counts, rows }) => {
                walk.committed(counts);
                match rows {
                    RunRows::AllDeleted => {}
                    RunRows::MoreLeft => return Ok(PageEnd::ReadAgain),
                }
                if !unit.whole_tree && counts.kept > 0 {
                    kept_tree = Some(unit.root_id);
                }
                if unit.deletes_root() || kept_tree == Some(unit.root_id) {
                    walk.move_behind(root);
                }
            }
            Ok(BatchEnd::RangeLockHeldByAnotherSession) => {
                return Ok(PageEnd::PassEnded(PurgeEnd::RangeLockHeldByAnotherSession));
            }
            Ok(BatchEnd::RangeLeftPurgeStates) => {
                return Ok(PageEnd::PassEnded(PurgeEnd::RangeLeftPurgeStates));
            }
            Err(error) => {
                let half = HalfBatch {
                    of_runs: half_of_trees(limits, batch.len()),
                    of_work: half_of_batch(&batch),
                };
                walk.delete_failed(error, half, root)?;
                return Ok(PageEnd::ReadAgain);
            }
        }
    }
    Ok(PageEnd::Handled)
}

async fn read_root_page(
    job: RangeJob<'_>,
    cursor: PageCursor,
    page_size: NonZeroUsize,
) -> Result<Vec<EndedRun>, HistoryError> {
    let sql = root_page_statement(job.leaves, cursor)?;
    let deadline = job.pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(job.pool, ROOT_PAGE, deadline).await?;
    let limit = i64::try_from(page_size.get()).unwrap_or(i64::MAX);
    let period = job.period_days();
    let rows = match cursor {
        PageCursor::Start => {
            read_unnamed_on(
                &mut conn,
                job.log,
                ROOT_PAGE,
                &sql,
                &[ParameterType::Int4, ParameterType::Int8],
                &[&period, &limit],
                deadline,
            )
            .await?
        }
        PageCursor::After { ended_at, id } => {
            read_unnamed_on(
                &mut conn,
                job.log,
                ROOT_PAGE,
                &sql,
                &[
                    ParameterType::Int4,
                    ParameterType::Int8,
                    ParameterType::Timestamptz,
                    ParameterType::Uuid,
                ],
                &[&period, &limit, &ended_at, &id],
                deadline,
            )
            .await?
        }
    };
    let mut roots = Vec::with_capacity(rows.len());
    for row in &rows {
        roots.push(EndedRun {
            id: unnamed_column(row, ROOT_PAGE, "id")?,
            ended_at: unnamed_column(row, ROOT_PAGE, "ended_at")?,
        });
    }
    Ok(roots)
}

/// The members of the roots of `roots` that pass the eligibility check, in
/// the order of `roots`. Reads without a lock.
async fn eligible_trees(
    job: RangeJob<'_>,
    roots: &[EndedRun],
) -> Result<Vec<TreeMembers>, HistoryError> {
    let deadline = job.pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(job.pool, ELIGIBLE, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let ids: Vec<Uuid> = roots.iter().map(|root| root.id).collect();
    let read = async {
        let eligible = eligible_in(&mut tx, job, &ids, deadline).await?;
        let eligible_ids: Vec<Uuid> = ids
            .iter()
            .copied()
            .filter(|id| eligible.contains(id))
            .collect();
        members_in(&mut tx, job, &eligible_ids, deadline).await
    }
    .await;
    match read {
        Ok(mut members) => {
            tx.commit(deadline).await?;
            Ok(ids.iter().filter_map(|id| members.remove(id)).collect())
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            Err(error)
        }
    }
}

async fn eligible_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    roots: &[Uuid],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<HashSet<Uuid>, HistoryError> {
    if roots.is_empty() {
        return Ok(HashSet::new());
    }
    let sql = eligible_roots_statement(job.leaves)?;
    let roots_value = roots.to_vec();
    let (class, period) = (job.range.retention_class_id, job.period_days());
    let rows = query_unnamed_in(
        tx,
        job.log,
        ELIGIBLE,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[&roots_value, &class, &period],
        deadline,
    )
    .await?;
    let mut eligible = HashSet::with_capacity(rows.len());
    for row in &rows {
        eligible.insert(unnamed_column::<Uuid>(row, ELIGIBLE, "root_id")?);
    }
    Ok(eligible)
}

async fn members_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    roots: &[Uuid],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<HashMap<Uuid, TreeMembers>, HistoryError> {
    if roots.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = members_statement(job.leaves)?;
    let roots_value = roots.to_vec();
    let class = job.range.retention_class_id;
    let rows = query_unnamed_in(
        tx,
        job.log,
        MEMBERS,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&roots_value, &class],
        deadline,
    )
    .await?;
    let mut trees: HashMap<Uuid, TreeMembers> = HashMap::new();
    for row in &rows {
        let root_id: Uuid = unnamed_column(row, MEMBERS, "root_id")?;
        let kind: i16 = unnamed_column(row, MEMBERS, "kind")?;
        let id: Uuid = unnamed_column(row, MEMBERS, "id")?;
        let tree = trees.entry(root_id).or_insert_with(|| TreeMembers {
            root_id,
            workflow_runs: Vec::new(),
            task_runs: Vec::new(),
        });
        match kind {
            1 => tree.workflow_runs.push(WorkflowMember {
                id,
                depth: unnamed_column(row, MEMBERS, "depth")?,
            }),
            2 => tree.task_runs.push(TaskMember {
                id,
                owner: unnamed_column(row, MEMBERS, "owner_id")?,
            }),
            other => {
                return Err(ContractBreach::impossible(
                    format!("the tree of workflow run {root_id}"),
                    format!("the read of its members answered {id} with the kind {other}"),
                )
                .into());
            }
        }
    }
    Ok(trees)
}

/// Runs one delete transaction over `batch`, within `limit`.
async fn run_batch(
    job: RangeJob<'_>,
    batch: &[DeleteUnit],
    limit: RowLimit,
) -> Result<BatchEnd, HistoryError> {
    let deadline = job.batch_deadline();
    let mut conn = checkout_maintenance(job.pool, DELETE_BATCH, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    match delete_batch_in(&mut tx, job, batch, limit, deadline).await {
        Ok(BatchEnd::Committed { counts, rows }) => {
            tx.commit(deadline).await?;
            Ok(BatchEnd::Committed { counts, rows })
        }
        Ok(ended_without_delete) => {
            let _rolled = tx.rollback(deadline).await;
            Ok(ended_without_delete)
        }
        Err(error) => {
            let _rolled = tx.rollback(deadline).await;
            Err(error)
        }
    }
}

/// What the lock phase of a delete transaction left.
enum LockPhase<'a> {
    /// The units that hold every row lock, run lock and the range lock.
    Locked(Vec<&'a DeleteUnit>),
    /// The transaction must end without a delete.
    EndedWithoutDelete(BatchEnd),
}

/// The rows that one delete transaction removes, and what it counts.
struct DeletePlan {
    /// The units that the plan deletes (all or part of their rows).
    units_planned: usize,
    counts: PurgedCounts,
    workflow_run_ids: Vec<Uuid>,
    task_run_ids: Vec<Uuid>,
}

async fn delete_batch_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    batch: &[DeleteUnit],
    limit: RowLimit,
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<BatchEnd, HistoryError> {
    set_statement_timeout(tx, job, deadline).await?;
    let units = match lock_units_in(tx, job, batch, deadline).await? {
        LockPhase::Locked(units) => units,
        LockPhase::EndedWithoutDelete(end) => return Ok(end),
    };
    let plan = plan_deletes_in(tx, job, &units, deadline).await?;
    let runs = RunIds {
        workflow_runs: &plan.workflow_run_ids,
        task_runs: &plan.task_run_ids,
    };
    let (deleted, rows) = delete_runs_in(tx, job, runs, limit, deadline).await?;
    let counts = match rows {
        RunRows::AllDeleted => PurgedCounts {
            rows: deleted,
            kept: batch.len().saturating_sub(plan.units_planned),
            ..plan.counts
        },
        // The runs are counted by the transaction that deletes their last rows.
        RunRows::MoreLeft => PurgedCounts {
            rows: deleted,
            ..PurgedCounts::default()
        },
    };
    Ok(BatchEnd::Committed { counts, rows })
}

/// Takes, in the lock order of the engine, the row locks, the run locks and
/// the id range lock of the batch, and keeps the units that got every lock.
async fn lock_units_in<'a>(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    batch: &'a [DeleteUnit],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<LockPhase<'a>, HistoryError> {
    let all_ids: Vec<Uuid> = batch
        .iter()
        .flat_map(|unit| unit.workflow_run_ids.iter().copied())
        .collect();
    let locked_rows = lock_workflow_rows_in(tx, job, &all_ids, deadline).await?;
    let after_rows: Vec<&DeleteUnit> = batch
        .iter()
        .filter(|unit| {
            unit.workflow_run_ids
                .iter()
                .all(|id| locked_rows.contains(id))
        })
        .collect();

    let row_locked_ids: Vec<Uuid> = after_rows
        .iter()
        .flat_map(|unit| unit.workflow_run_ids.iter().copied())
        .collect();
    let locked_keys = try_workflow_run_locks_in(tx, job, &row_locked_ids, deadline).await?;
    let after_keys: Vec<&DeleteUnit> = after_rows
        .into_iter()
        .filter(|unit| {
            unit.workflow_run_ids
                .iter()
                .all(|id| locked_keys.contains(id))
        })
        .collect();

    if !try_id_range_lock_in(tx, job.log, job.range.range_id, deadline).await? {
        return Ok(LockPhase::EndedWithoutDelete(
            BatchEnd::RangeLockHeldByAnotherSession,
        ));
    }
    if !range_is_purging_in(tx, job, deadline).await? {
        return Ok(LockPhase::EndedWithoutDelete(
            BatchEnd::RangeLeftPurgeStates,
        ));
    }
    Ok(LockPhase::Locked(after_keys))
}

/// Checks the locked units again in a snapshot taken after the locks, and
/// plans the rows to delete: each unit that is still eligible, cut to the
/// members that still exist.
async fn plan_deletes_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    units: &[&DeleteUnit],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<DeletePlan, HistoryError> {
    let roots: Vec<Uuid> = units.iter().map(|unit| unit.root_id).collect();
    let eligible = eligible_in(tx, job, &roots, deadline).await?;
    let eligible_roots: Vec<Uuid> = roots
        .iter()
        .copied()
        .filter(|root| eligible.contains(root))
        .collect();
    let members = members_in(tx, job, &eligible_roots, deadline).await?;

    let mut plan = DeletePlan {
        units_planned: 0,
        counts: PurgedCounts::default(),
        workflow_run_ids: Vec::new(),
        task_run_ids: Vec::new(),
    };
    for unit in units.iter().filter(|unit| eligible.contains(&unit.root_id)) {
        let Some(tree) = members.get(&unit.root_id) else {
            continue;
        };
        if unit.whole_tree && tree.workflow_runs.len() != unit.workflow_run_ids.len() {
            continue;
        }
        let current: HashSet<Uuid> = tree.workflow_runs.iter().map(|member| member.id).collect();
        let current_tasks: HashSet<Uuid> = tree.task_runs.iter().map(|member| member.id).collect();
        let workflow_runs = unit
            .workflow_run_ids
            .iter()
            .filter(|id| current.contains(id));
        let task_runs = unit
            .task_run_ids
            .iter()
            .filter(|id| current_tasks.contains(id));
        let (before_workflow, before_tasks) =
            (plan.workflow_run_ids.len(), plan.task_run_ids.len());
        plan.workflow_run_ids.extend(workflow_runs);
        plan.task_run_ids.extend(task_runs);
        plan.units_planned += 1;
        plan.counts.trees += usize::from(unit.deletes_root());
        plan.counts.workflow_runs += plan.workflow_run_ids.len() - before_workflow;
        plan.counts.workflow_owned_task_runs += plan.task_run_ids.len() - before_tasks;
    }
    Ok(plan)
}

pub(super) async fn set_statement_timeout(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<(), HistoryError> {
    let timeout = postgres_millis_setting(job.options.batch_statement_timeout);
    let _rows = query_unnamed_in(
        tx,
        job.log,
        SET_TIMEOUT,
        "SELECT set_config('statement_timeout', $1::text, true)",
        &[ParameterType::Text],
        &[&timeout],
        deadline,
    )
    .await?;
    Ok(())
}

/// Locks the workflow run rows that exist, ascending id, skipping the rows
/// that another session holds. Returns the ids locked.
async fn lock_workflow_rows_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    ids: &[Uuid],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<HashSet<Uuid>, HistoryError> {
    if ids.is_empty() {
        return Ok(HashSet::new());
    }
    let workflow_runs = job.leaves.leaf(WORKFLOW_RUNS_TABLE)?;
    let sql = format!(
        "SELECT id FROM perennial.{workflow_runs} \
         WHERE id = ANY($1::uuid[]) AND retention_class_id = $2::smallint \
         ORDER BY id FOR UPDATE SKIP LOCKED"
    );
    let ids_value = ids.to_vec();
    let class = job.range.retention_class_id;
    let rows = query_unnamed_in(
        tx,
        job.log,
        LOCK_ROWS,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&ids_value, &class],
        deadline,
    )
    .await?;
    let mut locked = HashSet::with_capacity(rows.len());
    for row in &rows {
        locked.insert(unnamed_column::<Uuid>(row, LOCK_ROWS, "id")?);
    }
    Ok(locked)
}

/// Tries the workflow run advisory lock of each run, ascending key, and
/// waits for none. Returns the ids of the runs whose lock this transaction
/// holds.
async fn try_workflow_run_locks_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    ids: &[Uuid],
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<HashSet<Uuid>, HistoryError> {
    if ids.is_empty() {
        return Ok(HashSet::new());
    }
    let namespace = LOCK_NS_WORKFLOW_RUN;
    let ids_value = ids.to_vec();
    let rows = query_unnamed_in(
        tx,
        job.log,
        LOCK_KEYS,
        "WITH keyed AS ( \
             SELECT u.w AS wf_id, perennial.perennial_workflow_run_lock_key(u.w) AS k \
             FROM pg_catalog.unnest($2::uuid[]) AS u(w) \
         ), tried AS ( \
             SELECT s.k, pg_try_advisory_xact_lock($1::integer, s.k) AS got \
             FROM (SELECT DISTINCT k FROM keyed) s ORDER BY s.k \
         ) \
         SELECT keyed.wf_id, tried.got FROM keyed JOIN tried ON tried.k = keyed.k",
        &[ParameterType::Int4, ParameterType::UuidArray],
        &[&namespace, &ids_value],
        deadline,
    )
    .await?;
    let mut held = HashSet::with_capacity(rows.len());
    for row in &rows {
        if unnamed_column::<bool>(row, LOCK_KEYS, "got")? {
            held.insert(unnamed_column::<Uuid>(row, LOCK_KEYS, "wf_id")?);
        }
    }
    Ok(held)
}

/// Whether the range still has `purged_at` set and is open-pinned or closed.
pub(super) async fn range_is_purging_in(
    tx: &mut Transaction<'_>,
    job: RangeJob<'_>,
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<bool, HistoryError> {
    let rows = query_unnamed_in(
        tx,
        job.log,
        RANGE_PURGING,
        "SELECT EXISTS (SELECT 1 FROM perennial.perennial_partition_ranges \
                        WHERE range_id = $1::integer AND purged_at IS NOT NULL \
                          AND state IN (2, 5)) AS purging",
        &[ParameterType::Int4],
        &[&job.range.range_id],
        deadline,
    )
    .await?;
    let row = rows.first().ok_or_else(|| {
        ContractBreach::impossible(
            format!("the purge check of id range {}", job.range.range_id),
            "it answered no row",
        )
    })?;
    Ok(unnamed_column::<bool>(row, RANGE_PURGING, "purging")?)
}
