//! The statements that read the trees of a workflow-family range: the page
//! of ended roots, the members of a tree, and the eligibility check.
//!
//! The eligibility check is one statement over a list of root ids. It runs
//! twice: without locks to choose the trees of a batch (so the purge never
//! locks an open tree), and again after the locks, in a snapshot taken after
//! them, which is the one that decides. A tree is eligible when:
//! - every workflow run of the tree ended, at or before the cutoff (the
//!   retention period before now);
//! - every task run that those workflow runs own has an end row at or before
//!   the cutoff;
//! - no wake-up queue entry names a workflow run of the tree, and no attempt
//!   queue entry names a task run of it (an ended child keeps its wake-up
//!   entry until its parent is told);
//! - no inbox item, open wait, ready step, wait answer or quarantine row
//!   names a workflow run of the tree;
//! - no run limit place or waiter names a run of the tree, no change waiter
//!   or change notice names a run of the tree as its target, and no change
//!   waiter of a run of the tree remains;
//! - no idempotency key of a workflow run of the tree is open.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::core::history::errors::HistoryError;
use crate::core::history::names::WORKFLOW_RUNS_TABLE;
use crate::core::history::purge::leaf_sql::{TASK_RUNS, TASK_RUN_ENDS};
use crate::core::history::purge::range::RangeLeaves;

/// Where a page of roots starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PageCursor {
    /// The first page: before every root.
    Start,
    /// The page after the root with this end time and id.
    After { ended_at: DateTime<Utc>, id: Uuid },
}

/// The page statement of ended roots past the cutoff, oldest first. `$1`:
/// the retention period in days; `$2`: the page size; with a cursor: `$3`
/// the end time and `$4` the id of the last root of the page before. Pure.
///
/// Errors: the range has no workflow runs leaf (a defect of the caller).
pub(super) fn root_page_statement(
    leaves: &RangeLeaves,
    cursor: PageCursor,
) -> Result<String, HistoryError> {
    let workflow_runs = leaves.leaf(WORKFLOW_RUNS_TABLE)?;
    let after = match cursor {
        PageCursor::Start => "",
        PageCursor::After { .. } => " AND (ended_at, id) > ($3::timestamptz, $4::uuid)",
    };
    Ok(format!(
        "SELECT id, ended_at FROM horsies.{workflow_runs} \
         WHERE depth = 0 AND ended_at IS NOT NULL \
           AND ended_at <= horsies.horsies_now() - make_interval(days => $1::integer){after} \
         ORDER BY ended_at, id LIMIT $2::bigint"
    ))
}

/// The members of the trees of the roots in `$1`, with the retention class
/// in `$2`: one row per workflow run (`kind = 1`, with its depth) and per
/// task run (`kind = 2`, with its owner). Pure.
///
/// Errors: the range has no workflow runs or task runs leaf (a defect of the
/// caller).
pub(super) fn members_statement(leaves: &RangeLeaves) -> Result<String, HistoryError> {
    let workflow_runs = leaves.leaf(WORKFLOW_RUNS_TABLE)?;
    let task_runs = leaves.leaf(TASK_RUNS)?;
    Ok(format!(
        "WITH cand AS (SELECT DISTINCT u.root_id FROM unnest($1::uuid[]) AS u(root_id)), \
         tree AS ( \
             SELECT c.root_id, w.id AS wf_id, w.depth \
             FROM cand c JOIN horsies.{workflow_runs} w \
               ON w.id = c.root_id AND w.retention_class_id = $2::smallint AND w.depth = 0 \
             UNION ALL \
             SELECT c.root_id, w.id, w.depth \
             FROM cand c JOIN horsies.{workflow_runs} w \
               ON w.root_workflow_run_id = c.root_id AND w.depth > 0 \
              AND w.retention_class_id = $2::smallint \
         ) \
         SELECT t.root_id, 1::smallint AS kind, t.wf_id AS id, t.depth, t.wf_id AS owner_id FROM tree t \
         UNION ALL \
         SELECT t.root_id, 2::smallint, tr.id, 0::smallint, t.wf_id \
         FROM tree t JOIN horsies.{task_runs} tr \
           ON tr.workflow_run_id = t.wf_id AND tr.retention_class_id = $2::smallint \
         ORDER BY root_id, kind, id"
    ))
}

/// The eligibility statement: the ids among the roots in `$1` (class `$2`,
/// period in days `$3`) whose whole tree passes every check of the module
/// text. Pure.
///
/// Errors: the range has no workflow runs, task runs or task run ends leaf
/// (a defect of the caller).
pub(super) fn eligible_roots_statement(leaves: &RangeLeaves) -> Result<String, HistoryError> {
    let workflow_runs = leaves.leaf(WORKFLOW_RUNS_TABLE)?;
    let task_runs = leaves.leaf(TASK_RUNS)?;
    let ends = leaves.leaf(TASK_RUN_ENDS)?;
    Ok(format!(
        "WITH cand AS (SELECT DISTINCT u.root_id FROM unnest($1::uuid[]) AS u(root_id)), \
         cutoff AS (SELECT horsies.horsies_now() - make_interval(days => $3::integer) AS at), \
         tree AS ( \
             SELECT c.root_id, w.id AS wf_id, w.ended_at, w.key_digest \
             FROM cand c JOIN horsies.{workflow_runs} w \
               ON w.id = c.root_id AND w.retention_class_id = $2::smallint AND w.depth = 0 \
             UNION ALL \
             SELECT c.root_id, w.id, w.ended_at, w.key_digest \
             FROM cand c JOIN horsies.{workflow_runs} w \
               ON w.root_workflow_run_id = c.root_id AND w.depth > 0 \
              AND w.retention_class_id = $2::smallint \
         ), \
         task AS ( \
             SELECT t.root_id, tr.id AS task_id \
             FROM tree t JOIN horsies.{task_runs} tr \
               ON tr.workflow_run_id = t.wf_id AND tr.retention_class_id = $2::smallint \
         ), \
         subject AS ( \
             SELECT root_id, wf_id AS subject_id FROM tree \
             UNION ALL SELECT root_id, task_id FROM task \
         ), \
         bad AS ( \
             SELECT t.root_id FROM tree t, cutoff WHERE t.ended_at IS NULL OR t.ended_at > cutoff.at \
             UNION SELECT t.root_id FROM task t \
                   LEFT JOIN horsies.{ends} e \
                     ON e.task_run_id = t.task_id AND e.retention_class_id = $2::smallint, cutoff \
                   WHERE e.task_run_id IS NULL OR e.ended_at > cutoff.at \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_wake_up_queue q ON q.workflow_run_id = t.wf_id \
             UNION SELECT t.root_id FROM task t \
                   JOIN horsies.horsies_attempt_queue q ON q.task_run_id = t.task_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_workflow_run_inbox x ON x.workflow_run_id = t.wf_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_workflow_run_open_waits x ON x.workflow_run_id = t.wf_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_workflow_run_ready_steps x ON x.workflow_run_id = t.wf_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_workflow_run_wait_answers x ON x.workflow_run_id = t.wf_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_workflow_run_quarantines x ON x.workflow_run_id = t.wf_id \
             UNION SELECT s.root_id FROM subject s \
                   JOIN horsies.horsies_run_limit_places x ON x.holder_id = s.subject_id \
             UNION SELECT s.root_id FROM subject s \
                   JOIN horsies.horsies_run_limit_waiters x ON x.subject_id = s.subject_id \
             UNION SELECT s.root_id FROM subject s \
                   JOIN horsies.horsies_run_change_waiters x ON x.target_id = s.subject_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_run_change_waiters x ON x.waiter_run_id = t.wf_id \
             UNION SELECT s.root_id FROM subject s \
                   JOIN horsies.horsies_run_change_notices x ON x.target_id = s.subject_id \
             UNION SELECT t.root_id FROM tree t \
                   JOIN horsies.horsies_idempotency_keys k \
                     ON k.key_digest = t.key_digest AND k.subject_id = t.wf_id AND k.state = 1 \
         ) \
         SELECT c.root_id FROM cand c \
         WHERE EXISTS (SELECT 1 FROM tree t WHERE t.root_id = c.root_id AND t.wf_id = c.root_id) \
           AND NOT EXISTS (SELECT 1 FROM bad b WHERE b.root_id = c.root_id) \
         ORDER BY c.root_id"
    ))
}
