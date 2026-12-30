//! The sweep of the graph shapes that no workflow run names.
//!
//! The runs of one graph share one shape row, and the retention deletes runs and
//! never shapes. A shape goes when the last run that names it is gone.
//!
//! A build holds the lock of its shape in shared mode from the time that it finds
//! or writes the shape until the commit that writes the shape into its run
//! ([`super::graph_runtime::persist_and_lock_graph_shape_in`]). The sweep takes the
//! lock in exclusive mode without a wait, and looks for runs again after it: every
//! build that held the lock has committed then, and a build that comes later finds
//! that the shape is gone and writes a new one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{
    checkout_reserved, column, execute_in, query_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::{FRONTIER_TARGETS_MAXIMUM, LOCK_NS_SHAPE};

/// The most shapes that one transaction of the sweep looks at, and so the most
/// locks that it takes: as many as one frontier transaction.
pub(crate) const SHAPES_PER_TRANSACTION: usize = FRONTIER_TARGETS_MAXIMUM;

// The next shapes after an id, each with whether the sweep can delete it: no run
// names it, and the exclusive lock is free. `CASE` keeps the lock for the shapes
// that no run names.
static LOCK_UNUSED_SHAPES: TypedStatement = TypedStatement::new(
    "graph_shape_sweep_lock_unused",
    "WITH page AS ( \
         SELECT s.shape_id \
         FROM perennial.perennial_graph_shapes s \
         WHERE s.shape_id > $2 \
         ORDER BY s.shape_id \
         LIMIT $3 \
     ) \
     SELECT p.shape_id, \
            CASE WHEN EXISTS ( \
                     SELECT 1 FROM perennial.perennial_workflow_runs r \
                     WHERE r.shape_id = p.shape_id \
                 ) THEN false \
                 ELSE pg_try_advisory_xact_lock($1, p.shape_id) \
            END AS unused \
     FROM page p \
     ORDER BY p.shape_id",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static DELETE_UNUSED_SHAPES: TypedStatement = TypedStatement::new(
    "graph_shape_sweep_delete_unused",
    "DELETE FROM perennial.perennial_graph_shapes s \
     WHERE s.shape_id = ANY($1::int4[]) \
       AND NOT EXISTS ( \
           SELECT 1 FROM perennial.perennial_workflow_runs r \
           WHERE r.shape_id = s.shape_id \
       )",
    &[ParameterType::Int4Array],
);

/// The shape after which the next sweep goes on. A sweep looks at a bounded
/// number of shapes, and starts again at the first one after the last one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GraphShapeSweepPosition {
    after_shape_id: i32,
}

/// What one transaction of the sweep did.
struct SweptPage {
    deleted: u64,
    /// The last shape of the page; `None` when it was the last page.
    last_of_full_page: Option<i32>,
}

/// Deletes the unused ones of the next `shapes` graph shapes from `position` on,
/// at most [`SHAPES_PER_TRANSACTION`] in one transaction, and moves `position`.
/// It stops at the last shape of the table. Returns the count of deleted shapes.
///
/// Errors: a failed statement; the transactions before it stay committed, and the
/// next sweep starts at the page that failed.
pub(crate) async fn sweep_graph_shapes(
    pool: &CorePool,
    log: StatementLog,
    position: &mut GraphShapeSweepPosition,
    shapes: usize,
) -> Result<u64, BrokerError> {
    let mut deleted = 0_u64;
    for _page in 0..shapes.div_ceil(SHAPES_PER_TRANSACTION).max(1) {
        let page = sweep_page(pool, log, *position).await?;
        deleted = deleted.saturating_add(page.deleted);
        match page.last_of_full_page {
            Some(after_shape_id) => *position = GraphShapeSweepPosition { after_shape_id },
            None => {
                *position = GraphShapeSweepPosition::default();
                break;
            }
        }
    }
    Ok(deleted)
}

/// Sweeps one page in a transaction of its own.
async fn sweep_page(
    pool: &CorePool,
    log: StatementLog,
    position: GraphShapeSweepPosition,
) -> Result<SweptPage, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut connection = checkout_reserved(pool, &LOCK_UNUSED_SHAPES, deadline).await?;
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await?;
    match sweep_page_in(&mut tx, log, position, deadline).await {
        Ok(page) => {
            tx.commit(deadline).await?;
            Ok(page)
        }
        Err(error) => {
            let _ = roll_back(tx, deadline).await;
            Err(error)
        }
    }
}

/// Locks and deletes the unused shapes of one page. The delete is a statement of
/// its own, so it sees the runs that were committed before the locks.
async fn sweep_page_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    position: GraphShapeSweepPosition,
    deadline: WorkDeadline,
) -> Result<SweptPage, BrokerError> {
    let limit = i64::try_from(SHAPES_PER_TRANSACTION).unwrap_or(i64::MAX);
    let page = LOCK_UNUSED_SHAPES
        .bind()
        .value(&LOCK_NS_SHAPE)
        .value(&position.after_shape_id)
        .value(&limit)
        .finish();
    let rows = query_in(tx, log, &page, deadline).await?;
    let mut unused: Vec<i32> = Vec::new();
    let mut last: Option<i32> = None;
    for row in &rows {
        let shape_id: i32 = column(row, &LOCK_UNUSED_SHAPES, "shape_id")?;
        let is_unused: bool = column(row, &LOCK_UNUSED_SHAPES, "unused")?;
        last = Some(shape_id);
        if is_unused {
            unused.push(shape_id);
        }
    }
    let deleted = match unused.is_empty() {
        true => 0,
        false => {
            let delete = DELETE_UNUSED_SHAPES.bind().value(&unused).finish();
            execute_in(tx, log, &delete, deadline).await?
        }
    };
    Ok(SweptPage {
        deleted,
        last_of_full_page: last.filter(|_| rows.len() == SHAPES_PER_TRANSACTION),
    })
}
