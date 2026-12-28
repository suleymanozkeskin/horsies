//! The seal of a range before its first delete.
//!
//! A range that live work pins moves from open (`state = 1`) to pinned
//! (`state = 5`) with `purged_at` set, in one short transaction under the
//! tried id range lock, before any row of it is deleted. Every record of the
//! range that is absent afterwards is then explained by retention
//! (`purged_at IS NOT NULL`), and no external creator is admitted into it. A
//! closed range whose own drop is far away is marked the same way
//! (`purged_at`). `purged_at` is never cleared.
//!
//! A range with no live work at the seal is closed (`state = 2`) instead: the
//! close pass would have closed it, and nothing is purged.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{first_row, query_unnamed_in, StatementLog};
use crate::broker::registries::RetentionFamily;
use crate::core::history::errors::HistoryError;
use crate::core::history::names::WORKFLOW_RUNS_TABLE;
use crate::core::history::outcomes::RangeState;
use crate::core::history::partitions::catalog::{checkout_maintenance, unnamed_column};
use crate::core::history::partitions::retirement::try_id_range_lock_in;
use crate::core::history::periods::sql_days;
use crate::core::history::purge::range::{PurgeRange, RangeLeaves};
use crate::core::history::purge::report::SealOutcome;
use crate::db::{CorePool, IsolationLevel, ParameterType};

const SEAL_STATEMENT_NAME: &str = "purge_seal_range";

/// What the seal step did to a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SealStep {
    /// The range is ready for deletes.
    Ready(SealOutcome),
    /// Live work was absent: the seal closed the range.
    Closed,
    /// The id range lock is held by another session.
    LockHeldByAnotherSession,
    /// The range left the states that a seal handles.
    NoLongerEligible,
}

/// The seal statement of a range of `family`. `$1`: the range id. The
/// probes of live work are the probes of the close; a task class has no
/// wake-up queue and no workflow runs, so it probes attempts only. Pure.
fn seal_statement(family: RetentionFamily, leaves: &RangeLeaves) -> Result<String, HistoryError> {
    let (wake_ups, open_runs) = match family {
        RetentionFamily::Task => ("false".to_owned(), "false".to_owned()),
        RetentionFamily::Workflow => {
            let workflow_runs = leaves.leaf(WORKFLOW_RUNS_TABLE)?;
            (
                "EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q \
                         WHERE q.workflow_run_id >= r.lower_id AND q.workflow_run_id < r.upper_id \
                           AND q.retention_class_id = r.retention_class_id)"
                    .to_owned(),
                format!(
                    "EXISTS (SELECT 1 FROM perennial.{workflow_runs} w WHERE w.ended_at IS NULL)"
                ),
            )
        }
    };
    let class_period = sql_days!("c.period_days");
    let range_period = sql_days!("r.period_days");
    let leaf_width = sql_days!("r.leaf_days");
    Ok(format!(
        "WITH r AS ( \
             SELECT p.range_id, p.retention_class_id, p.lower_id, p.upper_id, p.state, \
                    p.closed_at, p.purged_at, c.period_days, c.leaf_days \
             FROM perennial.perennial_partition_ranges p \
             JOIN perennial.perennial_retention_classes c ON c.retention_class_id = p.retention_class_id \
             WHERE p.range_id = $1::integer AND c.kind = 1 AND p.state IN (1, 2) \
               AND perennial.perennial_now() >= perennial.perennial_uuid_time(p.upper_id) \
                                            + {class_period} \
         ), live AS ( \
             SELECT r.range_id, \
                    (EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue q \
                             WHERE q.task_run_id >= r.lower_id AND q.task_run_id < r.upper_id \
                               AND q.retention_class_id = r.retention_class_id) \
                     OR {wake_ups} OR {open_runs}) AS has_live \
             FROM r \
         ) \
         UPDATE perennial.perennial_partition_ranges p \
         SET state = CASE WHEN r.state = 1 AND NOT live.has_live THEN 2 \
                          WHEN r.state = 1 THEN 5 ELSE p.state END, \
             closed_at = CASE WHEN r.state = 1 AND NOT live.has_live \
                              THEN perennial.perennial_clock_timestamp() ELSE p.closed_at END, \
             purged_at = CASE WHEN r.state = 1 AND live.has_live THEN perennial.perennial_clock_timestamp() \
                              WHEN r.state = 2 AND r.purged_at IS NULL THEN perennial.perennial_clock_timestamp() \
                              ELSE p.purged_at END \
         FROM r JOIN live ON live.range_id = r.range_id \
         WHERE p.range_id = r.range_id \
           AND (r.state = 1 \
                OR (r.state = 2 AND r.purged_at IS NULL \
                    AND r.closed_at + {range_period} \
                        > perennial.perennial_now() + {leaf_width})) \
         RETURNING p.state AS state, p.purged_at AS purged_at"
    ))
}

/// The step that a range needs before its first delete.
///
/// - A pinned range, and a closed range with `purged_at`, need none.
/// - An open range, and a closed range with no `purged_at`, run the seal
///   transaction under the tried id range lock.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the transaction
/// rolled back, so the range is unchanged. A range row outside the states of
/// the candidate read ([`HistoryError::ReadContract`]).
pub(super) async fn seal_range(
    pool: &CorePool,
    log: StatementLog,
    range: &PurgeRange,
    leaves: &RangeLeaves,
) -> Result<SealStep, HistoryError> {
    match range.state {
        RangeState::Pinned { .. }
        | RangeState::Closed {
            purged_at: Some(_), ..
        } => {
            return Ok(SealStep::Ready(SealOutcome::AlreadyPurging));
        }
        RangeState::Open
        | RangeState::Closed {
            purged_at: None, ..
        } => {}
        RangeState::Detaching { .. } | RangeState::Dropped { .. } => {
            return Err(ContractBreach::impossible(
                format!("id range {}", range.range_id),
                "a purge got it, and it is detaching or dropped",
            )
            .into());
        }
    }

    let sql = seal_statement(range.family, leaves)?;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, SEAL_STATEMENT_NAME, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    if !try_id_range_lock_in(&mut tx, log, range.range_id, deadline).await? {
        let _rolled = tx.rollback(deadline).await;
        return Ok(SealStep::LockHeldByAnotherSession);
    }
    let rows = match query_unnamed_in(
        &mut tx,
        log,
        SEAL_STATEMENT_NAME,
        &sql,
        &[ParameterType::Int4],
        &[&range.range_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) => {
            let _rolled = tx.rollback(deadline).await;
            return Err(HistoryError::Statement(failure));
        }
    };
    tx.commit(deadline).await?;

    let Some(row) = first_row(rows) else {
        return Ok(SealStep::NoLongerEligible);
    };
    let state: i16 = unnamed_column(&row, SEAL_STATEMENT_NAME, "state")?;
    let purged_at: Option<DateTime<Utc>> = unnamed_column(&row, SEAL_STATEMENT_NAME, "purged_at")?;
    match (state, purged_at.is_some()) {
        (5, true) => Ok(SealStep::Ready(SealOutcome::SealedPinned)),
        (2, true) => Ok(SealStep::Ready(SealOutcome::MarkedClosedRange)),
        (2, false) => Ok(SealStep::Closed),
        (state, _) => Err(ContractBreach::impossible(
            format!("the seal of id range {}", range.range_id),
            format!("it left the state {state} with purged_at {purged_at:?}"),
        )
        .into()),
    }
}
