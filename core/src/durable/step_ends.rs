//! The ends that one transaction of a durable wake-up gives to open steps, as a
//! set: one statement writes the rows of all of them, and one statement for each
//! feed group writes the events of those that have one of their own
//! ([`step_change_has_own_event`]). Phase 1, `stop_steps` and the drain of an
//! ending write the ends of their steps here.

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

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{first_row, query_leaf_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::step_events::{
    record_step_changes_in, step_change_has_own_event, StepEventScope, StepStateChange,
};
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

/// The statement that writes the rows of a set of step ends.
pub(super) const END_STEP_ROWS: &str = "durable_end_step_rows";

/// The end of one started step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StepEnd {
    pub(super) step_seq: i32,
    pub(super) kind: DurableStepKind,
    pub(super) task_run_id: Option<Uuid>,
    /// The state of the step after its end.
    pub(super) state: DurableStepState,
    /// The place of the step among the ended steps of its run.
    pub(super) ended_rank: i32,
}

/// The update of the step rows of a set of ends in `steps_leaf`: an index probe of
/// the primary key for each end (a `LATERAL` subquery with `OFFSET 0`, which the
/// planner cannot flatten into a join with the whole leaf), then the update of
/// each started row by its row id. It answers the count of the updated rows.
pub(super) fn end_step_rows_sql(steps_leaf: &str) -> String {
    format!(
        "WITH ended AS ( \
             UPDATE perennial.{steps_leaf} AS s \
             SET state = e.state, ended_at = $3, ended_rank = e.ended_rank \
             FROM ( \
                 SELECT probe.row_id, u.state, u.ended_rank \
                 FROM unnest($4::int4[], $5::int2[], $6::int4[]) \
                      AS u(step_seq, state, ended_rank) \
                 CROSS JOIN LATERAL ( \
                     SELECT r.ctid AS row_id \
                     FROM perennial.{steps_leaf} AS r \
                     WHERE r.workflow_run_id = $1 \
                       AND r.step_seq = u.step_seq \
                       AND r.retention_class_id = $2 \
                       AND r.state = 3 \
                     OFFSET 0 \
                 ) AS probe \
             ) AS e \
             WHERE s.ctid = e.row_id \
             RETURNING 1 \
         ) \
         SELECT count(*) AS ended FROM ended"
    )
}

/// Writes `ends` to the step rows in `steps_leaf` at the time `ended_at`, and then
/// the events of those steps that have one of their own, in the order of `ends`.
/// `scope` names the run and the wake-up that writes. The caller holds the row of
/// the run locked and lock X of the run.
///
/// Effects: updates step rows and inserts events with their feed groups; nothing
/// when `ends` is empty. It writes no counter of the run, starts no end hook and
/// does not commit.
///
/// Errors: a statement failed; [`BrokerError::ReadContract`] when a step of
/// `ends` has no started row. That is a defect of the caller, which read the step
/// as started under its claim: only the wake-up that holds the claim writes the
/// step rows of a run. The caller rolls the transaction back after an error.
pub(super) async fn write_step_ends_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    scope: StepEventScope<'_>,
    ends: &[StepEnd],
    ended_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if ends.is_empty() {
        return Ok(());
    }
    let step_seqs: Vec<i32> = ends.iter().map(|end| end.step_seq).collect();
    let states: Vec<i16> = ends.iter().map(|end| end.state.to_db_code()).collect();
    let ranks: Vec<i32> = ends.iter().map(|end| end.ended_rank).collect();
    let rows = query_leaf_in(
        tx,
        log,
        END_STEP_ROWS,
        &end_step_rows_sql(steps_leaf),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4Array,
            ParameterType::Int2Array,
            ParameterType::Int4Array,
        ],
        &[
            &scope.workflow_run_id,
            &scope.retention_class_id,
            &ended_at,
            &step_seqs,
            &states,
            &ranks,
        ],
        deadline,
    )
    .await?;
    let ended = ended_count(first_row(rows))?;
    if usize::try_from(ended).ok() != Some(ends.len()) {
        return Err(ContractBreach::impossible(
            format!(
                "the end of the steps {step_seqs:?} of durable run {}",
                scope.workflow_run_id
            ),
            format!(
                "it found {ended} started step rows for {} steps",
                ends.len()
            ),
        )
        .into());
    }
    let changes: Vec<StepStateChange> = ends
        .iter()
        .filter(|end| step_change_has_own_event(end.kind, end.task_run_id, end.state))
        .map(|end| StepStateChange {
            step_seq: end.step_seq,
            step_kind: end.kind.to_db_code(),
            state_after: end.state.to_db_code(),
        })
        .collect();
    record_step_changes_in(tx, log, scope, &changes, ended_at, deadline).await
}

/// The count column of the one row of the update.
///
/// Errors: no row, or a count that does not decode.
fn ended_count(row: Option<Row>) -> Result<i64, BrokerError> {
    let row = row.ok_or(RowDecodeError::NoRow {
        statement: END_STEP_ROWS,
    })?;
    row.try_get("ended").map_err(|cause| {
        BrokerError::from(RowDecodeError::Column {
            statement: END_STEP_ROWS,
            column: "ended",
            cause,
        })
    })
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use perennial_core_store::test_support::queue_plans::{
        assert_linear_in_the_batch, BatchStatement,
    };

    #[tokio::test]
    async fn the_update_of_the_ended_steps_is_linear() {
        assert_linear_in_the_batch(
        "CREATE TABLE perennial.linear_steps PARTITION OF perennial.perennial_workflow_run_steps DEFAULT",
        &["linear_steps"],
        &[BatchStatement { name: END_STEP_ROWS, sql: &end_step_rows_sql("linear_steps"), members: &["u", "e"] }],
    )
    .await;
    }
}
