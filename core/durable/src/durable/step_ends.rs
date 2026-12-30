//! The ends that one transaction of a durable wake-up gives to open steps, as a
//! set: one statement writes the rows of all of them (more than one only for errors
//! above [`STATEMENT_VALUES_BYTES_MAXIMUM`]), and one statement for each
//! feed group writes the events of those that have one of their own
//! ([`step_change_has_own_event`]). Phase 1, `stop_steps` and the drain of an
//! ending write the ends of their steps here. A slice of a graph run writes the row of
//! each child step that ends here too.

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
use perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    first_row, query_leaf_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::args_merge::encode_plain_null_bytes;
use perennial_core_store::workflow_engine::step_events::{
    record_step_changes_in, step_change_has_own_event, StepEventScope, StepStateChange,
};
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

use crate::durable::frontier::get_col;

/// The most bytes of stored values that one statement of a wake-up sends, but for a
/// single larger value: one value of the default limit. The bytes of a statement must stay
/// below the 1 GiB that a message to the server holds, whatever number of values it has.
/// Engine tuning below that: a larger bound sends fewer statements and holds more values
/// in the memory of the worker. No result depends on it.
pub(super) const STATEMENT_VALUES_BYTES_MAXIMUM: usize = DEFAULT_STORED_VALUE_LIMIT_BYTES as usize;

/// The statement that writes the rows of a set of step ends.
pub(super) const END_STEP_ROWS: &str = "durable_end_step_rows";

/// The statement that ends a set of child steps with the outputs of their child runs.
/// It runs unnamed: few turns end a child step, so no connection holds it prepared.
pub(super) const END_CHILD_STEP_ROWS: &str = "durable_end_child_step_rows";

/// The leaves that the end of a step names: the leaf of the steps of the run, and the
/// leaf of the runs of its tree, which has the outputs of its child runs.
#[derive(Debug, Clone, Copy)]
pub struct StepEndLeaves<'a> {
    pub steps: &'a str,
    pub runs: &'a str,
}

/// What the end of a step writes as the value of the step row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepEndValue {
    /// Nothing: the end row of the task run of the step has the value, or the end has
    /// none (a cancelled step, a child that goes on).
    NotOnTheStepRow,
    /// The stored error of the step with the id of its code.
    Error {
        error_code_id: i32,
        envelope: Vec<u8>,
    },
    /// The output of this completed child run, which the statement copies inside the
    /// database. A run with no output gives the stored null.
    OutputOfChild(Uuid),
}

impl StepEndValue {
    /// The bytes of the value that go to the database with the end. Pure.
    fn sent_bytes(&self) -> usize {
        match self {
            Self::NotOnTheStepRow | Self::OutputOfChild(_) => 0,
            Self::Error { envelope, .. } => envelope.len(),
        }
    }
}

/// The end of one started step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepEnd {
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub task_run_id: Option<Uuid>,
    /// The state of the step after its end.
    pub state: DurableStepState,
    /// The place of the step among the ended steps of its run.
    pub ended_rank: i32,
    pub value: StepEndValue,
}

/// The update of the step rows of a set of ends in `steps_leaf`: an index probe of
/// the primary key for each end (a `LATERAL` subquery with `OFFSET 0`, which the
/// planner cannot flatten into a join with the whole leaf), then the update of
/// each started row by its row id. It answers the count of the updated rows.
pub(super) fn end_step_rows_sql(steps_leaf: &str) -> String {
    format!(
        "WITH ended AS ( \
             UPDATE perennial.{steps_leaf} AS s \
             SET state = e.state, ended_at = $3, ended_rank = e.ended_rank, \
                 outcome_error_code_id = e.error_code_id, envelope = e.envelope \
             FROM ( \
                 SELECT probe.row_id, u.state, u.ended_rank, u.error_code_id, u.envelope \
                 FROM unnest($4::int4[], $5::int2[], $6::int4[], $7::int4[], $8::bytea[]) \
                      AS u(step_seq, state, ended_rank, error_code_id, envelope) \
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

/// The update of the child steps of a set of completed child runs: the state, and the
/// output of the child from its row in the leaf of the runs, so that no output leaves the
/// database. It has the shape of [`end_step_rows_sql`]. It answers the count of the
/// updated rows and the first child run with no row. Pure.
pub(super) fn end_child_step_rows_sql(leaves: StepEndLeaves<'_>) -> String {
    let StepEndLeaves { steps, runs } = leaves;
    format!(
        "WITH child AS ( \
             SELECT u.step_seq, u.child_run_id, u.ended_rank, r.id, r.result_or_error \
             FROM unnest($4::int4[], $5::uuid[], $6::int4[]) \
                  AS u(step_seq, child_run_id, ended_rank) \
             LEFT JOIN LATERAL ( \
                 SELECT c.id, c.result_or_error FROM perennial.{runs} AS c \
                 WHERE c.id = u.child_run_id AND c.retention_class_id = $2 \
                 OFFSET 0 \
             ) AS r ON true \
         ), ended AS ( \
             UPDATE perennial.{steps} AS s \
             SET state = 4::smallint, ended_at = $3, ended_rank = e.ended_rank, \
                 envelope = e.envelope \
             FROM ( \
                 SELECT probe.row_id, child.ended_rank, \
                        coalesce(child.result_or_error, $7::bytea) AS envelope \
                 FROM child \
                 CROSS JOIN LATERAL ( \
                     SELECT r.ctid AS row_id \
                     FROM perennial.{steps} AS r \
                     WHERE r.workflow_run_id = $1 \
                       AND r.step_seq = child.step_seq \
                       AND r.retention_class_id = $2 \
                       AND r.state = 3 \
                     OFFSET 0 \
                 ) AS probe \
                 WHERE child.id IS NOT NULL \
             ) AS e \
             WHERE s.ctid = e.row_id \
             RETURNING 1 \
         ) \
         SELECT (SELECT count(*) FROM ended) AS ended, \
                (SELECT child_run_id FROM child WHERE id IS NULL \
                 ORDER BY step_seq LIMIT 1) AS child_without_row"
    )
}

/// Writes `ends` to the step rows in the leaf of the steps at the time `ended_at`, and then
/// the events of those steps that have one of their own, in the order of `ends`.
/// `scope` names the run and the wake-up that writes. The caller holds the row of
/// the run locked and lock X of the run.
///
/// Effects: updates step rows, with one statement for the ends that name the output of a
/// child run and one for the others (more only for errors above
/// [`STATEMENT_VALUES_BYTES_MAXIMUM`]), and inserts events with their feed groups; nothing
/// when `ends` is empty. It writes no counter of the run, starts no end hook and
/// does not commit.
///
/// Errors: a statement failed; [`BrokerError::ReadContract`] when a completed child run
/// has no row ([`ended_child_without_row`]) or when a step of `ends` has no started row.
/// The second is a defect of the caller, which read the step
/// as started under its claim: only the wake-up that holds the claim writes the
/// step rows of a run. The caller rolls the transaction back after an error.
pub(super) async fn write_step_ends_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: StepEndLeaves<'_>,
    scope: StepEventScope<'_>,
    ends: &[StepEnd],
    ended_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if ends.is_empty() {
        return Ok(());
    }
    let at = EndsOfRun {
        leaves,
        run: WorkflowRunLocation {
            workflow_run_id: scope.workflow_run_id,
            retention_class_id: scope.retention_class_id,
        },
        ended_at,
    };
    write_step_end_rows_in(tx, log, at, ends, deadline).await?;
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

/// The run whose steps end, its leaves and the time of the ends.
#[derive(Debug, Clone, Copy)]
pub(super) struct EndsOfRun<'a> {
    pub leaves: StepEndLeaves<'a>,
    pub run: WorkflowRunLocation,
    pub ended_at: DateTime<Utc>,
}

/// Writes the rows of `ends` and no event: the caller writes the events of these steps.
///
/// Errors: as [`write_step_ends_in`].
pub(super) async fn write_step_end_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    at: EndsOfRun<'_>,
    ends: &[StepEnd],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    write_child_step_rows_in(tx, log, &at, ends, deadline).await?;
    for batch in batches_of_statements(ends, |end| end.value.sent_bytes()) {
        write_step_rows_in(tx, log, &at, batch, deadline).await?;
    }
    Ok(())
}

/// The parts of `items` that one statement each sends, in their order: a part ends before
/// the item that takes it above [`STATEMENT_VALUES_BYTES_MAXIMUM`], so only a part of one
/// item is larger. `bytes` gives the bytes that an item sends. Pure.
pub(super) fn batches_of_statements<T>(
    items: &[T],
    bytes: impl Fn(&T) -> usize,
) -> impl Iterator<Item = &[T]> {
    let mut rest = items;
    std::iter::from_fn(move || {
        let mut sent = bytes(rest.first()?);
        let more = rest[1..].iter().take_while(|item| {
            sent = sent.saturating_add(bytes(item));
            sent <= STATEMENT_VALUES_BYTES_MAXIMUM
        });
        let (batch, after) = rest.split_at(1 + more.count());
        rest = after;
        Some(batch)
    })
}

/// Writes the rows of the `ends` that name the output of a child run. Runs no statement
/// when there is none.
///
/// Errors: as [`write_step_ends_in`].
async fn write_child_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    at: &EndsOfRun<'_>,
    ends: &[StepEnd],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut step_seqs: Vec<i32> = Vec::new();
    let mut children: Vec<Uuid> = Vec::new();
    let mut ranks: Vec<i32> = Vec::new();
    for end in ends {
        if let StepEndValue::OutputOfChild(child_run_id) = &end.value {
            step_seqs.push(end.step_seq);
            children.push(*child_run_id);
            ranks.push(end.ended_rank);
        }
    }
    if step_seqs.is_empty() {
        return Ok(());
    }
    let rows = query_unnamed_in(
        tx,
        log,
        END_CHILD_STEP_ROWS,
        &end_child_step_rows_sql(at.leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4Array,
            ParameterType::UuidArray,
            ParameterType::Int4Array,
            ParameterType::Bytea,
        ],
        &[
            &at.run.workflow_run_id,
            &at.run.retention_class_id,
            &at.ended_at,
            &step_seqs,
            &children,
            &ranks,
            &encode_plain_null_bytes(),
        ],
        deadline,
    )
    .await?;
    let row = the_row(first_row(rows), END_CHILD_STEP_ROWS)?;
    let without_row: Option<Uuid> = get_col(&row, END_CHILD_STEP_ROWS, "child_without_row")?;
    if let Some(child_run_id) = without_row {
        return Err(ended_child_without_row(at.run.workflow_run_id, child_run_id).into());
    }
    let ended = get_col(&row, END_CHILD_STEP_ROWS, "ended")?;
    all_steps_ended(at, &step_seqs, ended)
}

/// Writes the rows of the `ends` that name no output of a child run. Runs no statement
/// when there is none.
///
/// Errors: as [`write_step_ends_in`].
async fn write_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    at: &EndsOfRun<'_>,
    ends: &[StepEnd],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut step_seqs: Vec<i32> = Vec::with_capacity(ends.len());
    let mut states: Vec<i16> = Vec::with_capacity(ends.len());
    let mut ranks: Vec<i32> = Vec::with_capacity(ends.len());
    let mut code_ids: Vec<Option<i32>> = Vec::with_capacity(ends.len());
    let mut envelopes: Vec<Option<&[u8]>> = Vec::with_capacity(ends.len());
    for end in ends {
        let (code_id, envelope) = match &end.value {
            StepEndValue::OutputOfChild(_) => continue,
            StepEndValue::NotOnTheStepRow => (None, None),
            StepEndValue::Error {
                error_code_id,
                envelope,
            } => (Some(*error_code_id), Some(envelope.as_slice())),
        };
        step_seqs.push(end.step_seq);
        states.push(end.state.to_db_code());
        ranks.push(end.ended_rank);
        code_ids.push(code_id);
        envelopes.push(envelope);
    }
    if step_seqs.is_empty() {
        return Ok(());
    }
    let rows = query_leaf_in(
        tx,
        log,
        END_STEP_ROWS,
        &end_step_rows_sql(at.leaves.steps),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4Array,
            ParameterType::Int2Array,
            ParameterType::Int4Array,
            ParameterType::Int4Array,
            ParameterType::ByteaArray,
        ],
        &[
            &at.run.workflow_run_id,
            &at.run.retention_class_id,
            &at.ended_at,
            &step_seqs,
            &states,
            &ranks,
            &code_ids,
            &envelopes,
        ],
        deadline,
    )
    .await?;
    let row = the_row(first_row(rows), END_STEP_ROWS)?;
    all_steps_ended(at, &step_seqs, get_col(&row, END_STEP_ROWS, "ended")?)
}

/// Checks that the statement ended each step of `step_seqs`: `ended` is its count.
///
/// Errors: [`BrokerError::ReadContract`] for another count.
fn all_steps_ended(at: &EndsOfRun<'_>, step_seqs: &[i32], ended: i64) -> Result<(), BrokerError> {
    if usize::try_from(ended).ok() == Some(step_seqs.len()) {
        return Ok(());
    }
    Err(ContractBreach::impossible(
        format!(
            "the end of the steps {step_seqs:?} of durable run {}",
            at.run.workflow_run_id
        ),
        format!(
            "it found {ended} started step rows for {} steps",
            step_seqs.len()
        ),
    )
    .into())
}

/// The defect of a child step whose ended child has no row: the end of a child
/// writes the parent's inbox item in its own transaction, and the child's row is in
/// the tree's range, which cannot close while the parent runs. Pure.
pub(super) fn ended_child_without_row(parent_run_id: Uuid, child_run_id: Uuid) -> ContractBreach {
    let child =
        format!("the child run {child_run_id} of durable run {parent_run_id}, which has ended,");
    ContractBreach::row_missing(child, "perennial_workflow_runs")
}

/// The one row of the statement `statement`.
///
/// Errors: no row.
fn the_row(row: Option<Row>, statement: &'static str) -> Result<Row, BrokerError> {
    row.ok_or_else(|| BrokerError::from(RowDecodeError::NoRow { statement }))
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    const MIB: usize = 1 << 20;
    /// The bytes that one message to the server holds.
    const MESSAGE_BYTES_MAXIMUM: usize = 1 << 30;

    /// The bytes of each statement that sends values of `sizes` bytes.
    fn statements_of(sizes: &[usize]) -> Vec<usize> {
        batches_of_statements(sizes, |size| *size)
            .map(|batch| batch.iter().sum())
            .collect()
    }

    /// 64 errors of 17 MiB are 1,088 MiB: one statement cannot send them.
    #[test]
    fn values_above_one_message_go_out_in_more_than_one_statement() {
        let errors = [17 * MIB; 64];
        assert!(errors.iter().sum::<usize>() > MESSAGE_BYTES_MAXIMUM);
        assert_eq!(statements_of(&errors), [17 * MIB; 64]);
    }

    #[test]
    fn a_statement_holds_the_values_up_to_its_maximum_and_a_larger_value_goes_alone() {
        assert_eq!(statements_of(&[]), Vec::<usize>::new());
        assert_eq!(statements_of(&[0; 300]), [0]);
        assert_eq!(statements_of(&[16 * MIB; 3]), [32 * MIB, 16 * MIB]);
        assert_eq!(
            statements_of(&[MIB, 255 * MIB, 0, MIB]),
            [MIB, 255 * MIB, MIB]
        );
    }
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
        &[
            BatchStatement { name: END_STEP_ROWS, sql: &end_step_rows_sql("linear_steps"), members: &["u", "e"] },
            BatchStatement {
                name: END_CHILD_STEP_ROWS,
                sql: &end_child_step_rows_sql(StepEndLeaves { steps: "linear_steps", runs: "perennial_workflow_runs" }),
                members: &["u", "child", "e"],
            },
        ],
    )
    .await;
    }
}
