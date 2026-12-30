//! The values of the ended steps of the active segment, which the replay of a body reads.
//!
//! The value of a step is on its step row or on the end row of its task run
//! ([`perennial_core_store::broker::step_value_home`]). The run is live, so its id range is
//! not dropped, and two statements read the two homes. The end rows are read by the list of
//! the task runs of the steps: the id range of the tree also holds the task runs of its other
//! runs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use uuid::Uuid;

use super::{get_col, outcome_signal_of, LeafNames};
use crate::durable::replay::{RecordedStepRow, RecordedStepValue, RecordedValue};
use crate::durable::DurableStepState;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{query_leaf_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::{
    HeldStepValue, StepValueHome, StepValueRead, END_ROW_VALUE_COLUMNS, STEP_ROW_VALUE_COLUMNS,
};
use perennial_core_store::broker::workflow_reads::{WorkflowRunLocation, WorkflowStepKind};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;

const VALUES_ON_STEP_ROWS: &str = "durable_load_segment_values_on_step_rows";
const VALUES_ON_END_ROWS: &str = "durable_load_segment_values_on_end_rows";

/// The steps of the active segment whose values a turn reads.
pub(super) struct StepsToReadValuesOf<'a> {
    pub run: WorkflowRunLocation,
    /// The values of the steps up to this one are known already.
    pub after_seq: i32,
    /// The steps of the segment as this turn read them.
    pub steps: &'a [RecordedStepRow],
}

/// Reads the values of the steps of `segment`, in the order of the steps. An ended step
/// without a value here has none: the replay says whether that breaks its record.
/// [`LeafAnswer::LeafGone`]: a leaf of the run is gone, never an empty list.
///
/// Errors: a statement failed, or a row holds what the engine never writes.
pub(super) async fn load_segment_values_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    segment: &StepsToReadValuesOf<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Vec<RecordedStepValue>>, BrokerError> {
    let on_step_rows = values_on_step_rows_in(tx, log, leaves, segment, deadline).await?;
    let LeafAnswer::Answered(mut values) = on_step_rows else {
        return Ok(LeafAnswer::LeafGone);
    };
    let work = ended_work_of(segment);
    if !work.is_empty() {
        let on_end_rows = values_on_end_rows_in(tx, log, leaves, segment, &work, deadline).await?;
        let LeafAnswer::Answered(of_the_work) = on_end_rows else {
            return Ok(LeafAnswer::LeafGone);
        };
        values.extend(of_the_work);
        values.sort_unstable_by_key(|recorded| recorded.step_seq);
    }
    Ok(LeafAnswer::Answered(values))
}

/// The task runs whose end rows hold the values of the steps of `segment` that succeeded or
/// failed, each with its step. Pure.
fn ended_work_of(segment: &StepsToReadValuesOf<'_>) -> HashMap<Uuid, i32> {
    segment
        .steps
        .iter()
        .filter(|step| step.step_seq > segment.after_seq)
        .filter(|step| {
            matches!(
                step.state,
                DurableStepState::Succeeded | DurableStepState::Failed
            )
        })
        .filter_map(|step| {
            let kind = WorkflowStepKind::from_db_code(step.kind.to_db_code())?;
            match StepValueHome::of(kind, step.task_run_id) {
                StepValueHome::OnTheEndRow { task_run_id } => Some((task_run_id, step.step_seq)),
                StepValueHome::OnTheStepRow => None,
            }
        })
        .collect()
}

async fn values_on_step_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    segment: &StepsToReadValuesOf<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Vec<RecordedStepValue>>, BrokerError> {
    let sql = format!(
        "SELECT s.step_seq, {STEP_ROW_VALUE_COLUMNS}, s.outcome_signal_seq AS signal_seq, \
                n.name AS signal_name, g.payload, g.match_key_text, g.match_key_digest, \
                g.arrived_at, g.dedup_digest \
         FROM perennial.{steps_leaf} s \
         LEFT JOIN perennial.perennial_error_codes vc \
           ON vc.error_code_id = s.outcome_error_code_id \
         LEFT JOIN perennial.{signals_leaf} g \
           ON g.workflow_run_id = s.workflow_run_id AND g.signal_seq = s.outcome_signal_seq \
          AND g.retention_class_id = s.retention_class_id \
         LEFT JOIN perennial.perennial_signal_names n ON n.signal_name_id = g.signal_name_id \
         WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 AND s.step_seq > $3 \
           AND (s.envelope IS NOT NULL OR s.outcome_signal_seq IS NOT NULL) \
         ORDER BY s.step_seq",
        steps_leaf = leaves.steps_leaf,
        signals_leaf = leaves.signals_leaf,
    );
    let read = query_leaf_in(
        tx,
        log,
        VALUES_ON_STEP_ROWS,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &segment.run.workflow_run_id,
            &segment.run.retention_class_id,
            &segment.after_seq,
        ],
        deadline,
    )
    .await;
    let rows = match read {
        Ok(rows) => rows,
        // The leaf of the steps or of the signals is gone.
        Err(failure) if is_undefined_table(&failure) => return Ok(LeafAnswer::LeafGone),
        Err(failure) => return Err(failure.into()),
    };
    let mut values = Vec::with_capacity(rows.len());
    for row in &rows {
        let step_seq: i32 = get_col(row, VALUES_ON_STEP_ROWS, "step_seq")?;
        let signal = outcome_signal_of(row, VALUES_ON_STEP_ROWS)?;
        let value = match (
            signal,
            StepValueRead::of_step_row(row, VALUES_ON_STEP_ROWS)?,
        ) {
            (Some(signal), _) => RecordedValue::TookSignal(signal),
            (None, read) => value_of(segment.run, step_seq, read)?,
        };
        values.push(RecordedStepValue { step_seq, value });
    }
    Ok(LeafAnswer::Answered(values))
}

async fn values_on_end_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    segment: &StepsToReadValuesOf<'_>,
    work: &HashMap<Uuid, i32>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Vec<RecordedStepValue>>, BrokerError> {
    let sql = format!(
        "SELECT e.task_run_id, {END_ROW_VALUE_COLUMNS} \
         FROM perennial.{task_ends_leaf} e \
         LEFT JOIN perennial.perennial_error_codes vc ON vc.error_code_id = e.error_code_id \
         WHERE e.task_run_id = ANY($1::uuid[]) AND e.retention_class_id = $2",
        task_ends_leaf = leaves.task_ends_leaf,
    );
    let task_runs: Vec<Uuid> = work.keys().copied().collect();
    let read = query_leaf_in(
        tx,
        log,
        VALUES_ON_END_ROWS,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&task_runs, &segment.run.retention_class_id],
        deadline,
    )
    .await;
    let rows = match read {
        Ok(rows) => rows,
        // The leaf of the task run ends is gone.
        Err(failure) if is_undefined_table(&failure) => return Ok(LeafAnswer::LeafGone),
        Err(failure) => return Err(failure.into()),
    };
    let mut values = Vec::with_capacity(rows.len());
    for row in &rows {
        let task_run_id: Uuid = get_col(row, VALUES_ON_END_ROWS, "task_run_id")?;
        let Some(&step_seq) = work.get(&task_run_id) else {
            let read = format!("the read of the ends of {} task runs", work.len());
            let what = format!("it gave the task run {task_run_id}, which it did not name");
            return Err(ContractBreach::impossible(read, what).into());
        };
        let read = StepValueRead::of_end_row(row, VALUES_ON_END_ROWS, task_run_id)?;
        let value = value_of(segment.run, step_seq, read)?;
        values.push(RecordedStepValue { step_seq, value });
    }
    Ok(LeafAnswer::Answered(values))
}

/// The recorded value that `read` gives for the step `step_seq` of `run`. Pure.
///
/// Errors: a row that holds no value, though the statement or the state of the step says
/// that it does.
fn value_of(
    run: WorkflowRunLocation,
    step_seq: i32,
    read: StepValueRead<'_>,
) -> Result<RecordedValue, ContractBreach> {
    let without_a_value = || {
        let step = format!("step {step_seq} of workflow run {}", run.workflow_run_id);
        ContractBreach::fact_missing(step, "value on the row that must hold it")
    };
    match read {
        StepValueRead::Stored(stored) => match stored.into_held() {
            HeldStepValue::Succeeded(result) => Ok(RecordedValue::Succeeded(result)),
            HeldStepValue::Failed(error) => Ok(RecordedValue::Failed(error)),
            HeldStepValue::TookSignal { .. } => Err(without_a_value()),
        },
        StepValueRead::NoneStored | StepValueRead::EndRowMissing { .. } => Err(without_a_value()),
    }
}
