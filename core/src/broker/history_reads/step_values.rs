//! The values of the end of a step task run.
//!
//! The end statement of a task run that a workflow step owns (origin 4) does
//! not store the result, the error message or the error data in the end row of
//! the task run. It stores them once, in the outcome row of the step
//! (`perennial_workflow_run_step_outcomes`), in the same transaction. A read of
//! the end of such a run takes the three values from that row.
//!
//! A cancelled end (outcome 3) writes no outcome row and has no value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{
    decode_col, decode_value_with_codec, probe_with_savepoint, row_shape, LeafQueryOutcome,
    TaskReadError,
};
use crate::broker::claims::{is_undefined_table, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{first_row, read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::TaskRunTreeFacts;
use crate::history::reads::{DecodedValue, TaskRunEndRecord};
use crate::workflow_engine::args_merge::{decode_step_error_envelope, is_step_error_envelope};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{ParameterType, PooledConnection, Transaction, WorkDeadline};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueCodec};

/// The name of the statement that reads the outcome row of a step.
pub(super) const STEP_OUTCOME_STATEMENT: &str = "history_reads_step_outcome_of_task_run";

/// `outcome_kind` of an outcome row of a step that succeeded.
const OUTCOME_KIND_SUCCEEDED: i16 = 1;

/// `outcome_kind` of an outcome row of a step that failed.
const OUTCOME_KIND_FAILED: i16 = 2;

/// The step of the owning workflow run that a task run is the work of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StepOwner {
    pub workflow_run_id: Uuid,
    pub step_seq: i32,
}

/// What the stored facts of a task run say about the values of its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepValuesSource {
    /// The end row of the task run holds its values (every origin but 4), or
    /// the end writes none (a cancelled end).
    EndRow,
    /// The outcome row of this step holds the values.
    OutcomeRow(StepOwner),
}

/// The values that the outcome row of a step holds for its task run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct StepRunValues {
    pub result: Option<DecodedValue>,
    pub error_message: Option<String>,
    pub error_data: Option<DecodedValue>,
}

/// Codec-free raw stored values extracted from a step's outcome row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct RawStepRunValues {
    pub result: Option<Vec<u8>>,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
}

/// The outcome row of a step as the read finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StepOutcomeRow {
    pub outcome_kind: i16,
    pub envelope: Option<Vec<u8>>,
}

/// Where the values of the end of `end` are stored. A run with an end row of
/// origin 4 that did not end cancelled has its values in the outcome row of its
/// step; the tree facts name the step. Pure.
///
/// Errors: an end of origin 4 whose run row names no owning workflow run or
/// no step is a defect of the stored data.
pub(super) fn values_source_of(
    end: &TaskRunEndRecord,
    facts: TaskRunTreeFacts,
) -> Result<StepValuesSource, ContractBreach> {
    match (end.origin, end.outcome) {
        (TaskRunOrigin::WorkflowStep, RunEndKind::Cancelled) => Ok(StepValuesSource::EndRow),
        (
            TaskRunOrigin::WorkflowStep,
            RunEndKind::Completed | RunEndKind::Failed | RunEndKind::DeadlinePassed,
        ) => match (facts.workflow_run_id, facts.step_seq) {
            (Some(workflow_run_id), Some(step_seq)) => {
                Ok(StepValuesSource::OutcomeRow(StepOwner {
                    workflow_run_id,
                    step_seq,
                }))
            }
            (owner, step) => Err(ContractBreach::impossible(
                format!("task run {}", end.task_run_id),
                format!(
                    "it is the work of a workflow step and names the workflow run {owner:?} and \
                     the step {step:?}"
                ),
            )),
        },
        (
            TaskRunOrigin::Send
            | TaskRunOrigin::ScheduleFire
            | TaskRunOrigin::Rerun
            | TaskRunOrigin::StepHook
            | TaskRunOrigin::RunHook
            | TaskRunOrigin::SentByDurableFunction
            | TaskRunOrigin::SentByTaskRun,
            _,
        ) => Ok(StepValuesSource::EndRow),
    }
}

/// The leaf-named read of the outcome row of one step. Names the three
/// primary key columns.
pub(super) fn build_step_outcome_sql(outcomes_leaf: &str) -> String {
    format!(
        "SELECT o.outcome_kind, o.envelope \
         FROM perennial.{outcomes_leaf} o \
         WHERE o.workflow_run_id = $1 AND o.step_seq = $2 AND o.retention_class_id = $3"
    )
}

const STEP_OUTCOME_TYPES: [ParameterType; 3] = [
    ParameterType::Uuid,
    ParameterType::Int4,
    ParameterType::Int2,
];

fn outcome_row_of(row: &perennial_core_db::db::Row) -> Result<StepOutcomeRow, BrokerError> {
    Ok(StepOutcomeRow {
        outcome_kind: decode_col(row, STEP_OUTCOME_STATEMENT, "outcome_kind")?,
        envelope: decode_col(row, STEP_OUTCOME_STATEMENT, "envelope")?,
    })
}

/// The outcome row of the step `owner` in `tx`.
///
/// Errors: a missing leaf or a missing row is a defect of the stored data: the
/// end statement of the run wrote the row in its own transaction.
pub(super) async fn read_step_outcome_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    owner: StepOwner,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<StepOutcomeRow, BrokerError> {
    let leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        owner.workflow_run_id,
        class_id,
        meta,
    )?;
    let sql = build_step_outcome_sql(&leaf);
    let outcome = probe_with_savepoint(
        tx,
        log,
        STEP_OUTCOME_STATEMENT,
        &sql,
        &STEP_OUTCOME_TYPES,
        &[&owner.workflow_run_id, &owner.step_seq, &class_id],
        deadline,
    )
    .await?;
    match outcome {
        LeafQueryOutcome::Rows(rows) => match rows.first() {
            Some(row) => outcome_row_of(row),
            None => Err(missing_outcome(task_run_id, owner, &leaf).into()),
        },
        LeafQueryOutcome::MissingLeaf => Err(missing_outcome(task_run_id, owner, &leaf).into()),
    }
}

/// The outcome row of the step `owner` on `conn`: the read of the end of a run
/// in autocommit.
///
/// Errors: as [`read_step_outcome_in`].
pub(super) async fn read_step_outcome_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    task_run_id: Uuid,
    owner: StepOwner,
    class_id: i16,
    meta: RetentionClassMeta,
    deadline: WorkDeadline,
) -> Result<StepOutcomeRow, BrokerError> {
    let leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        owner.workflow_run_id,
        class_id,
        meta,
    )?;
    let sql = build_step_outcome_sql(&leaf);
    let rows = match read_unnamed_on(
        conn,
        log,
        STEP_OUTCOME_STATEMENT,
        &sql,
        &STEP_OUTCOME_TYPES,
        &[&owner.workflow_run_id, &owner.step_seq, &class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Err(missing_outcome(task_run_id, owner, &leaf).into());
        }
        Err(failure) => return Err(failure.into()),
    };
    match first_row(rows) {
        Some(row) => outcome_row_of(&row),
        None => Err(missing_outcome(task_run_id, owner, &leaf).into()),
    }
}

/// The breach of the step `owner` whose task run ended with no outcome row in
/// `leaf`. Pure.
fn missing_outcome(task_run_id: Uuid, owner: StepOwner, leaf: &str) -> ContractBreach {
    let step = format!(
        "step {} of workflow run {}, whose task run {task_run_id} ended,",
        owner.step_seq, owner.workflow_run_id
    );
    ContractBreach::row_missing(step, leaf)
}

/// The values of the end `outcome` of a step task run, from the outcome row of
/// its step. Pure, but for the codec.
///
/// - Completed: the stored envelope is the result.
/// - Failed or deadline passed: the envelope is the error envelope of the
///   step (code, message, data); an envelope of another form is the error
///   data alone.
///
/// Errors: an outcome row of another kind than the end, a missing envelope, a
/// malformed error envelope (defects of the stored data), or a value that the
/// codec cannot read.
pub(super) fn step_run_values(
    task_run_id: Uuid,
    outcome: RunEndKind,
    row: &StepOutcomeRow,
    codec: Option<&dyn ValueCodec>,
    codec_root: CodecRoot,
) -> Result<StepRunValues, TaskReadError> {
    let shape = |reason: String| -> TaskReadError {
        row_shape(
            STEP_OUTCOME_STATEMENT,
            format!("task run {task_run_id}: {reason}"),
        )
        .into()
    };
    let Some(envelope) = row.envelope.as_deref() else {
        return Err(shape(
            "the outcome row of the step holds no envelope".to_owned(),
        ));
    };
    match (outcome, row.outcome_kind) {
        (RunEndKind::Completed, OUTCOME_KIND_SUCCEEDED) => Ok(StepRunValues {
            result: Some(decode_value_with_codec(
                codec,
                envelope,
                CodecRole::Output,
                codec_root,
            )?),
            ..StepRunValues::default()
        }),
        (RunEndKind::Failed | RunEndKind::DeadlinePassed, OUTCOME_KIND_FAILED) => {
            error_values(envelope, codec, codec_root, &shape)
        }
        (RunEndKind::Cancelled, _) => Err(shape(
            "a cancelled end reads no outcome row of its step".to_owned(),
        )),
        (end, kind) => Err(shape(format!(
            "an end of kind {end:?} has an outcome row of kind {kind}"
        ))),
    }
}

fn error_values(
    envelope: &[u8],
    codec: Option<&dyn ValueCodec>,
    codec_root: CodecRoot,
    shape: &dyn Fn(String) -> TaskReadError,
) -> Result<StepRunValues, TaskReadError> {
    if !is_step_error_envelope(envelope) {
        return Ok(StepRunValues {
            error_data: Some(decode_value_with_codec(
                codec,
                envelope,
                CodecRole::ErrorData,
                codec_root,
            )?),
            ..StepRunValues::default()
        });
    }
    let parsed = decode_step_error_envelope(envelope).map_err(|cause| {
        shape(format!(
            "the error envelope of the step is malformed: {cause}"
        ))
    })?;
    let error_data = match parsed.data_stored {
        None => None,
        Some(stored) => Some(decode_value_with_codec(
            codec,
            &stored,
            CodecRole::ErrorData,
            codec_root,
        )?),
    };
    Ok(StepRunValues {
        result: None,
        error_message: parsed.message,
        error_data,
    })
}

/// Codec-free variant of [`step_run_values`]: keeps result and error_data in
/// their raw codec-framed bytes without calling `ValueCodec`.
pub(super) fn step_run_values_raw(
    task_run_id: Uuid,
    outcome: RunEndKind,
    row: &StepOutcomeRow,
) -> Result<RawStepRunValues, BrokerError> {
    let shape = |reason: String| -> BrokerError {
        row_shape(
            STEP_OUTCOME_STATEMENT,
            format!("task run {task_run_id}: {reason}"),
        )
    };
    let Some(envelope) = row.envelope.as_deref() else {
        return Err(shape(
            "the outcome row of the step holds no envelope".to_owned(),
        ));
    };
    match (outcome, row.outcome_kind) {
        (RunEndKind::Completed, OUTCOME_KIND_SUCCEEDED) => Ok(RawStepRunValues {
            result: Some(envelope.to_vec()),
            ..RawStepRunValues::default()
        }),
        (RunEndKind::Failed | RunEndKind::DeadlinePassed, OUTCOME_KIND_FAILED) => {
            if !is_step_error_envelope(envelope) {
                return Ok(RawStepRunValues {
                    error_data: Some(envelope.to_vec()),
                    ..RawStepRunValues::default()
                });
            }
            let parsed = decode_step_error_envelope(envelope).map_err(|cause| {
                shape(format!(
                    "the error envelope of the step is malformed: {cause}"
                ))
            })?;
            Ok(RawStepRunValues {
                result: None,
                error_message: parsed.message,
                error_data: parsed.data_stored,
            })
        }
        (RunEndKind::Cancelled, _) => Err(shape(
            "a cancelled end reads no outcome row of its step".to_owned(),
        )),
        (end, kind) => Err(shape(format!(
            "an end of kind {end:?} has an outcome row of kind {kind}"
        ))),
    }
}

/// Puts the values of the outcome row of a step into the end record of its task
/// run.
pub(super) fn apply_step_values(end: &mut TaskRunEndRecord, values: StepRunValues) {
    end.result = values.result;
    end.error_message = values.error_message;
    end.error_data = values.error_data;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(kind: i16, envelope: Option<Vec<u8>>) -> StepOutcomeRow {
        StepOutcomeRow {
            outcome_kind: kind,
            envelope,
        }
    }

    #[test]
    fn a_completed_end_reads_the_envelope_as_its_result() {
        let values = step_run_values(
            Uuid::nil(),
            RunEndKind::Completed,
            &row(1, Some(b"\x00{\"a\":1}".to_vec())),
            None,
            CodecRoot::workflow_run(Uuid::nil()),
        )
        .expect("the values");
        assert_eq!(
            values.result,
            Some(DecodedValue::Decoded(b"{\"a\":1}".to_vec()))
        );
        assert_eq!(values.error_message, None);
    }

    #[test]
    fn a_completed_end_with_the_outcome_row_of_a_failure_is_a_defect() {
        let read = step_run_values(
            Uuid::nil(),
            RunEndKind::Completed,
            &row(2, Some(b"x".to_vec())),
            None,
            CodecRoot::workflow_run(Uuid::nil()),
        );
        assert!(read.is_err());
    }

    #[test]
    fn an_outcome_row_with_no_envelope_is_a_defect() {
        let read = step_run_values(
            Uuid::nil(),
            RunEndKind::Failed,
            &row(2, None),
            None,
            CodecRoot::workflow_run(Uuid::nil()),
        );
        assert!(read.is_err());
    }
}
