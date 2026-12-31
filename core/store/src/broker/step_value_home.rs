//! Where the value of an ended step is stored, and the one read of it.
//!
//! The value of a step is stored once. A step whose work is a task run of its
//! own (kinds 1, 2 and 3 with a task run id) has it on the end row of that task
//! run. Every other step has it on its step row. A step of kind 1, 2 or 3 that
//! failed before its start has no task run, so its error is on the step row.
//! The task run that a recorded command (kind 7) or a recorded send (kind 18)
//! names is not the work of the step: its answer is on the step row.
//!
//! The rule is written twice here and nowhere else: [`StepValueHome::of`] for
//! Rust, and [`step_value_is_on_the_end_row`](crate::step_value_is_on_the_end_row)
//! for SQL. A statement that reads a value takes [`STEP_VALUE_COLUMNS`] and
//! [`step_value_joins`], and [`StepValueRead::of_row`] reads the row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;
use std::ops::Deref;
use std::sync::Arc;

use tokio_postgres::types::FromSql;
use tokio_postgres::Row;
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::error::BrokerError;
use crate::broker::terminalization::stored_error_message;
use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::workflow_engine::args_merge::{decode_step_error_envelope, ArgsMergeError};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::catalog::RunEndKind;

#[cfg(test)]
mod tests;

/// The row that holds the value of a step when the step has ended with one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepValueHome {
    /// The end row of this task run, which is the work of the step.
    OnTheEndRow { task_run_id: Uuid },
    /// The step row.
    OnTheStepRow,
}

impl StepValueHome {
    /// The home of the value of a step of `kind` that names `task_run_id`. Pure.
    pub const fn of(kind: WorkflowStepKind, task_run_id: Option<Uuid>) -> Self {
        match (kind, task_run_id) {
            (
                WorkflowStepKind::QueuedTask
                | WorkflowStepKind::InlineTask
                | WorkflowStepKind::DatabaseTask,
                Some(task_run_id),
            ) => Self::OnTheEndRow { task_run_id },
            (
                WorkflowStepKind::QueuedTask
                | WorkflowStepKind::InlineTask
                | WorkflowStepKind::DatabaseTask,
                None,
            )
            | (
                WorkflowStepKind::ChildWorkflow
                | WorkflowStepKind::Sleep
                | WorkflowStepKind::SignalWait
                | WorkflowStepKind::RecordedCommand
                | WorkflowStepKind::PublishedValue
                | WorkflowStepKind::RecordedValue
                | WorkflowStepKind::SignalReply
                | WorkflowStepKind::RecordedRead
                | WorkflowStepKind::SignalOrStart
                | WorkflowStepKind::WaitForFirst
                | WorkflowStepKind::WaitForAll
                | WorkflowStepKind::StopSteps
                | WorkflowStepKind::Signal
                | WorkflowStepKind::Join
                | WorkflowStepKind::Send
                | WorkflowStepKind::Start,
                _,
            ) => Self::OnTheStepRow,
        }
    }
}

/// The condition of [`StepValueHome::OnTheEndRow`] in SQL, for the step row with
/// the alias `$step`.
#[macro_export]
macro_rules! step_value_is_on_the_end_row {
    ($step:literal) => {
        concat!(
            "(",
            $step,
            ".kind IN (1, 2, 3) AND ",
            $step,
            ".task_run_id IS NOT NULL)"
        )
    };
}

pub use step_value_is_on_the_end_row;

/// The columns that [`StepValueRead::of_row`] reads, from the step row `s` and
/// the joins of [`step_value_joins`].
pub const STEP_VALUE_COLUMNS: &str = "s.kind AS value_step_kind, s.state AS value_step_state, \
     s.task_run_id AS value_task_run_id, s.envelope AS value_envelope, \
     s.outcome_signal_seq AS value_signal_seq, e.outcome AS value_end_outcome, \
     e.result AS value_result, e.error_message AS value_error_message, \
     e.error_data AS value_error_data, \
     coalesce(s.outcome_error_code_id, e.error_code_id) AS value_error_code_id, \
     vc.code AS value_error_code";

/// The sizes of the value of [`STEP_VALUE_COLUMNS`], from the same rows. The server reads
/// them without the value itself: `value_bytes`, the stored bytes of the value, and
/// `value_plain_bytes`, the bytes of the plain JSON text of a result that no codec
/// encoded. It is NULL for every other value: a codec writes another first byte, and so
/// does a packed error. The state of the step says nothing here, because a wake-up reads
/// the value of an ended step before it writes that state.
pub const STEP_VALUE_SIZE_COLUMNS: &str = "coalesce(octet_length(s.envelope), 0) \
     + coalesce(octet_length(e.result), 0) + coalesce(octet_length(e.error_data), 0) \
       AS value_bytes, \
     CASE WHEN octet_length(coalesce(e.result, s.envelope)) > 1 \
           AND substring(coalesce(e.result, s.envelope) FROM 1 FOR 1) = '\\x00'::bytea \
          THEN octet_length(coalesce(e.result, s.envelope)) - 1 END AS value_plain_bytes";

/// The columns of [`STEP_VALUE_COLUMNS`] from a subquery `v` that selects them and
/// `value_is_here`. The value itself is NULL in a row where that column is false.
pub const STEP_VALUE_COLUMNS_IF_HERE: &str = "v.value_step_kind, v.value_step_state, \
     v.value_task_run_id, CASE WHEN v.value_is_here THEN v.value_envelope END AS value_envelope, \
     v.value_signal_seq, v.value_end_outcome, \
     CASE WHEN v.value_is_here THEN v.value_result END AS value_result, v.value_error_message, \
     CASE WHEN v.value_is_here THEN v.value_error_data END AS value_error_data, \
     v.value_error_code_id, v.value_error_code";

/// The columns that [`StepValueRead::of_step_row`] reads, from a step row `s` and the error
/// code `vc` of its `outcome_error_code_id`.
pub const STEP_ROW_VALUE_COLUMNS: &str = "s.envelope AS value_envelope, \
     s.outcome_signal_seq AS value_signal_seq, \
     s.outcome_error_code_id AS value_error_code_id, vc.code AS value_error_code";

/// The columns that [`StepValueRead::of_end_row`] reads, from an end row `e` and the error
/// code `vc` of its `error_code_id`.
pub const END_ROW_VALUE_COLUMNS: &str = "e.outcome AS value_end_outcome, \
     e.result AS value_result, e.error_message AS value_error_message, \
     e.error_data AS value_error_data, e.error_code_id AS value_error_code_id, \
     vc.code AS value_error_code";

/// The joins from the step row `s` to the parts of its value: the end row `e` of
/// `ends_leaf`, and the error code `vc`.
///
/// The end row is one probe of its whole primary key (a `LATERAL` subquery with
/// `OFFSET 0`): as a plain join, a plan of a leaf with no statistics can read every end
/// row of the leaf. A step whose value is on the step row gets no row `e`.
///
/// The statement names two leaves, so it follows the lock order of
/// `history/partitions/drop_order.rs`: the end leaf comes before the step leaf.
/// Pure.
pub fn step_value_joins(ends_leaf: &str) -> String {
    format!(
        "LEFT JOIN LATERAL ( \
             SELECT w.outcome, w.ended_by, w.result, w.error_message, w.error_data, \
                    w.error_code_id \
             FROM perennial.{ends_leaf} w \
             WHERE {on_the_end_row} AND w.task_run_id = s.task_run_id \
               AND w.retention_class_id = s.retention_class_id \
             OFFSET 0 \
         ) e ON true \
         LEFT JOIN perennial.perennial_error_codes vc \
           ON vc.error_code_id = coalesce(s.outcome_error_code_id, e.error_code_id)",
        on_the_end_row = step_value_is_on_the_end_row!("s"),
    )
}

/// What a statement found for the value of one step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepValueRead<'row> {
    /// The step has this value.
    Stored(StoredStepValue<'row>),
    /// The step has no value: it has not ended, or it ended with none (a
    /// cancelled task step, a sleep, a step that never ran). A child step that was
    /// cancelled with its parent has one: the error of the child.
    NoneStored,
    /// The step succeeded or failed, and the end row that holds its value is not
    /// there. Retention removed it when the row of the task run is gone too;
    /// otherwise it is a defect of the stored data.
    EndRowMissing { task_run_id: Uuid },
}

/// The stored value of a step, in the one form that both homes give. The bytes
/// are as stored: the codec has not read them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredStepValue<'row> {
    /// The result of the step.
    Succeeded(&'row [u8]),
    /// The step took this signal: its payload is on the signal row.
    TookSignal { signal_seq: i64 },
    /// The error of the step.
    Failed(StoredStepError<'row>),
}

/// The stored error of a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredStepError<'row> {
    pub error_code_id: i32,
    pub code: Cow<'row, str>,
    pub message: Option<Cow<'row, str>>,
    pub data: Option<Cow<'row, [u8]>>,
}

impl StoredStepValue<'_> {
    /// The value for a use after its row is gone. Copies the stored bytes once.
    pub fn into_held(self) -> HeldStepValue {
        match self {
            Self::Succeeded(result) => HeldStepValue::Succeeded(result.to_vec().into()),
            Self::TookSignal { signal_seq } => HeldStepValue::TookSignal { signal_seq },
            Self::Failed(error) => HeldStepValue::Failed(HeldStepError {
                code: error.code.into_owned(),
                message: error.message.map(Cow::into_owned),
                data: error.data.map(|data| data.into_owned().into()),
            }),
        }
    }
}

/// The stored value of a step that a turn of a workflow run keeps in memory: read
/// from a row, or written by the turn itself. A clone shares the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldStepValue {
    /// The result of the step.
    Succeeded(SharedBytes),
    /// The step took this signal: its payload is on the signal row.
    TookSignal { signal_seq: i64 },
    /// The error of the step.
    Failed(HeldStepError),
}

/// The error of a step that a turn keeps in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldStepError {
    pub code: String,
    pub message: Option<String>,
    pub data: Option<SharedBytes>,
}

impl HeldStepError {
    /// The error whose packed form is `packed`. Pure.
    ///
    /// Errors: `packed` is no step error envelope, or does not decode.
    pub fn of_packed(packed: &[u8]) -> Result<Self, ArgsMergeError> {
        let error = decode_step_error_envelope(packed)?;
        Ok(Self {
            code: error.code,
            message: error.message,
            data: error.data_stored.map(SharedBytes::new),
        })
    }

    /// The error that a turn writes now, as a later read of its row gives it: the
    /// message has its stored form ([`stored_error_message`]). `data` is as stored.
    pub fn as_stored(code: &str, message: Option<&str>, data: Option<Vec<u8>>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.map(stored_error_message),
            data: data.map(SharedBytes::new),
        }
    }
}

/// Stored bytes with several holders. A clone copies no byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedBytes(Arc<Vec<u8>>);

impl SharedBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Arc::new(bytes))
    }

    pub fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl Deref for SharedBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Vec<u8>> for SharedBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

impl<'row> StepValueRead<'row> {
    /// Reads the value from `row` of `statement`, which selects
    /// [`STEP_VALUE_COLUMNS`]. Copies only the parts of an error envelope.
    ///
    /// Errors: a column does not decode, or the rows hold what the engine never
    /// writes (a completed end with no result, an error with no code, a
    /// malformed error envelope).
    pub fn of_row(row: &'row Row, statement: &'static str) -> Result<Self, BrokerError> {
        match home_of_row(row, statement)? {
            StepValueHome::OnTheEndRow { task_run_id } => {
                match read::<Option<i16>>(row, statement, "value_end_outcome")? {
                    Some(_) => Self::of_end_row(row, statement, task_run_id),
                    None => without_an_end_row(row, statement, task_run_id),
                }
            }
            StepValueHome::OnTheStepRow => Self::of_step_row(row, statement),
        }
    }

    /// Reads the value from `row` of `statement`, the end row of `task_run_id`, which is
    /// the work of a step. The statement selects [`END_ROW_VALUE_COLUMNS`].
    ///
    /// Errors: as [`Self::of_row`].
    pub fn of_end_row(
        row: &'row Row,
        statement: &'static str,
        task_run_id: Uuid,
    ) -> Result<Self, BrokerError> {
        value_of_the_end_row(row, statement, task_run_id)
    }

    /// Reads the value from `row` of `statement`, a step row that is the home of its value.
    /// The statement selects [`STEP_ROW_VALUE_COLUMNS`].
    ///
    /// Errors: as [`Self::of_row`].
    pub fn of_step_row(row: &'row Row, statement: &'static str) -> Result<Self, BrokerError> {
        value_of_the_step_row(row, statement)
    }
}

/// The task run whose end row must hold the value of the step of `row` and is not there;
/// none for every other step. `row` is as for [`StepValueRead::of_row`]. Decodes no value.
///
/// Errors: a column does not decode.
pub fn missing_end_row(row: &Row, statement: &'static str) -> Result<Option<Uuid>, BrokerError> {
    let StepValueHome::OnTheEndRow { task_run_id } = home_of_row(row, statement)? else {
        return Ok(None);
    };
    if read::<Option<i16>>(row, statement, "value_end_outcome")?.is_some() {
        return Ok(None);
    }
    match without_an_end_row(row, statement, task_run_id)? {
        StepValueRead::EndRowMissing { task_run_id } => Ok(Some(task_run_id)),
        StepValueRead::NoneStored | StepValueRead::Stored(_) => Ok(None),
    }
}

fn home_of_row(row: &Row, statement: &'static str) -> Result<StepValueHome, BrokerError> {
    let kind_code: i16 = read(row, statement, "value_step_kind")?;
    let kind = WorkflowStepKind::from_db_code(kind_code)
        .ok_or_else(|| shape(statement, format!("unknown workflow step kind {kind_code}")))?;
    Ok(StepValueHome::of(
        kind,
        read(row, statement, "value_task_run_id")?,
    ))
}

fn value_of_the_end_row<'row>(
    row: &'row Row,
    statement: &'static str,
    task_run_id: Uuid,
) -> Result<StepValueRead<'row>, BrokerError> {
    let outcome_code: i16 = read(row, statement, "value_end_outcome")?;
    let outcome = RunEndKind::from_db_code(outcome_code).ok_or_else(|| {
        shape(
            statement,
            format!("unknown task run outcome {outcome_code}"),
        )
    })?;
    match outcome {
        RunEndKind::Completed => match read(row, statement, "value_result")? {
            Some(result) => Ok(StepValueRead::Stored(StoredStepValue::Succeeded(result))),
            None => Err(completed_step_end_without_result(task_run_id).into()),
        },
        RunEndKind::Failed | RunEndKind::DeadlinePassed => {
            let (error_code_id, code) = error_code(row, statement)?;
            Ok(StepValueRead::Stored(StoredStepValue::Failed(
                StoredStepError {
                    error_code_id,
                    code: Cow::Borrowed(code),
                    message: read::<Option<&str>>(row, statement, "value_error_message")?
                        .map(Cow::Borrowed),
                    data: read::<Option<&[u8]>>(row, statement, "value_error_data")?
                        .map(Cow::Borrowed),
                },
            )))
        }
        RunEndKind::Cancelled => Ok(StepValueRead::NoneStored),
    }
}

/// The breach of the completed end of `task_run_id`, the work of a step, that
/// holds no result. A step that returned nothing has the stored `null`, so an
/// absent result is a lost value, and no reader fills one in. Pure.
pub fn completed_step_end_without_result(task_run_id: Uuid) -> ContractBreach {
    ContractBreach::fact_missing(
        format!("the completed end of task run {task_run_id}, the work of a step,"),
        "result",
    )
}

/// The answer for a step whose work `task_run_id` has no end row: a step that
/// ended with a value must have one.
fn without_an_end_row<'row>(
    row: &'row Row,
    statement: &'static str,
    task_run_id: Uuid,
) -> Result<StepValueRead<'row>, BrokerError> {
    let state_code: i16 = read(row, statement, "value_step_state")?;
    let state = WorkflowStepState::from_db_code(state_code).ok_or_else(|| {
        shape(
            statement,
            format!("unknown workflow step state {state_code}"),
        )
    })?;
    match state {
        WorkflowStepState::Succeeded | WorkflowStepState::Failed => {
            Ok(StepValueRead::EndRowMissing { task_run_id })
        }
        WorkflowStepState::Pending
        | WorkflowStepState::Ready
        | WorkflowStepState::Started
        | WorkflowStepState::Skipped
        | WorkflowStepState::Cancelled
        | WorkflowStepState::KeptRunning => Ok(StepValueRead::NoneStored),
    }
}

fn value_of_the_step_row<'row>(
    row: &'row Row,
    statement: &'static str,
) -> Result<StepValueRead<'row>, BrokerError> {
    if let Some(signal_seq) = read(row, statement, "value_signal_seq")? {
        return Ok(StepValueRead::Stored(StoredStepValue::TookSignal {
            signal_seq,
        }));
    }
    let Some(envelope) = read::<Option<&[u8]>>(row, statement, "value_envelope")? else {
        return Ok(StepValueRead::NoneStored);
    };
    if read::<Option<i32>>(row, statement, "value_error_code_id")?.is_none() {
        return Ok(StepValueRead::Stored(StoredStepValue::Succeeded(envelope)));
    }
    let (error_code_id, _code) = error_code(row, statement)?;
    let error = decode_step_error_envelope(envelope)
        .map_err(|cause| shape(statement, format!("malformed step error envelope: {cause}")))?;
    Ok(StepValueRead::Stored(StoredStepValue::Failed(
        StoredStepError {
            error_code_id,
            code: Cow::Owned(error.code),
            message: error.message.map(Cow::Owned),
            data: error.data_stored.map(Cow::Owned),
        },
    )))
}

fn error_code<'row>(
    row: &'row Row,
    statement: &'static str,
) -> Result<(i32, &'row str), BrokerError> {
    let id: Option<i32> = read(row, statement, "value_error_code_id")?;
    let code: Option<&str> = read(row, statement, "value_error_code")?;
    match (id, code) {
        (Some(id), Some(code)) => Ok((id, code)),
        (None, _) | (_, None) => Err(shape(
            statement,
            "a failed step has no registered error code".to_owned(),
        )),
    }
}

fn read<'row, T: FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
    })
}

fn shape(statement: &'static str, reason: String) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape { statement, reason })
}
