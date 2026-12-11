//! The read of one published value of a workflow run (`app.published(ref,
//! value)` on a workflow run ref), in one statement and with no worker: the
//! run row, its workflow's declared value name, the run's published value
//! row (`horsies_workflow_run_published_values`) and the outcome of the step
//! that published it (a step's output, a recorded published value, or a
//! signal wait's payload). The value is decoded with the role of the step
//! that stored it, under the run's root.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{PublishedValueData, PublishedValueError};
use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{checkout_batch, first_row, query_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};
use crate::db::{CorePool, ParameterType, Row, TypedStatement};
use crate::workflow_engine::durable::DurableStepKind;

/// The latest published value of one name of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowPublishedValue {
    pub workflow_run_id: Uuid,
    pub value_name_id: i32,
    /// The step whose outcome is the value.
    pub step_seq: i32,
    pub value: PublishedValueData,
}

/// Outcome of reading one published value of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadWorkflowPublishedValueOutcome {
    Found(WorkflowPublishedValue),
    /// The run's workflow declares the name and the run has not published
    /// it yet.
    NotPublishedYet,
    /// The run's workflow declares no published value of this name
    /// (`PUBLISHED_VALUE_NOT_DECLARED`).
    ValueNameNotDeclared,
    /// The run's leaf holds no row of the run.
    RunNotFound,
    /// The run's leaf does not exist (`42P01`).
    MissingLeaf {
        leaf_name: String,
    },
}

const READ_WORKFLOW_PUBLISHED: &str = "published_values_read_workflow_run";

/// Used only for the checkout of a connection by name: the read names the
/// leaves of the run.
static READ_WORKFLOW_PUBLISHED_CHECKOUT: TypedStatement =
    TypedStatement::new(READ_WORKFLOW_PUBLISHED, "SELECT 1", &[]);

/// The leaves of one workflow run that the read names.
struct RunLeaves {
    runs: String,
    published: String,
    steps: String,
    outcomes: String,
    signals: String,
}

/// The read over the leaves of the run: one row while the run exists, with
/// the value name's id when the workflow declares it, and the publishing
/// step, its kind and its stored value when the run published it.
fn read_sql(leaves: &RunLeaves) -> String {
    format!(
        "SELECT r.root_workflow_run_id, vn.value_name_id, pv.step_seq, s.kind AS step_kind, \
                coalesce(o.envelope, sg.payload) AS stored_value \
         FROM horsies.{runs} r \
         JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         LEFT JOIN horsies.horsies_value_names vn \
           ON vn.owner_kind = 2 AND vn.workflow_id = wv.workflow_id AND vn.name = $3 \
         LEFT JOIN horsies.{published} pv \
           ON pv.workflow_run_id = r.id AND pv.value_name_id = vn.value_name_id \
          AND pv.retention_class_id = $2 \
         LEFT JOIN horsies.{steps} s \
           ON s.workflow_run_id = r.id AND s.step_seq = pv.step_seq AND s.retention_class_id = $2 \
         LEFT JOIN horsies.{outcomes} o \
           ON o.workflow_run_id = r.id AND o.step_seq = pv.step_seq AND o.retention_class_id = $2 \
         LEFT JOIN horsies.{signals} sg \
           ON sg.workflow_run_id = r.id AND sg.signal_seq = o.signal_seq \
          AND sg.retention_class_id = $2 \
         WHERE r.id = $1 AND r.retention_class_id = $2",
        runs = leaves.runs,
        published = leaves.published,
        steps = leaves.steps,
        outcomes = leaves.outcomes,
        signals = leaves.signals,
    )
}

/// Reads the published value `value_name` of the workflow run `run` in one
/// statement, and decodes it with `codec`.
///
/// Errors: a failed checkout or statement; a retention class that is not
/// registered, or a stored row that does not decode (a contract error); a
/// value that the codec refuses (`Codec`; an erased value is
/// [`PublishedValueData::Erased`], not an error).
pub async fn read_workflow_published_value(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    value_name: &str,
    codec: Option<&dyn ValueCodec>,
) -> Result<ReadWorkflowPublishedValueOutcome, PublishedValueError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_WORKFLOW_PUBLISHED_CHECKOUT, deadline).await?;
    let class = run.retention_class_id;
    let classes = load_retention_classes_on(&mut conn, log, &[class], deadline).await?;
    let Some(&meta) = classes.get(&class) else {
        return Err(BrokerError::HistoryReadContract(format!(
            "retention_class_id {class} is not registered in horsies_retention_classes"
        ))
        .into());
    };
    let id = run.workflow_run_id;
    let leaf = |table: &str| retention_leaf_name(table, id, class, meta);
    let leaves = RunLeaves {
        runs: leaf("horsies_workflow_runs")?,
        published: leaf("horsies_workflow_run_published_values")?,
        steps: leaf("horsies_workflow_run_steps")?,
        outcomes: leaf("horsies_workflow_run_step_outcomes")?,
        signals: leaf("horsies_workflow_run_signals")?,
    };
    let rows = query_unnamed_on(
        &mut conn,
        log,
        READ_WORKFLOW_PUBLISHED,
        &read_sql(&leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Text,
        ],
        &[&id, &class, &value_name],
        deadline,
    )
    .await;
    match rows {
        Ok(rows) => match first_row(rows) {
            Some(row) => published_of_row(&row, id, codec),
            None => Ok(ReadWorkflowPublishedValueOutcome::RunNotFound),
        },
        Err(failure) if is_undefined_table(&failure) => {
            Ok(ReadWorkflowPublishedValueOutcome::MissingLeaf {
                leaf_name: leaves.runs,
            })
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

/// The outcome that the read's row gives.
fn published_of_row(
    row: &Row,
    workflow_run_id: Uuid,
    codec: Option<&dyn ValueCodec>,
) -> Result<ReadWorkflowPublishedValueOutcome, PublishedValueError> {
    let Some(value_name_id) = column::<Option<i32>>(row, "value_name_id")? else {
        return Ok(ReadWorkflowPublishedValueOutcome::ValueNameNotDeclared);
    };
    let Some(step_seq) = column::<Option<i32>>(row, "step_seq")? else {
        return Ok(ReadWorkflowPublishedValueOutcome::NotPublishedYet);
    };
    let kind_code: Option<i16> = column(row, "step_kind")?;
    let stored: Option<Vec<u8>> = column(row, "stored_value")?;
    let (Some(kind_code), Some(stored)) = (kind_code, stored) else {
        return Err(contract(&format!(
            "workflow run {workflow_run_id} published step {step_seq} with no step or value row"
        ))
        .into());
    };
    let root: Uuid = column(row, "root_workflow_run_id")?;
    let context = CodecContext::new(stored_role(workflow_run_id, step_seq, kind_code)?, root);
    let value = match decode_stored_bytes(codec, &stored, &context) {
        Ok(plain) => PublishedValueData::Decoded(plain),
        Err(ValueCodecError::Erased(erased)) => PublishedValueData::Erased(erased),
        Err(error) => return Err(PublishedValueError::Codec(error)),
    };
    Ok(ReadWorkflowPublishedValueOutcome::Found(
        WorkflowPublishedValue {
            workflow_run_id,
            value_name_id,
            step_seq,
            value,
        },
    ))
}

/// The codec role under which a step of kind `kind_code` stored the value
/// that it published: a recorded published value, a signal wait's payload,
/// or the output of a task or a child step. Errors: any other kind, which
/// publishes no value (a contract error).
fn stored_role(
    workflow_run_id: Uuid,
    step_seq: i32,
    kind_code: i16,
) -> Result<CodecRole, BrokerError> {
    let Some(kind) = DurableStepKind::from_db_code(kind_code) else {
        return Err(contract(&format!(
            "workflow run {workflow_run_id} step {step_seq} has the unknown kind {kind_code}"
        )));
    };
    match kind {
        DurableStepKind::PublishedValue => Ok(CodecRole::PublishedValue),
        DurableStepKind::SignalWait => Ok(CodecRole::SignalPayload),
        DurableStepKind::QueuedTask
        | DurableStepKind::InlineTask
        | DurableStepKind::DatabaseTask
        | DurableStepKind::ChildWorkflow => Ok(CodecRole::Output),
        DurableStepKind::Sleep
        | DurableStepKind::RecordedCommand
        | DurableStepKind::RecordedValue
        | DurableStepKind::SignalReply
        | DurableStepKind::RecordedRead
        | DurableStepKind::SignalOrStart
        | DurableStepKind::WaitFirst
        | DurableStepKind::WaitAll
        | DurableStepKind::StopSteps
        | DurableStepKind::Signal
        | DurableStepKind::JoinNode
        | DurableStepKind::Send
        | DurableStepKind::Start => Err(contract(&format!(
            "workflow run {workflow_run_id} published step {step_seq} of kind {}, which \
             publishes no value",
            kind.label()
        ))),
    }
}

fn contract(reason: &str) -> BrokerError {
    BrokerError::HistoryReadContract(format!("{READ_WORKFLOW_PUBLISHED}: {reason}"))
}

fn column<'r, T: tokio_postgres::types::FromSql<'r>>(
    row: &'r Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::RowDecode(crate::broker::core_rows::RowDecodeError::Column {
            statement: READ_WORKFLOW_PUBLISHED,
            column: name,
            cause,
        })
    })
}
