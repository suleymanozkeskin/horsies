//! The read of one published value of a workflow run (`app.published(ref,
//! value)` on a workflow run ref), in one statement and with no worker: the
//! run row, its workflow's declared value name, the run's published value
//! row (`perennial_workflow_run_published_values`) and the outcome of the step
//! that published it (a step's output, a recorded published value, or a
//! signal wait's payload). The value is decoded with the role of the step
//! that stored it, under the run's root.
//!
//! One statement reads the state of the run, its `state_change_seq`, the
//! `publish_count` of the value and the value: a check of the publish count and
//! the decode of the value use one snapshot.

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
use crate::broker::claims::{
    is_undefined_table, load_retention_classes_on, registered_class, retention_leaf_name,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, first_row, read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::step_value_home::{step_value_is_on_the_end_row, step_value_joins};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::stored_run::DurableStepKind;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};

/// The latest published value of one name of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowPublishedValue {
    pub workflow_run_id: Uuid,
    pub value_name_id: i32,
    /// The step whose outcome is the value.
    pub step_seq: i32,
    /// 1 at the first publish of the name, + 1 at each later publish: the token of a wait.
    pub publish_count: i32,
    pub value: PublishedValueData,
}

/// What one read of a published value of a run that exists found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunPublishedValue {
    /// The run's workflow declares no published value of this name.
    ValueNameNotDeclared,
    /// The name is declared and the run has not published it yet.
    NotPublishedYet,
    /// The value is published and its count is not past the count that the
    /// read was asked to pass: the value is not decoded.
    NotNewerThanToken { publish_count: i32 },
    /// The value is published with a count past the asked count.
    Past(WorkflowPublishedValue),
    /// The value is published with a count past the asked count, and the end row of the
    /// task run `task_run_id`, which held it, is gone.
    WorkEndGone { task_run_id: Uuid },
}

/// One read of a published value of a workflow run, with the state of the run at the same
/// snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowPublishedSnapshot {
    pub state: WorkflowRunState,
    pub state_change_seq: i32,
    pub published: RunPublishedValue,
}

/// The answer of [`read_workflow_published_snapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowPublishedSnapshotOutcome {
    Read(WorkflowPublishedSnapshot),
    /// The run's leaf holds no row of the run.
    RunNotFound,
    /// The run's leaf does not exist (`42P01`).
    MissingLeaf {
        leaf_name: String,
    },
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
    /// The run published the value, and the end row of the task run `task_run_id`, which
    /// held it, is gone.
    WorkEndGone {
        task_run_id: Uuid,
    },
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
    task_ends: String,
    runs: String,
    published: String,
    steps: String,
    signals: String,
}

/// The read over the leaves of the run: one row while the run exists, with
/// the value name's id when the workflow declares it, and the publishing
/// step, its kind and its stored value when the run published it.
fn read_sql(leaves: &RunLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT r.root_workflow_run_id, r.state, r.state_change_seq, vn.value_name_id, pv.step_seq, \
                pv.publish_count, s.kind AS step_kind, \
                {PUBLISHED_STEP_VALUE} AS stored_value, \
                {PUBLISHED_WORK_WITHOUT_END} AS work_without_end \
         FROM perennial.{runs} r \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         LEFT JOIN perennial.perennial_value_names vn \
           ON vn.owner_kind = 2 AND vn.workflow_id = wv.workflow_id AND vn.name = $3 \
         LEFT JOIN perennial.{published} pv \
           ON pv.workflow_run_id = r.id AND pv.value_name_id = vn.value_name_id \
          AND pv.retention_class_id = $2 \
         {publishing_step} \
         WHERE r.id = $1 AND r.retention_class_id = $2",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_task_run_ends", &leaves.task_ends),
            ("perennial_workflow_runs", &leaves.runs),
            ("perennial_workflow_run_steps", &leaves.steps),
            ("perennial_workflow_run_signals", &leaves.signals),
            ("perennial_workflow_run_published_values", &leaves.published),
        ]),
        runs = leaves.runs,
        published = leaves.published,
        publishing_step = publishing_step_joins(&leaves.task_ends, &leaves.steps, &leaves.signals),
    )
}

/// The stored value that a step published, from the joins of
/// [`publishing_step_joins`]. NULL: no row holds it.
pub(crate) const PUBLISHED_STEP_VALUE: &str = "coalesce(e.result, s.envelope, sg.payload)";

/// The task run of the step that published, when its end row holds the value and is gone;
/// NULL for every other step. A step publishes when it succeeds, so its end was stored.
pub(crate) const PUBLISHED_WORK_WITHOUT_END: &str = concat!(
    "CASE WHEN ",
    step_value_is_on_the_end_row!("s"),
    " AND e.outcome IS NULL THEN s.task_run_id END"
);

/// The joins from the published value row `pv` to the step `s` that published
/// it and to the parts of its value: the joins of [`step_value_joins`], and the
/// signal `sg` that the step took. The leaves are of the run `$1` in the class
/// `$2`. [`PUBLISHED_STEP_VALUE`] is the value.
pub(crate) fn publishing_step_joins(task_ends: &str, steps: &str, signals: &str) -> String {
    format!(
        "LEFT JOIN perennial.{steps} s \
           ON s.workflow_run_id = $1 AND s.step_seq = pv.step_seq AND s.retention_class_id = $2 \
         {step_value} \
         LEFT JOIN perennial.{signals} sg \
           ON sg.workflow_run_id = $1 AND sg.signal_seq = s.outcome_signal_seq \
          AND sg.retention_class_id = $2",
        step_value = step_value_joins(task_ends),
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
    let outcome = read_workflow_published_snapshot(pool, log, run, value_name, 0, codec).await?;
    Ok(match outcome {
        WorkflowPublishedSnapshotOutcome::Read(snapshot) => match snapshot.published {
            RunPublishedValue::Past(found) => ReadWorkflowPublishedValueOutcome::Found(found),
            RunPublishedValue::WorkEndGone { task_run_id } => {
                ReadWorkflowPublishedValueOutcome::WorkEndGone { task_run_id }
            }
            RunPublishedValue::ValueNameNotDeclared => {
                ReadWorkflowPublishedValueOutcome::ValueNameNotDeclared
            }
            RunPublishedValue::NotPublishedYet => {
                ReadWorkflowPublishedValueOutcome::NotPublishedYet
            }
            RunPublishedValue::NotNewerThanToken { publish_count } => {
                unreachable!("a published value has the count {publish_count}, which is not past 0")
            }
        },
        WorkflowPublishedSnapshotOutcome::RunNotFound => {
            ReadWorkflowPublishedValueOutcome::RunNotFound
        }
        WorkflowPublishedSnapshotOutcome::MissingLeaf { leaf_name } => {
            ReadWorkflowPublishedValueOutcome::MissingLeaf { leaf_name }
        }
    })
}

/// Reads the published value `value_name` of the workflow run `run` and the
/// state of the run in one statement. A value whose `publish_count` is not past
/// `after_publish_count` is not decoded ([`ReadWorkflowPublishedValueOutcome::NotNewerThanToken`]).
///
/// Errors: as [`read_workflow_published_value`].
pub async fn read_workflow_published_snapshot(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    value_name: &str,
    after_publish_count: i32,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowPublishedSnapshotOutcome, PublishedValueError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_WORKFLOW_PUBLISHED_CHECKOUT, deadline).await?;
    let class = run.retention_class_id;
    let classes = load_retention_classes_on(&mut conn, log, &[class], deadline).await?;
    let id = run.workflow_run_id;
    let meta = registered_class(&classes, class, format_args!("workflow run {id}"))?;
    let leaf = |table: &str| retention_leaf_name(table, id, class, meta);
    let leaves = RunLeaves {
        task_ends: leaf("perennial_task_run_ends")?,
        runs: leaf("perennial_workflow_runs")?,
        published: leaf("perennial_workflow_run_published_values")?,
        steps: leaf("perennial_workflow_run_steps")?,
        signals: leaf("perennial_workflow_run_signals")?,
    };
    let rows = read_unnamed_on(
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
            Some(row) => Ok(WorkflowPublishedSnapshotOutcome::Read(snapshot_of_row(
                &row,
                id,
                after_publish_count,
                codec,
            )?)),
            None => Ok(WorkflowPublishedSnapshotOutcome::RunNotFound),
        },
        Err(failure) if is_undefined_table(&failure) => {
            Ok(WorkflowPublishedSnapshotOutcome::MissingLeaf {
                leaf_name: leaves.runs,
            })
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

fn snapshot_of_row(
    row: &Row,
    workflow_run_id: Uuid,
    after_publish_count: i32,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowPublishedSnapshot, PublishedValueError> {
    let state_code: i16 = column(row, "state")?;
    let state = WorkflowRunState::from_db_code(state_code).ok_or_else(|| {
        let run = format!("workflow run {workflow_run_id}");
        ContractBreach::outside_its_set(run, "state", state_code)
    })?;
    Ok(WorkflowPublishedSnapshot {
        state,
        state_change_seq: column(row, "state_change_seq")?,
        published: published_of_row(row, workflow_run_id, after_publish_count, codec)?,
    })
}

/// The outcome that the read's row gives.
fn published_of_row(
    row: &Row,
    workflow_run_id: Uuid,
    after_publish_count: i32,
    codec: Option<&dyn ValueCodec>,
) -> Result<RunPublishedValue, PublishedValueError> {
    let Some(value_name_id) = column::<Option<i32>>(row, "value_name_id")? else {
        return Ok(RunPublishedValue::ValueNameNotDeclared);
    };
    let Some(step_seq) = column::<Option<i32>>(row, "step_seq")? else {
        return Ok(RunPublishedValue::NotPublishedYet);
    };
    let step = format!("the published step {step_seq} of workflow run {workflow_run_id}");
    let publish_count: i32 = column::<Option<i32>>(row, "publish_count")?
        .ok_or_else(|| ContractBreach::fact_missing(&step, "publish count"))?;
    if publish_count <= after_publish_count {
        return Ok(RunPublishedValue::NotNewerThanToken { publish_count });
    }
    if let Some(task_run_id) = column::<Option<Uuid>>(row, "work_without_end")? {
        return Ok(RunPublishedValue::WorkEndGone { task_run_id });
    }
    let kind_code: Option<i16> = column(row, "step_kind")?;
    let stored: Option<&[u8]> = column(row, "stored_value")?;
    let (Some(kind_code), Some(stored)) = (kind_code, stored) else {
        return Err(ContractBreach::fact_missing(&step, "step row, or it has no value").into());
    };
    let root: Uuid = column(row, "root_workflow_run_id")?;
    let context = CodecContext::new(
        stored_role(&step, kind_code)?,
        CodecRoot::workflow_run(root),
    );
    let value = match decode_stored_bytes(codec, stored, &context) {
        Ok(plain) => PublishedValueData::Decoded(plain),
        Err(ValueCodecError::Erased(erased)) => PublishedValueData::Erased(erased),
        Err(error) => return Err(PublishedValueError::Codec(error)),
    };
    Ok(RunPublishedValue::Past(WorkflowPublishedValue {
        workflow_run_id,
        value_name_id,
        step_seq,
        publish_count,
        value,
    }))
}

/// The codec role under which the step `step` of kind `kind_code` stored the
/// value that it published: a recorded published value, a signal wait's
/// payload, or the output of a task or a child step. Pure.
///
/// Errors: a kind outside its CHECK, or one that publishes no value.
pub(crate) fn stored_role(step: &str, kind_code: i16) -> Result<CodecRole, ContractBreach> {
    let Some(kind) = DurableStepKind::from_db_code(kind_code) else {
        return Err(ContractBreach::outside_its_set(step, "kind", kind_code));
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
        | DurableStepKind::Start => Err(ContractBreach::impossible(
            step,
            format!("its kind {} publishes no value", kind.label()),
        )),
    }
}

fn column<'r, T: tokio_postgres::types::FromSql<'r>>(
    row: &'r Row,
    name: &'static str,
) -> Result<T, BrokerError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement: READ_WORKFLOW_PUBLISHED,
            column: name,
            cause,
        })
    })
}
