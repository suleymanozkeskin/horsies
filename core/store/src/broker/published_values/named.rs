//! The published values of one run, each with its name, for a view of the run.
//!
//! The reads load the stored form of a value only when it has at most the
//! bytes that the caller asks for. Of a larger value they give the size. They
//! decode nothing: the caller decodes each value on its own, so one value that
//! the codec of the app refuses does not hide the others. They need no worker
//! and write nothing.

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

use super::workflow_run::{
    publishing_step_joins, stored_role, PUBLISHED_STEP_VALUE, PUBLISHED_WORK_WITHOUT_END,
};
use super::{decode_col, resolve_leaf_on, PUBLISHED_CHECKOUT_TAG};
use crate::broker::claims::is_undefined_table;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, query_unnamed_in, read_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::{codec_root_of_task_run_on, CodecRootRead};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::signals::WorkflowRunLeaves;
use perennial_core_db::db::{CorePool, ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, CodecRoot};

const LIST_TASK_VALUES: &str = "published_values_list_task_run";
const LIST_WORKFLOW_VALUES: &str = "published_values_list_workflow_run";

/// The stored form of a published value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredPublishedForm {
    /// The stored bytes, and the codec context that reads them.
    Loaded {
        stored: Vec<u8>,
        context: CodecContext,
    },
    /// The stored form has `stored_bytes` bytes, more than the caller asked
    /// for. The read did not load it.
    AboveAskedSize { stored_bytes: usize },
    /// The end row of the task run `task_run_id`, which held the value, is gone.
    WorkEndGone { task_run_id: Uuid },
}

/// The latest value that a run published under one name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedPublishedValue {
    pub name: String,
    /// 1 at the first publish of the name, + 1 at each later publish.
    pub publish_count: i32,
    pub published_at: DateTime<Utc>,
    pub form: StoredPublishedForm,
}

/// What the list of the published values of a task run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPublishedValueList {
    /// The values in the order of their names. Empty: the run published none.
    Listed(Vec<NamedPublishedValue>),
    /// A leaf of the run does not exist (`42P01`): the run has no record.
    MissingLeaf { leaf_name: String },
}

/// Lists the published values of the task run `task_run_id`, with the stored
/// form of each value of at most `stored_bytes_maximum` bytes.
///
/// Errors: a failed checkout or statement; a stored row that does not decode,
/// or a run whose owner has no row (a contract error).
pub async fn list_task_published_values(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    stored_bytes_maximum: usize,
) -> Result<TaskPublishedValueList, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PUBLISHED_CHECKOUT_TAG, deadline).await?;
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        "perennial_task_run_published_values",
        task_run_id,
        retention_class_id,
        deadline,
    )
    .await?;
    let rows = match read_unnamed_on(
        &mut conn,
        log,
        LIST_TASK_VALUES,
        &task_values_sql(&leaf_name),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &task_run_id,
            &retention_class_id,
            &size_bound(stored_bytes_maximum),
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(TaskPublishedValueList::MissingLeaf { leaf_name });
        }
        Err(failure) => return Err(failure.into()),
    };
    if rows.is_empty() {
        return Ok(TaskPublishedValueList::Listed(Vec::new()));
    }
    let root = match codec_root_of_task_run_on(
        &mut conn,
        log,
        task_run_id,
        retention_class_id,
        None,
        deadline,
    )
    .await?
    {
        CodecRootRead::Root(root) => root,
        CodecRootRead::LeafMissing { leaf_name } => {
            return Ok(TaskPublishedValueList::MissingLeaf { leaf_name });
        }
    };
    let context = CodecContext::new(CodecRole::PublishedValue, root);
    let values = rows
        .iter()
        .map(|row| named_value(row, LIST_TASK_VALUES, context))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(TaskPublishedValueList::Listed(values))
}

/// Lists the published values of the workflow run at `location`, whose tree
/// has the codec root `root`, in the order of their names, with the stored
/// form of each value of at most `stored_bytes_maximum` bytes. One statement
/// in the transaction of the caller.
///
/// Errors: a failed statement; a stored row that does not decode, or a
/// published step with no value (a contract error).
pub async fn list_workflow_published_values_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    root: CodecRoot,
    stored_bytes_maximum: usize,
    deadline: WorkDeadline,
) -> Result<Vec<NamedPublishedValue>, BrokerError> {
    let rows = query_unnamed_in(
        tx,
        log,
        LIST_WORKFLOW_VALUES,
        &workflow_values_sql(leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &location.workflow_run_id,
            &location.retention_class_id,
            &size_bound(stored_bytes_maximum),
        ],
        deadline,
    )
    .await?;
    rows.iter()
        .map(|row| {
            let step_seq: i32 = decode_col(row, LIST_WORKFLOW_VALUES, "step_seq")?;
            let step_kind: Option<i16> = decode_col(row, LIST_WORKFLOW_VALUES, "step_kind")?;
            let step_kind = step_kind.ok_or_else(|| {
                contract(format!(
                    "workflow run {} published step {step_seq}, which has no row",
                    location.workflow_run_id
                ))
            })?;
            let step = format!(
                "step {step_seq} of workflow run {}",
                location.workflow_run_id
            );
            let role = stored_role(&step, step_kind)?;
            named_value(row, LIST_WORKFLOW_VALUES, CodecContext::new(role, root))
        })
        .collect()
}

/// The bound that a statement compares with `octet_length`, an `int4`: every
/// stored form is within a larger bound.
fn size_bound(stored_bytes_maximum: usize) -> i32 {
    i32::try_from(stored_bytes_maximum).unwrap_or(i32::MAX)
}

fn task_values_sql(values_leaf: &str) -> String {
    format!(
        "SELECT vn.name, pv.publish_count, pv.published_at, NULL::uuid AS work_without_end, \
                octet_length(pv.value) AS stored_bytes, \
                CASE WHEN octet_length(pv.value) <= $3 THEN pv.value END AS stored_value \
         FROM perennial.{values_leaf} pv \
         JOIN perennial.perennial_value_names vn ON vn.value_name_id = pv.value_name_id \
         WHERE pv.task_run_id = $1 AND pv.retention_class_id = $2 \
         ORDER BY vn.name"
    )
}

fn workflow_values_sql(leaves: &WorkflowRunLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT v.name, v.publish_count, v.published_at, v.step_seq, v.step_kind, \
                v.work_without_end, octet_length(v.value) AS stored_bytes, \
                CASE WHEN octet_length(v.value) <= $3 THEN v.value END AS stored_value \
         FROM (SELECT vn.name, pv.publish_count, pv.set_at AS published_at, pv.step_seq, \
                      s.kind AS step_kind, {PUBLISHED_STEP_VALUE} AS value, \
                      {PUBLISHED_WORK_WITHOUT_END} AS work_without_end \
               FROM perennial.{published} pv \
               JOIN perennial.perennial_value_names vn ON vn.value_name_id = pv.value_name_id \
               {publishing_step} \
               WHERE pv.workflow_run_id = $1 AND pv.retention_class_id = $2) v \
         ORDER BY v.name",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_task_run_ends", &leaves.task_ends),
            ("perennial_workflow_run_steps", &leaves.steps),
            ("perennial_workflow_run_signals", &leaves.signals),
            ("perennial_workflow_run_published_values", &leaves.published),
        ]),
        published = leaves.published,
        publishing_step = publishing_step_joins(&leaves.task_ends, &leaves.steps, &leaves.signals),
    )
}

/// The value of one row of either list, whose stored form `context` reads.
fn named_value(
    row: &Row,
    statement: &'static str,
    context: CodecContext,
) -> Result<NamedPublishedValue, BrokerError> {
    let name: String = decode_col(row, statement, "name")?;
    let stored: Option<Vec<u8>> = decode_col(row, statement, "stored_value")?;
    let stored_bytes: Option<i32> = decode_col(row, statement, "stored_bytes")?;
    let work_without_end: Option<Uuid> = decode_col(row, statement, "work_without_end")?;
    let form = match (work_without_end, stored, stored_bytes) {
        (Some(task_run_id), _, _) => StoredPublishedForm::WorkEndGone { task_run_id },
        (None, Some(stored), _) => StoredPublishedForm::Loaded { stored, context },
        (None, None, Some(bytes)) => StoredPublishedForm::AboveAskedSize {
            stored_bytes: usize::try_from(bytes)
                .map_err(|_| contract(format!("the value {name:?} has {bytes} stored bytes")))?,
        },
        (None, None, None) => {
            return Err(contract(format!(
                "the published value {name:?} has no stored form"
            )))
        }
    };
    Ok(NamedPublishedValue {
        name,
        publish_count: decode_col(row, statement, "publish_count")?,
        published_at: decode_col(row, statement, "published_at")?,
        form,
    })
}

fn contract(reason: String) -> BrokerError {
    ContractBreach::impossible("a stored published value", reason).into()
}
