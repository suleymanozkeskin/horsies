//! The reads that give a task run its codec root.
//!
//! The rule is [`crate::core::value_codec::value_tree_root`]. A task run row
//! holds two of its three terms: its owning workflow run
//! (`workflow_run_id`) and its rerun chain root. The third term, the root
//! workflow run of the owning workflow run, is a column of the workflow run
//! row. This module reads the two rows and applies the rule. It never guesses
//! a root from the owning workflow run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{query_unnamed_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::value_codec::{value_tree_root, CodecRoot};
use crate::db::{ParameterType, PooledConnection, WorkDeadline};

/// The name of the statement that reads the tree facts of a task run.
pub(crate) const TASK_RUN_TREE_FACTS_STATEMENT: &str = "value_tree_root_task_run_facts";

/// The name of the statement that reads the root of a workflow run.
pub(crate) const WORKFLOW_RUN_ROOT_STATEMENT: &str = "value_tree_root_workflow_run";

/// The columns of a task run row that decide its codec root, besides its
/// own id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskRunTreeFacts {
    /// The workflow run that owns the task run (origins 4, 5, 6).
    pub workflow_run_id: Option<Uuid>,
    /// The first task run of the rerun chain (origin 3).
    pub rerun_root_task_run_id: Option<Uuid>,
    /// The step of the owning workflow run that the task run is the work of
    /// (origin 4).
    pub step_seq: Option<i32>,
}

/// The answer of [`read_task_run_tree_root_on`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TreeRootRead {
    /// The codec root of the task run.
    Root(CodecRoot),
    /// The leaf of the task run exists and holds no row of it.
    RunMissing,
    /// A leaf that the read needs does not exist.
    LeafMissing { leaf_name: String },
    /// The task run names an owning workflow run, and the leaf of the
    /// workflow run holds no row of it.
    OwnerMissing { workflow_run_id: Uuid },
}

/// The leaf-named read of the tree facts of one task run. Names both primary
/// key columns.
pub(crate) fn task_run_tree_facts_sql(task_runs_leaf: &str) -> String {
    format!(
        "SELECT t.workflow_run_id, t.rerun_root_task_run_id, t.step_seq \
         FROM horsies.{task_runs_leaf} t \
         WHERE t.id = $1 AND t.retention_class_id = $2"
    )
}

/// The leaf-named read of the root of one workflow run. Names both primary
/// key columns.
pub(crate) fn workflow_run_root_sql(workflow_runs_leaf: &str) -> String {
    format!(
        "SELECT w.root_workflow_run_id \
         FROM horsies.{workflow_runs_leaf} w \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// The codec root of a task run whose facts are known and whose owning
/// workflow run has the root `owner_root` (`None` when it has no owner). Pure.
pub(crate) fn root_of_task_run(
    task_run_id: Uuid,
    facts: TaskRunTreeFacts,
    owner_root: Option<Uuid>,
) -> CodecRoot {
    value_tree_root(owner_root, facts.rerun_root_task_run_id, task_run_id)
}

fn decode_uuid_option(
    row: &crate::db::Row,
    statement: &'static str,
    column: &'static str,
) -> Result<Option<Uuid>, BrokerError> {
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
    })
}

/// The retention class `meta` of `retention_class_id`, or the contract error
/// of an unregistered class.
async fn class_meta_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<crate::broker::claims::RetentionClassMeta, BrokerError> {
    let metas = load_retention_classes_on(conn, log, &[retention_class_id], deadline).await?;
    metas.get(&retention_class_id).copied().ok_or_else(|| {
        BrokerError::HistoryReadContract(format!(
            "retention_class_id {retention_class_id} not registered in horsies_retention_classes"
        ))
    })
}

/// The answer of the read of the tree facts of one task run.
enum FactsRead {
    Facts(TaskRunTreeFacts),
    RunMissing,
    LeafMissing { leaf_name: String },
}

/// Reads the tree facts of the task run row on `conn`, in the leaf `task_runs_leaf`.
async fn read_tree_facts_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    task_runs_leaf: &str,
    deadline: WorkDeadline,
) -> Result<FactsRead, BrokerError> {
    let rows = match query_unnamed_on(
        conn,
        log,
        TASK_RUN_TREE_FACTS_STATEMENT,
        &task_run_tree_facts_sql(task_runs_leaf),
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(FactsRead::LeafMissing {
                leaf_name: task_runs_leaf.to_owned(),
            });
        }
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    let Some(row) = rows.first() else {
        return Ok(FactsRead::RunMissing);
    };
    Ok(FactsRead::Facts(TaskRunTreeFacts {
        workflow_run_id: decode_uuid_option(row, TASK_RUN_TREE_FACTS_STATEMENT, "workflow_run_id")?,
        rerun_root_task_run_id: decode_uuid_option(
            row,
            TASK_RUN_TREE_FACTS_STATEMENT,
            "rerun_root_task_run_id",
        )?,
        step_seq: row.try_get("step_seq").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: TASK_RUN_TREE_FACTS_STATEMENT,
                column: "step_seq",
                cause,
            })
        })?,
    }))
}

/// The answer of the read of the root of one owning workflow run.
enum OwnerRootRead {
    Root(Option<Uuid>),
    OwnerMissing,
    LeafMissing { leaf_name: String },
}

/// Reads the root of the workflow run `workflow_run_id` on `conn`, in the leaf
/// `workflow_runs_leaf`.
async fn read_owner_root_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    workflow_runs_leaf: &str,
    deadline: WorkDeadline,
) -> Result<OwnerRootRead, BrokerError> {
    let rows = match query_unnamed_on(
        conn,
        log,
        WORKFLOW_RUN_ROOT_STATEMENT,
        &workflow_run_root_sql(workflow_runs_leaf),
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(OwnerRootRead::LeafMissing {
                leaf_name: workflow_runs_leaf.to_owned(),
            });
        }
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    let Some(row) = rows.first() else {
        return Ok(OwnerRootRead::OwnerMissing);
    };
    let root = decode_uuid_option(row, WORKFLOW_RUN_ROOT_STATEMENT, "root_workflow_run_id")?;
    Ok(OwnerRootRead::Root(root))
}

/// Reads the codec root of one task run on `conn`: its task run row, then,
/// for a run that a workflow run owns, the row of that workflow run.
///
/// Read only. It reads at most two statements and no more. It never
/// answers with the owning workflow run as the root.
pub(crate) async fn read_task_run_tree_root_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<TreeRootRead, BrokerError> {
    let meta = class_meta_on(conn, log, retention_class_id, deadline).await?;
    let task_runs_leaf =
        retention_leaf_name("horsies_task_runs", task_run_id, retention_class_id, meta)?;
    let facts = match read_tree_facts_on(
        conn,
        log,
        task_run_id,
        retention_class_id,
        &task_runs_leaf,
        deadline,
    )
    .await?
    {
        FactsRead::Facts(facts) => facts,
        FactsRead::RunMissing => return Ok(TreeRootRead::RunMissing),
        FactsRead::LeafMissing { leaf_name } => return Ok(TreeRootRead::LeafMissing { leaf_name }),
    };
    let Some(workflow_run_id) = facts.workflow_run_id else {
        return Ok(TreeRootRead::Root(root_of_task_run(
            task_run_id,
            facts,
            None,
        )));
    };
    let workflow_runs_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;
    match read_owner_root_on(
        conn,
        log,
        workflow_run_id,
        retention_class_id,
        &workflow_runs_leaf,
        deadline,
    )
    .await?
    {
        OwnerRootRead::Root(owner_root) => Ok(TreeRootRead::Root(root_of_task_run(
            task_run_id,
            facts,
            owner_root,
        ))),
        OwnerRootRead::OwnerMissing => Ok(TreeRootRead::OwnerMissing { workflow_run_id }),
        OwnerRootRead::LeafMissing { leaf_name } => Ok(TreeRootRead::LeafMissing { leaf_name }),
    }
}

/// The answer of [`codec_root_of_task_run_on`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CodecRootRead {
    /// The codec root of the task run.
    Root(CodecRoot),
    /// A leaf that the read needs does not exist: the task run is outside the
    /// covered ranges.
    LeafMissing { leaf_name: String },
}

/// The codec root to use for a value of one task run: `supplied` when the
/// caller names a root, or else the root that [`read_task_run_tree_root_on`]
/// reads.
///
/// Errors: a task run or an owning workflow run that the stored data names
/// has no row. That is a defect of the stored data (`HistoryReadContract`);
/// the codec root is never replaced by the run's own id.
pub(crate) async fn codec_root_of_task_run_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    supplied: Option<CodecRoot>,
    deadline: WorkDeadline,
) -> Result<CodecRootRead, BrokerError> {
    if let Some(root) = supplied {
        return Ok(CodecRootRead::Root(root));
    }
    match read_task_run_tree_root_on(conn, log, task_run_id, retention_class_id, deadline).await? {
        TreeRootRead::Root(root) => Ok(CodecRootRead::Root(root)),
        TreeRootRead::LeafMissing { leaf_name } => Ok(CodecRootRead::LeafMissing { leaf_name }),
        TreeRootRead::RunMissing => Err(BrokerError::HistoryReadContract(format!(
            "task run {task_run_id} has a stored value and no task run row"
        ))),
        TreeRootRead::OwnerMissing { workflow_run_id } => {
            Err(BrokerError::HistoryReadContract(format!(
                "task run {task_run_id} names workflow run {workflow_run_id}, which has no row"
            )))
        }
    }
}

/// The codec root of the task run `task_run_id` whose own row holds `facts`:
/// no read for a run that no workflow run owns, one read of the owning
/// workflow run otherwise.
///
/// Errors: an owning workflow run with no row, or with no leaf, is a defect
/// of the stored data (`HistoryReadContract`).
pub(crate) async fn owner_root_of_facts_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    meta: crate::broker::claims::RetentionClassMeta,
    facts: TaskRunTreeFacts,
    deadline: WorkDeadline,
) -> Result<CodecRoot, BrokerError> {
    let Some(workflow_run_id) = facts.workflow_run_id else {
        return Ok(root_of_task_run(task_run_id, facts, None));
    };
    let workflow_runs_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;
    match read_owner_root_on(
        conn,
        log,
        workflow_run_id,
        retention_class_id,
        &workflow_runs_leaf,
        deadline,
    )
    .await?
    {
        OwnerRootRead::Root(owner_root) => Ok(root_of_task_run(task_run_id, facts, owner_root)),
        OwnerRootRead::OwnerMissing => Err(BrokerError::HistoryReadContract(format!(
            "task run {task_run_id} names workflow run {workflow_run_id}, which has no row in {workflow_runs_leaf}"
        ))),
        OwnerRootRead::LeafMissing { leaf_name } => Err(BrokerError::HistoryReadContract(format!(
            "task run {task_run_id} names workflow run {workflow_run_id}, whose leaf {leaf_name} does not exist"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    #[test]
    fn a_task_run_of_a_workflow_tree_has_the_root_workflow_run_of_the_tree() {
        let facts = TaskRunTreeFacts {
            workflow_run_id: Some(id(2)),
            rerun_root_task_run_id: None,
            step_seq: None,
        };
        assert_eq!(
            root_of_task_run(id(1), facts, Some(id(3))),
            CodecRoot::workflow_run(id(3))
        );
    }

    #[test]
    fn a_rerun_task_run_has_the_first_task_run_of_its_chain() {
        let facts = TaskRunTreeFacts {
            workflow_run_id: None,
            rerun_root_task_run_id: Some(id(4)),
            step_seq: None,
        };
        assert_eq!(
            root_of_task_run(id(1), facts, None),
            CodecRoot::task_run(id(4))
        );
    }

    #[test]
    fn a_top_level_task_run_is_its_own_root() {
        let facts = TaskRunTreeFacts {
            workflow_run_id: None,
            rerun_root_task_run_id: None,
            step_seq: None,
        };
        assert_eq!(
            root_of_task_run(id(1), facts, None),
            CodecRoot::task_run(id(1))
        );
    }
}
