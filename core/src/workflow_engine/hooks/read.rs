//! The read `end_hooks`: the runs that the end hooks of a run, or of one of
//! its steps, started.
//!
//! One snapshot: the subject's row (the run, or the step with its hook list
//! from the step row or the shape), whether the subject ended, then one probe
//! by primary key per hook at its fixed id (at most `HOOKS_PER_SUBJECT_MAXIMUM`
//! probes). A hook that started no run (the depth limit, a full `REFUSE`
//! limit, a task target that a later deploy made a database step task) has no
//! run to list. Reads only.

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, StepSelector, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::workflow_engine::graph_runtime::load_graph_shape_in;
use crate::workflow_engine::hooks::ids::{hook_task_run_id, hook_workflow_run_id};
use crate::workflow_engine::hooks::model::{DeclaredEndHooks, HookOwnerRun, HookRun, HookSubject};
use crate::workflow_engine::hooks::targets::{read_hook_targets_in, HookTarget, HookTargets};
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};

static READ_CHECKOUT: TypedStatement =
    TypedStatement::new("end_hooks_read_checkout", "SELECT 1", &[]);

static READ_VERSION_FACTS: TypedStatement = TypedStatement::new(
    "end_hooks_read_version_facts",
    "SELECT hook_target_ids, wake_up_priority FROM perennial.perennial_workflow_versions \
     WHERE workflow_version_id = $1",
    &[ParameterType::Int4],
);

static PROBE_TASK_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_read_probe_task_run",
    "SELECT 1 FROM perennial.perennial_task_runs WHERE id = $1 AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static PROBE_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_read_probe_workflow_run",
    "SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1 AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

/// Whose hooks the read lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndHooksSubject {
    /// The run hooks of the run.
    Run,
    /// The step hooks of one step: the stored step number, or a graph node id.
    Step(StepSelector),
}

/// The answer of the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndHooksRead {
    /// The subject ended: the runs that its hooks started, in hook index order.
    Started(Vec<HookRun>),
    /// The subject has not ended, so its hooks have not started.
    SubjectNotEnded,
    /// A durable function run has no step of this number yet.
    StepNotRecordedYet,
    /// The graph has no such node.
    StepNotInGraph,
    /// A node id names a step of a durable function run, which has none.
    NodeIdOnDurableFunctionRun,
    /// The graph run has not built its shape yet.
    GraphNotBuiltYet,
    /// The run has no row.
    Absent(WorkflowAbsenceReason),
}

/// A read that did not answer.
#[derive(Debug, thiserror::Error)]
pub enum EndHooksReadError {
    /// A statement failed; nothing was read.
    #[error(transparent)]
    Database(#[from] BrokerError),
}

/// Reads the runs that the end hooks of `subject` of `run` started.
pub async fn read_end_hooks(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    subject: &EndHooksSubject,
) -> Result<EndHooksRead, EndHooksReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let look = read_in(&mut tx, log, run, subject, deadline).await;
    roll_back(tx, deadline).await?;
    let leaf = match look? {
        HooksLook::Read(answer) => return Ok(answer),
        HooksLook::NoRun(leaf) => leaf,
    };
    // The range is read after the look, in a newer snapshot: a drop by retention shows.
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let reason = classify_absent_run_in(&mut tx, log, absent(run), leaf, deadline).await;
    roll_back(tx, deadline).await?;
    Ok(EndHooksRead::Absent(reason?))
}

/// What the look at the rows of a run found.
enum HooksLook {
    Read(EndHooksRead),
    /// The run has no row; its leaf is there or not.
    NoRun(LeafPresence),
}

/// The run row facts that the read needs.
struct RunRow {
    root: Uuid,
    depth: i16,
    version_id: i32,
    form: i16,
    build_stage: Option<i16>,
    shape_id: Option<i32>,
    ended: bool,
    run_trace_id: Uuid,
    run_span_id: i64,
}

async fn read_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    subject: &EndHooksSubject,
    deadline: WorkDeadline,
) -> Result<HooksLook, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(HooksLook::NoRun(LeafPresence::Missing));
    };
    let Some(row) = read_run_row_in(tx, log, &leaves, run, deadline).await? else {
        return Ok(HooksLook::NoRun(LeafPresence::Present));
    };
    let version = version_row(
        query_in(
            tx,
            log,
            &READ_VERSION_FACTS.bind().value(&row.version_id).finish(),
            deadline,
        )
        .await?,
        row.version_id,
    )?;
    let owner = HookOwnerRun {
        run,
        root_workflow_run_id: row.root,
        depth: row.depth,
        wake_up_priority: column(&version, &READ_VERSION_FACTS, "wake_up_priority")?,
        run_trace_id: row.run_trace_id,
        run_span_id: row.run_span_id,
    };
    let found = match subject {
        EndHooksSubject::Run => {
            let stored: Option<Vec<i32>> =
                column(&version, &READ_VERSION_FACTS, "hook_target_ids")?;
            let hooks = stored_hook_list(&format!("workflow version {}", row.version_id), stored)?;
            SubjectHooks::Ended(HookSubject::RunEnd, hooks).unless_open(row.ended)
        }
        EndHooksSubject::Step(selector) => {
            step_hooks_in(tx, log, &leaves, run, &row, selector, deadline).await?
        }
    };
    match found {
        SubjectHooks::Answer(answer) => Ok(HooksLook::Read(answer)),
        SubjectHooks::Ended(subject, hooks) => {
            let runs = started_runs_in(tx, log, &owner, subject, &hooks, deadline).await?;
            Ok(HooksLook::Read(EndHooksRead::Started(runs)))
        }
    }
}

fn absent(run: WorkflowRunLocation) -> (Uuid, i16) {
    (run.workflow_run_id, run.retention_class_id)
}

/// The subject's hooks when it ended, or the answer that ends the read.
enum SubjectHooks {
    Ended(HookSubject, DeclaredEndHooks),
    Answer(EndHooksRead),
}

impl SubjectHooks {
    fn unless_open(self, ended: bool) -> Self {
        if ended {
            self
        } else {
            Self::Answer(EndHooksRead::SubjectNotEnded)
        }
    }
}

/// The hooks of the stored `hook_target_ids` column of `owner` (a workflow
/// version or a step), which its CHECK keeps at 1 to
/// `HOOKS_PER_SUBJECT_MAXIMUM` ids from the target id sequence. Pure.
///
/// Errors: a list outside that CHECK.
pub(crate) fn stored_hook_list(
    owner: &str,
    stored: Option<Vec<i32>>,
) -> Result<DeclaredEndHooks, ContractBreach> {
    DeclaredEndHooks::from_stored(stored).map_err(|cause| {
        ContractBreach::does_not_decode(format!("the end hook list of {owner}"), cause)
    })
}

/// The row of a run's version, which no path deletes.
///
/// Errors: no row.
fn version_row(rows: Vec<Row>, version_id: i32) -> Result<Row, ContractBreach> {
    first_row(rows).ok_or_else(|| {
        ContractBreach::row_missing(
            format!("workflow version {version_id} of a run"),
            "perennial_workflow_versions",
        )
    })
}

/// The names of the two row reads in logs and decode errors.
const RUN_ROW_STATEMENT: &str = "end_hooks_read_run_row";
const STEP_ROW_STATEMENT: &str = "end_hooks_read_step_row";

async fn read_run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<RunRow>, BrokerError> {
    let sql = format!(
        "SELECT root_workflow_run_id, depth, workflow_version_id, form, build_stage, shape_id, \
                (ended_at IS NOT NULL) AS ended, run_trace_id, run_span_id \
         FROM perennial.{} WHERE id = $1 AND retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        RUN_ROW_STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some(RunRow {
        root: named_column(&row, RUN_ROW_STATEMENT, "root_workflow_run_id")?,
        depth: named_column(&row, RUN_ROW_STATEMENT, "depth")?,
        version_id: named_column(&row, RUN_ROW_STATEMENT, "workflow_version_id")?,
        form: named_column(&row, RUN_ROW_STATEMENT, "form")?,
        build_stage: named_column(&row, RUN_ROW_STATEMENT, "build_stage")?,
        shape_id: named_column(&row, RUN_ROW_STATEMENT, "shape_id")?,
        ended: named_column(&row, RUN_ROW_STATEMENT, "ended")?,
        run_trace_id: named_column(&row, RUN_ROW_STATEMENT, "run_trace_id")?,
        run_span_id: named_column(&row, RUN_ROW_STATEMENT, "run_span_id")?,
    }))
}

/// One column of a row of `statement`, which names its type.
fn named_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement,
        column,
        cause,
    })
}

async fn step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    row: &RunRow,
    selector: &StepSelector,
    deadline: WorkDeadline,
) -> Result<SubjectHooks, BrokerError> {
    let located = if row.form == 1 {
        graph_step_in(tx, log, row, selector, deadline).await?
    } else {
        match selector {
            StepSelector::ByNodeId(_) => {
                StepLocated::Answer(EndHooksRead::NodeIdOnDurableFunctionRun)
            }
            StepSelector::BySeq(seq) if *seq < 1 => {
                StepLocated::Answer(EndHooksRead::StepNotRecordedYet)
            }
            StepSelector::BySeq(seq) => StepLocated::Durable(*seq),
        }
    };
    let (step_seq, shape_hooks) = match located {
        StepLocated::Answer(answer) => return Ok(SubjectHooks::Answer(answer)),
        StepLocated::Graph(seq, hooks) => (seq, Some(hooks)),
        StepLocated::Durable(seq) => (seq, None),
    };
    let Some((ended, stored)) = read_step_row_in(tx, log, leaves, run, step_seq, deadline).await?
    else {
        let answer = match shape_hooks {
            Some(_) => EndHooksRead::SubjectNotEnded,
            None => EndHooksRead::StepNotRecordedYet,
        };
        return Ok(SubjectHooks::Answer(answer));
    };
    let hooks = match shape_hooks {
        Some(hooks) => hooks,
        None => {
            let step = format!("step {step_seq} of workflow run {}", run.workflow_run_id);
            stored_hook_list(&step, stored)?
        }
    };
    Ok(SubjectHooks::Ended(HookSubject::StepEnd { step_seq }, hooks).unless_open(ended))
}

/// Where a step selector points.
enum StepLocated {
    Graph(i32, DeclaredEndHooks),
    Durable(i32),
    Answer(EndHooksRead),
}

async fn graph_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    row: &RunRow,
    selector: &StepSelector,
    deadline: WorkDeadline,
) -> Result<StepLocated, BrokerError> {
    let (Some(1), Some(shape_id)) = (row.build_stage, row.shape_id) else {
        return Ok(StepLocated::Answer(EndHooksRead::GraphNotBuiltYet));
    };
    let Some(shape) = load_graph_shape_in(tx, log, shape_id, deadline).await? else {
        return Ok(StepLocated::Answer(EndHooksRead::GraphNotBuiltYet));
    };
    let node = match selector {
        StepSelector::ByNodeId(node_id) => shape.node_by_id(node_id),
        StepSelector::BySeq(seq) => shape.node(*seq),
    };
    let Some(node) = node else {
        return Ok(StepLocated::Answer(EndHooksRead::StepNotInGraph));
    };
    let hooks = shape_node_hooks(node.step_seq, &node.hook_target_ids)?;
    Ok(StepLocated::Graph(node.step_seq, hooks))
}

/// The hooks of a graph node: the build wrote its ids from a checked hook
/// list. Pure.
///
/// Errors: stored ids that are no hook list.
pub(crate) fn shape_node_hooks(
    step_seq: i32,
    stored: &[i32],
) -> Result<DeclaredEndHooks, ContractBreach> {
    let ids = stored
        .iter()
        .map(|id| crate::workflow_engine::hooks::model::HookTargetId::new(*id))
        .collect::<Result<Vec<_>, _>>()
        .and_then(DeclaredEndHooks::from_targets);
    ids.map_err(|cause| {
        ContractBreach::does_not_decode(
            format!("the end hook list of graph step {step_seq}"),
            cause,
        )
    })
}

async fn read_step_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<Option<(bool, Option<Vec<i32>>)>, BrokerError> {
    let sql = format!(
        "SELECT state IN (4, 5, 6, 7, 8) AS ended, hook_target_ids FROM perennial.{} \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
        leaves.steps
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STEP_ROW_STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&run.workflow_run_id, &step_seq, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let ended: bool = named_column(&row, STEP_ROW_STATEMENT, "ended")?;
    let stored: Option<Vec<i32>> = named_column(&row, STEP_ROW_STATEMENT, "hook_target_ids")?;
    Ok(Some((ended, stored)))
}

async fn started_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    owner: &HookOwnerRun,
    subject: HookSubject,
    hooks: &DeclaredEndHooks,
    deadline: WorkDeadline,
) -> Result<Vec<HookRun>, BrokerError> {
    let list = match hooks {
        DeclaredEndHooks::NoHooks => return Ok(Vec::new()),
        DeclaredEndHooks::Listed(list) => list,
    };
    let targets: HookTargets = read_hook_targets_in(tx, log, list.targets(), deadline).await?;
    let class = owner.run.retention_class_id;
    let mut runs = Vec::new();
    for (index, target_id) in list.indexed() {
        let (run, probe) = match targets.get(target_id) {
            // A task target that is a database step task now: an end before
            // that deploy may have started its hook task run.
            HookTarget::Task(_) | HookTarget::DatabaseStepTask => (
                HookRun::Task(hook_task_run_id(owner, subject, index)),
                &PROBE_TASK_RUN,
            ),
            HookTarget::Workflow(_) => (
                HookRun::Workflow(hook_workflow_run_id(owner, subject, index)),
                &PROBE_WORKFLOW_RUN,
            ),
        };
        let id = match run {
            HookRun::Task(id) | HookRun::Workflow(id) => id,
        };
        let rows = query_in(
            tx,
            log,
            &probe.bind().value(&id).value(&class).finish(),
            deadline,
        )
        .await?;
        if !rows.is_empty() {
            runs.push(run);
        }
    }
    Ok(runs)
}
