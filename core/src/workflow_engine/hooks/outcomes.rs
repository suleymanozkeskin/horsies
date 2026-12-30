//! What each run hook of a workflow run did, for a view of the run.
//!
//! One entry per hook that the version of the run declares, in hook index
//! order: the hook starts at the end of the run, it started its run, or it
//! started none and the run holds the event 'end hook not started' with the
//! cause. At most three statements for every run, in the transaction of the
//! caller. Reads only.

use std::collections::{BTreeMap, HashSet};

use uuid::Uuid;

use crate::broker::core_rows::{query_in, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::hooks::ids::{hook_task_run_id, hook_workflow_run_id};
use crate::workflow_engine::hooks::model::{HookIndex, HookOwnerRun, HookRun, HookSubject};
use crate::workflow_engine::signals::WorkflowRunLeaves;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;

const DECLARED_HOOKS: &str = "end_hook_outcomes_declared";
const NOT_STARTED_EVENTS: &str = "end_hook_outcomes_not_started";

static STARTED_RUNS: TypedStatement = TypedStatement::new(
    "end_hook_outcomes_started",
    "SELECT t.id FROM perennial.perennial_task_runs t \
     WHERE t.id = ANY($1::uuid[]) AND t.retention_class_id = $2 \
     UNION ALL \
     SELECT w.id FROM perennial.perennial_workflow_runs w \
     WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2",
    &[ParameterType::UuidArray, ParameterType::Int2],
);

/// The definition that a hook names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HookTargetName {
    Task { name: String },
    WorkflowVersion { name: String, version: i16 },
}

/// What one run hook did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunHookOutcome {
    /// The run has not ended: the hook starts at its end.
    StartsAtTheEnd,
    Started(HookRun),
    NotStarted(HookNotStartedCause),
    /// The run ended, and neither a hook run nor an event says what the hook
    /// did.
    NotRecorded,
}

/// One run hook of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunHook {
    pub index: HookIndex,
    pub target: HookTargetName,
    pub outcome: RunHookOutcome,
}

/// The hooks that the version of a run declares, and the facts of the run
/// that make the ids of its hook runs.
struct DeclaredRunHooks {
    owner: HookOwnerRun,
    ended: bool,
    hooks: Vec<(HookIndex, HookTargetName)>,
}

/// Reads what each run hook of the run at `location` did. Empty: the version
/// of the run declares no hook, or the run has no row.
///
/// Errors: a failed statement, or a stored row that does not decode.
pub(crate) async fn read_run_hook_outcomes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Vec<RunHook>, BrokerError> {
    let Some(declared) = declared_hooks_in(tx, log, leaves, location, deadline).await? else {
        return Ok(Vec::new());
    };
    if !declared.ended {
        return Ok(with_outcomes(declared.hooks, |_, _| {
            RunHookOutcome::StartsAtTheEnd
        }));
    }
    let owner = declared.owner;
    let ids: Vec<Uuid> = declared
        .hooks
        .iter()
        .map(|(index, target)| id_of(run_of(&owner, *index, target)))
        .collect();
    let started = started_runs_in(tx, log, &ids, location, deadline).await?;
    let causes = match started.len() == declared.hooks.len() {
        true => BTreeMap::new(),
        false => not_started_causes_in(tx, log, leaves, location, deadline).await?,
    };
    Ok(with_outcomes(declared.hooks, |index, target| {
        let run = run_of(&owner, index, target);
        match (started.contains(&id_of(run)), causes.get(&index.get())) {
            (true, _) => RunHookOutcome::Started(run),
            (false, Some(cause)) => RunHookOutcome::NotStarted(*cause),
            (false, None) => RunHookOutcome::NotRecorded,
        }
    }))
}

fn with_outcomes(
    hooks: Vec<(HookIndex, HookTargetName)>,
    outcome_of: impl Fn(HookIndex, &HookTargetName) -> RunHookOutcome,
) -> Vec<RunHook> {
    hooks
        .into_iter()
        .map(|(index, target)| RunHook {
            index,
            outcome: outcome_of(index, &target),
            target,
        })
        .collect()
}

/// The run that the hook `index` of `owner` starts. Pure.
fn run_of(owner: &HookOwnerRun, index: HookIndex, target: &HookTargetName) -> HookRun {
    match target {
        HookTargetName::Task { .. } => {
            HookRun::Task(hook_task_run_id(owner, HookSubject::RunEnd, index))
        }
        HookTargetName::WorkflowVersion { .. } => {
            HookRun::Workflow(hook_workflow_run_id(owner, HookSubject::RunEnd, index))
        }
    }
}

const fn id_of(run: HookRun) -> Uuid {
    match run {
        HookRun::Task(id) | HookRun::Workflow(id) => id,
    }
}

/// The declared hooks of a run. `None`: its version declares none, or the run
/// has no row.
async fn declared_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<DeclaredRunHooks>, BrokerError> {
    let sql = format!(
        "SELECT r.root_workflow_run_id, r.depth, r.ended_at IS NOT NULL AS ended, \
                r.run_trace_id, r.run_span_id, \
                v.wake_up_priority, declared.place::int2 AS hook_index, \
                tn.name AS task_name, wf.name AS workflow_name, wv.version AS workflow_version \
         FROM perennial.{} r \
         JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
         CROSS JOIN LATERAL unnest(v.hook_target_ids) WITH ORDINALITY \
           AS declared(hook_target_id, place) \
         JOIN perennial.perennial_hook_targets t ON t.hook_target_id = declared.hook_target_id \
         LEFT JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN perennial.perennial_workflow_versions wv \
           ON wv.workflow_version_id = t.workflow_version_id \
         LEFT JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE r.id = $1 AND r.retention_class_id = $2 \
         ORDER BY declared.place",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        DECLARED_HOOKS,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let owner = HookOwnerRun {
        run: location,
        root_workflow_run_id: value(first, DECLARED_HOOKS, "root_workflow_run_id")?,
        depth: value(first, DECLARED_HOOKS, "depth")?,
        wake_up_priority: value(first, DECLARED_HOOKS, "wake_up_priority")?,
        run_trace_id: value(first, DECLARED_HOOKS, "run_trace_id")?,
        run_span_id: value(first, DECLARED_HOOKS, "run_span_id")?,
    };
    let ended = value(first, DECLARED_HOOKS, "ended")?;
    let hooks = rows
        .iter()
        .map(declared_hook)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(DeclaredRunHooks {
        owner,
        ended,
        hooks,
    }))
}

fn declared_hook(row: &Row) -> Result<(HookIndex, HookTargetName), BrokerError> {
    let index = hook_index(value(row, DECLARED_HOOKS, "hook_index")?, DECLARED_HOOKS)?;
    let task: Option<String> = value(row, DECLARED_HOOKS, "task_name")?;
    let workflow: Option<String> = value(row, DECLARED_HOOKS, "workflow_name")?;
    let version: Option<i16> = value(row, DECLARED_HOOKS, "workflow_version")?;
    let target = match (task, workflow, version) {
        (Some(name), None, None) => HookTargetName::Task { name },
        (None, Some(name), Some(version)) => HookTargetName::WorkflowVersion { name, version },
        (task, workflow, version) => {
            return Err(shape(
                DECLARED_HOOKS,
                format!(
                    "hook {} names the task {task:?} and the workflow {workflow:?} version \
                     {version:?}, not one of the two",
                    index.get()
                ),
            ))
        }
    };
    Ok((index, target))
}

/// Which of the hook runs `ids` have a row.
async fn started_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    ids: &[Uuid],
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<HashSet<Uuid>, BrokerError> {
    let ids = ids.to_vec();
    let statement = STARTED_RUNS
        .bind()
        .value(&ids)
        .value(&location.retention_class_id)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    rows.iter()
        .map(|row| value(row, STARTED_RUNS.name(), "id"))
        .collect()
}

/// The causes of the run hooks that started no run, by their hook index.
async fn not_started_causes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<BTreeMap<i16, HookNotStartedCause>, BrokerError> {
    let sql = format!(
        "SELECT e.code, e.data FROM perennial.{} e \
         WHERE e.workflow_run_id = $1 AND e.retention_class_id = $2 AND e.kind = $3 \
           AND e.step_seq IS NULL",
        leaves.events
    );
    let kind = WorkflowEventKind::EndHookNotStarted.to_db_code();
    let rows = query_unnamed_in(
        tx,
        log,
        NOT_STARTED_EVENTS,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[
            &location.workflow_run_id,
            &location.retention_class_id,
            &kind,
        ],
        deadline,
    )
    .await?;
    rows.iter()
        .map(|row| {
            let code: i16 = value(row, NOT_STARTED_EVENTS, "code")?;
            let cause = HookNotStartedCause::from_db_code(code)
                .ok_or_else(|| shape(NOT_STARTED_EVENTS, format!("unknown hook cause {code}")))?;
            let data: Vec<u8> = value(row, NOT_STARTED_EVENTS, "data")?;
            let stored = <[u8; 2]>::try_from(data.as_slice())
                .map(i16::from_be_bytes)
                .map_err(|_| {
                    shape(
                        NOT_STARTED_EVENTS,
                        format!("the hook index has {} bytes, not 2", data.len()),
                    )
                })?;
            let index = hook_index(stored, NOT_STARTED_EVENTS)?;
            Ok((index.get(), cause))
        })
        .collect()
}

fn hook_index(stored: i16, statement: &'static str) -> Result<HookIndex, BrokerError> {
    HookIndex::from_stored(stored).map_err(|cause| shape(statement, cause.to_string()))
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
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
