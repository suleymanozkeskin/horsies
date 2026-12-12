//! The end of a workflow run with its run hooks, in one transaction.
//!
//! `horsies_end_workflow_run` writes the end. The run hooks of the run's
//! version start in the same transaction, right after it, so the end and its
//! hook runs commit together. The plan (the version's hook list and the facts
//! of its targets) is read before the end function, so the end function can
//! take the limit key locks of limited targets with its own, in ascending
//! second key, before its first in-flight row.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    column, first_row, one_row, query_in, query_unnamed_in, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::WorkflowRunState;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::args_merge::{decode_step_error_envelope, is_step_error_envelope};
use crate::workflow_engine::durable::lookup_error_code_id_in;
use crate::workflow_engine::hooks::model::{
    DeclaredEndHooks, EndHookList, HookOwnerRun, HookStartReport, HookSubject,
};
use crate::workflow_engine::hooks::start::{start_end_hooks_in, HookStartInput};
use crate::workflow_engine::hooks::targets::{read_hook_targets_in, HookTargets};
use crate::workflow_engine::signals::workflow_run_leaves_in;

static READ_VERSION_HOOKS: TypedStatement = TypedStatement::new(
    "end_hooks_read_version_hooks",
    "SELECT hook_target_ids, wake_up_priority FROM horsies.horsies_workflow_versions \
     WHERE workflow_version_id = $1",
    &[ParameterType::Int4],
);

static END_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_end_workflow_run",
    "SELECT write_status, ended_at \
     FROM horsies.horsies_end_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, \
                                   $16)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Bytea,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Bool,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
    ],
);

/// The run hooks of one run, read before its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunHookPlan {
    pub owner: HookOwnerRun,
    pub workflow_version_id: i32,
    pub hooks: DeclaredEndHooks,
    pub targets: HookTargets,
}

impl RunHookPlan {
    /// The `(run_limit_id, key_digest)` locks that the run hooks need.
    pub(crate) fn limit_keys(&self) -> Vec<(i32, Uuid)> {
        self.targets.limit_keys(self.owner.run.workflow_run_id)
    }

    /// The route pairs `(route_id, priority)` that the run hooks write.
    pub(crate) fn route_pairs(&self) -> Vec<(i32, i16)> {
        self.targets.route_pairs(self.owner.wake_up_priority)
    }

    /// Starts the run hooks. The caller wrote the run's end in this
    /// transaction and holds the limit key locks of [`Self::limit_keys`].
    pub(crate) async fn start_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<HookStartReport, BrokerError> {
        let list: &EndHookList = match &self.hooks {
            DeclaredEndHooks::NoHooks => return Ok(HookStartReport::default()),
            DeclaredEndHooks::Listed(list) => list,
        };
        let input = HookStartInput {
            owner: &self.owner,
            subject: HookSubject::RunEnd,
            list,
            targets: &self.targets,
            now,
        };
        start_end_hooks_in(tx, log, input, deadline).await
    }
}

/// The facts of a run that its hook starts need.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunFacts {
    root_workflow_run_id: Uuid,
    depth: i16,
    workflow_version_id: i32,
    ended_at: Option<DateTime<Utc>>,
}

async fn read_run_facts_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<RunFacts>, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT root_workflow_run_id, depth, workflow_version_id, ended_at FROM horsies.{} \
         WHERE id = $1 AND retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_hooks_read_run_facts",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some(RunFacts {
        root_workflow_run_id: facts_column(&row, "root_workflow_run_id"),
        depth: facts_column(&row, "depth"),
        workflow_version_id: facts_column(&row, "workflow_version_id"),
        ended_at: facts_column(&row, "ended_at"),
    }))
}

/// Reads the run hook plan of `run`. `None`: the run has no row (its range was
/// dropped, or no such run).
pub(crate) async fn read_run_hook_plan_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<RunHookPlan>, BrokerError> {
    let Some(facts) = read_run_facts_in(tx, log, run, deadline).await? else {
        return Ok(None);
    };
    let version_id = facts.workflow_version_id;
    let bound = READ_VERSION_HOOKS.bind().value(&version_id).finish();
    let version_row = one_row(
        query_in(tx, log, &bound, deadline).await?,
        &READ_VERSION_HOOKS,
    )?;
    let stored: Option<Vec<i32>> = column(&version_row, &READ_VERSION_HOOKS, "hook_target_ids")?;
    let priority: i16 = column(&version_row, &READ_VERSION_HOOKS, "wake_up_priority")?;
    let shown = stored.clone();
    let hooks = DeclaredEndHooks::from_stored(stored).unwrap_or_else(|cause| {
        panic!(
            "workflow version {version_id}: stored run hook list {shown:?}: {cause}, outside its \
             CHECK"
        )
    });
    let targets = match &hooks {
        DeclaredEndHooks::NoHooks => HookTargets::default(),
        DeclaredEndHooks::Listed(list) => {
            read_hook_targets_in(tx, log, list.targets(), deadline).await?
        }
    };
    let owner = HookOwnerRun {
        run,
        root_workflow_run_id: facts.root_workflow_run_id,
        depth: facts.depth,
        wake_up_priority: priority,
    };
    Ok(Some(RunHookPlan {
        owner,
        workflow_version_id: version_id,
        hooks,
        targets,
    }))
}

/// One column of the run facts row: the statement names its type.
fn facts_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row tokio_postgres::Row,
    name: &'static str,
) -> T {
    row.try_get(name)
        .unwrap_or_else(|cause| panic!("end hooks: run facts row column {name}: {cause}"))
}

/// The wake-up that ends the run, or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndingWakeUp {
    NoWakeUp,
    Claimed { worker_id: i32, generation: i64 },
}

/// Who takes the limit key locks that the end needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndLimitLocks {
    /// The end function takes the run's own key and its run hooks' keys.
    TakenByTheEnd,
    /// The caller took the run's own key and its run hooks' keys already.
    HeldByTheCaller,
}

/// One end of a workflow run: the arguments of `horsies_end_workflow_run`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkflowRunEnd {
    pub run: WorkflowRunLocation,
    pub end_state: WorkflowRunState,
    pub wake_up: EndingWakeUp,
    pub steps_recorded: i32,
    pub result_or_error: Option<Vec<u8>>,
    pub ending_task_policy: Option<i16>,
    pub ending_cause: i16,
    pub operator_reason: Option<String>,
    pub event_data: Option<Vec<u8>>,
    pub limit_locks: EndLimitLocks,
}

/// What the end wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WorkflowRunEndWrite {
    /// The run ended in this transaction, and its run hooks started.
    Ended {
        ended_at: DateTime<Utc>,
        hooks: HookStartReport,
    },
    /// The run had ended before, in this state or in another one.
    AlreadyEnded { same_state: bool },
    /// The wake-up's claim is no longer current.
    LostClaim,
    /// The run has no row.
    RunAbsent,
}

/// Ends `end.run` and starts its run hooks, in `tx`. It does not commit.
pub(crate) async fn end_workflow_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    deadline: WorkDeadline,
) -> Result<WorkflowRunEndWrite, BrokerError> {
    let Some(plan) = read_run_hook_plan_in(tx, log, end.run, deadline).await? else {
        return Ok(WorkflowRunEndWrite::RunAbsent);
    };
    end_workflow_run_with_plan_in(tx, log, end, &plan, deadline).await
}

/// As [`end_workflow_run_in`], with the plan that the caller read before it
/// took the plan's limit key locks ([`EndLimitLocks::HeldByTheCaller`]).
pub(crate) async fn end_workflow_run_with_plan_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<WorkflowRunEndWrite, BrokerError> {
    assert!(
        plan.owner.run == end.run,
        "the run hook plan of run {} was given for the end of run {}",
        plan.owner.run.workflow_run_id,
        end.run.workflow_run_id
    );
    let (status, ended_at) = call_end_function_in(tx, log, end, plan, deadline).await?;
    match (status.as_str(), ended_at) {
        ("ENDED", Some(ended_at)) => {
            confirm_version_in(tx, log, plan, deadline).await?;
            let hooks = plan.start_in(tx, log, ended_at, deadline).await?;
            Ok(WorkflowRunEndWrite::Ended { ended_at, hooks })
        }
        ("ALREADY_ENDED", _) => Ok(WorkflowRunEndWrite::AlreadyEnded { same_state: true }),
        ("ALREADY_ENDED_OTHER_STATE", _) => {
            Ok(WorkflowRunEndWrite::AlreadyEnded { same_state: false })
        }
        ("LOST_CLAIM", _) => Ok(WorkflowRunEndWrite::LostClaim),
        ("RUN_ABSENT", _) => Ok(WorkflowRunEndWrite::RunAbsent),
        (other, found_at) => panic!(
            "horsies_end_workflow_run answered {other:?} with ended_at {found_at:?} for run {}, \
             outside its answers",
            end.run.workflow_run_id
        ),
    }
}

/// The data of the end event of `end`: the data that the caller gave; or,
/// for a failed run whose error is an envelope with an error code of its
/// code, the id of that code (4 bytes), so that the feed event of the end
/// carries the code; otherwise none. The error is the one that the end
/// gives, or, when it gives none, the one that the run stored when it
/// entered its ending. The code is registered in `horsies_error_codes` in
/// `tx` when it is new.
///
/// Errors: [`BrokerError`] for a statement that failed, and
/// [`BrokerError::HistoryReadContract`] for a stored error that has the
/// envelope header and does not decode.
async fn end_event_data_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, BrokerError> {
    if let Some(data) = &end.event_data {
        return Ok(Some(data.clone()));
    }
    if end.end_state != WorkflowRunState::Failed {
        return Ok(None);
    }
    let error = match &end.result_or_error {
        Some(given) => Some(given.clone()),
        None => read_stored_run_error_in(tx, log, end.run, deadline).await?,
    };
    let envelope = match &error {
        Some(bytes) if is_step_error_envelope(bytes) => bytes,
        Some(_) | None => return Ok(None),
    };
    let decoded = decode_step_error_envelope(envelope).map_err(|cause| {
        BrokerError::HistoryReadContract(format!(
            "the stored error of the failed workflow run {} does not decode: {cause}",
            end.run.workflow_run_id
        ))
    })?;
    let id = lookup_error_code_id_in(tx, log, &decoded.code, deadline).await?;
    Ok(Some(id.to_be_bytes().to_vec()))
}

/// The `result_or_error` that the run row of `run` holds now: the error that
/// a run stored when it entered its ending. `None`: the run has no row or
/// stores nothing. Reads only.
async fn read_stored_run_error_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT result_or_error FROM horsies.{} WHERE id = $1 AND retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_hooks_read_stored_run_error",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(row
        .try_get("result_or_error")
        .unwrap_or_else(|cause| panic!("end hooks: stored run error column: {cause}")))
}

async fn call_end_function_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<(String, Option<DateTime<Utc>>), BrokerError> {
    let (worker_id, generation) = match end.wake_up {
        EndingWakeUp::NoWakeUp => (None, None),
        EndingWakeUp::Claimed {
            worker_id,
            generation,
        } => (Some(worker_id), Some(generation)),
    };
    let keys = plan.limit_keys();
    let limit_ids: Vec<i32> = keys.iter().map(|key| key.0).collect();
    let digests: Vec<Uuid> = keys.iter().map(|key| key.1).collect();
    let routes = plan.route_pairs();
    let route_ids: Vec<i32> = routes.iter().map(|pair| pair.0).collect();
    let route_priorities: Vec<i16> = routes.iter().map(|pair| pair.1).collect();
    let already_held = matches!(end.limit_locks, EndLimitLocks::HeldByTheCaller);
    let end_state = end.end_state.to_db_code();
    let event_data = end_event_data_in(tx, log, end, deadline).await?;
    let bound = END_WORKFLOW_RUN
        .bind()
        .value(&end.run.workflow_run_id)
        .value(&end.run.retention_class_id)
        .value(&end_state)
        .value(&worker_id)
        .value(&generation)
        .value(&end.steps_recorded)
        .value(&end.result_or_error)
        .value(&end.ending_task_policy)
        .value(&end.ending_cause)
        .value(&end.operator_reason)
        .value(&event_data)
        .value(&already_held)
        .value(&limit_ids)
        .value(&digests)
        .value(&route_ids)
        .value(&route_priorities)
        .finish();
    let row = one_row(
        query_in(tx, log, &bound, deadline).await?,
        &END_WORKFLOW_RUN,
    )?;
    let status: String = column(&row, &END_WORKFLOW_RUN, "write_status")?;
    let ended_at: Option<DateTime<Utc>> = column(&row, &END_WORKFLOW_RUN, "ended_at")?;
    Ok((status, ended_at))
}

/// The run ended with the version that the plan read: the end holds the run
/// row now, and a version move between the plan read and the end would start
/// the hooks of another version. A difference is a defect of the caller's
/// fence: the transaction ends with nothing written.
async fn confirm_version_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let Some(confirmed) = read_run_facts_in(tx, log, plan.owner.run, deadline).await? else {
        panic!(
            "run {} has no row right after this transaction wrote its end",
            plan.owner.run.workflow_run_id
        );
    };
    assert!(
        confirmed.workflow_version_id == plan.workflow_version_id,
        "run {} ended with version {} but its run hooks were read from version {}",
        plan.owner.run.workflow_run_id,
        confirmed.workflow_version_id,
        plan.workflow_version_id
    );
    Ok(())
}

/// Starts the run hooks of `plan`'s run, which a statement of this transaction
/// ended (the refusal of a run at its limit arrival ends it inside the arrival
/// function). The caller holds the plan's limit key locks.
pub(crate) async fn start_run_hooks_of_ended_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<HookStartReport, BrokerError> {
    let run = plan.owner.run.workflow_run_id;
    let Some(facts) = read_run_facts_in(tx, log, plan.owner.run, deadline).await? else {
        panic!("run {run} has no row right after this transaction wrote its end");
    };
    let Some(ended_at) = facts.ended_at else {
        panic!("run {run} is not ended where this transaction reported its end");
    };
    confirm_version_in(tx, log, plan, deadline).await?;
    plan.start_in(tx, log, ended_at, deadline).await
}

/// The owner facts of `run` for its step hooks: its tree, depth and its
/// version's wake-up priority. `None`: the run has no row.
pub(crate) async fn read_hook_owner_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<HookOwnerRun>, BrokerError> {
    let Some(facts) = read_run_facts_in(tx, log, run, deadline).await? else {
        return Ok(None);
    };
    let bound = READ_VERSION_HOOKS
        .bind()
        .value(&facts.workflow_version_id)
        .finish();
    let version_row = one_row(
        query_in(tx, log, &bound, deadline).await?,
        &READ_VERSION_HOOKS,
    )?;
    Ok(Some(HookOwnerRun {
        run,
        root_workflow_run_id: facts.root_workflow_run_id,
        depth: facts.depth,
        wake_up_priority: column(&version_row, &READ_VERSION_HOOKS, "wake_up_priority")?,
    }))
}
