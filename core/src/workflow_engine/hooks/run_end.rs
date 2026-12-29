//! The end of a workflow run with its run hooks, in one transaction.
//!
//! `perennial_end_workflow_run` writes the end. The run hooks of the run's
//! version start in the same transaction, right after it, so the end and its
//! hook runs commit together. The plan (the version's hook list and the facts
//! of its targets) is read before the end function, so the end function can
//! take the limit key locks of limited targets with its own, in ascending
//! second key, before its first in-flight row.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, first_row, one_row, query_in, query_leaf_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{hold_leaf_read, WorkflowRunLocation};
use crate::catalog::WorkflowRunState;
use crate::db::read_ahead::AheadRead;
use crate::db::{ParameterType, StatementFailure, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::args_merge::{decode_step_error_envelope, is_step_error_envelope};
use crate::workflow_engine::durable::{lookup_error_code_id_in, stored_error_code_of};
use crate::workflow_engine::hooks::model::{
    DeclaredEndHooks, EndHookList, HookOwnerRun, HookStartReport, HookSubject,
};
use crate::workflow_engine::hooks::read::stored_hook_list;
use crate::workflow_engine::hooks::start::{start_end_hooks_in, HookStartInput};
use crate::workflow_engine::hooks::targets::{read_hook_targets_in, HookTargets};
use crate::workflow_engine::signals::workflow_run_leaves_in;

static READ_VERSION_HOOKS: TypedStatement = TypedStatement::new(
    "end_hooks_read_version_hooks",
    "SELECT hook_target_ids, wake_up_priority FROM perennial.perennial_workflow_versions \
     WHERE workflow_version_id = $1",
    &[ParameterType::Int4],
);

static END_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_end_workflow_run",
    "SELECT write_status, ended_at \
     FROM perennial.perennial_end_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, \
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
    run_trace_id: Uuid,
    run_span_id: i64,
}

/// The parameters of [`run_facts_sql`]: the run and its retention class.
const RUN_FACTS_PARAMETERS: [ParameterType; 2] = [ParameterType::Uuid, ParameterType::Int2];

/// The read of the facts of the run `$1` of the class `$2` in `run_leaf`. Pure.
fn run_facts_sql(run_leaf: &str) -> String {
    format!(
        "SELECT root_workflow_run_id, depth, workflow_version_id, ended_at, run_trace_id, \
                run_span_id \
         FROM perennial.{run_leaf} WHERE id = $1 AND retention_class_id = $2"
    )
}

/// The statements that [`read_hook_owner_in`] sends for `run`, whose row is in `run_leaf` and
/// whose version is `workflow_version_id`, in their order, for a transaction that reads them
/// ahead.
pub(crate) fn hook_owner_reads<'v>(
    run: &'v WorkflowRunLocation,
    run_leaf: &'v &'v str,
    workflow_version_id: &'v i32,
) -> [AheadRead<'v>; 3] {
    [
        hold_leaf_read(run_leaf),
        AheadRead::of_leaf(
            RUN_FACTS_STATEMENT,
            run_facts_sql(run_leaf),
            &RUN_FACTS_PARAMETERS,
            vec![&run.workflow_run_id, &run.retention_class_id],
        ),
        AheadRead::of(
            &READ_VERSION_HOOKS
                .bind()
                .value(workflow_version_id)
                .finish(),
        ),
    ]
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
    let sql = run_facts_sql(&leaves.run);
    let rows = query_leaf_in(
        tx,
        log,
        RUN_FACTS_STATEMENT,
        &sql,
        &RUN_FACTS_PARAMETERS,
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some(RunFacts {
        root_workflow_run_id: facts_column(&row, "root_workflow_run_id")?,
        depth: facts_column(&row, "depth")?,
        workflow_version_id: facts_column(&row, "workflow_version_id")?,
        ended_at: facts_column(&row, "ended_at")?,
        run_trace_id: facts_column(&row, "run_trace_id")?,
        run_span_id: facts_column(&row, "run_span_id")?,
    }))
}

/// Reads the run hook plan of `run`. `None`: the run has no row (its range was
/// dropped, or no such run).
///
/// Errors: a failed statement; a stored hook list or a target that breaks its
/// contract ([`BrokerError::ReadContract`]).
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
    let hooks = stored_hook_list(&format!("workflow version {version_id}"), stored)?;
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
        run_trace_id: facts.run_trace_id,
        run_span_id: facts.run_span_id,
    };
    Ok(Some(RunHookPlan {
        owner,
        workflow_version_id: version_id,
        hooks,
        targets,
    }))
}

/// The name of the read of the run facts in logs and decode errors.
const RUN_FACTS_STATEMENT: &str = "end_hooks_read_run_facts";

/// One column of the run facts row: the statement names its type.
fn facts_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row tokio_postgres::Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: RUN_FACTS_STATEMENT,
        column,
        cause,
    })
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

/// One end of a workflow run: the arguments of `perennial_end_workflow_run`.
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
///
/// Panics (a defect of the caller): the plan of another run.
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
    tx.watch_spans(end.run.workflow_run_id, end.run.retention_class_id);
    match call_end_function_in(tx, log, end, plan, deadline).await? {
        EndWriteOutcome::Ended(ended_at) => {
            confirm_version_in(tx, log, plan, deadline).await?;
            let hooks = plan.start_in(tx, log, ended_at, deadline).await?;
            Ok(WorkflowRunEndWrite::Ended { ended_at, hooks })
        }
        EndWriteOutcome::AlreadyEnded { same_state } => {
            Ok(WorkflowRunEndWrite::AlreadyEnded { same_state })
        }
        EndWriteOutcome::LostClaim => Ok(WorkflowRunEndWrite::LostClaim),
        EndWriteOutcome::RunAbsent => Ok(WorkflowRunEndWrite::RunAbsent),
    }
}

/// The data of the end event of `end`: the data that the caller gave; or,
/// for a failed run whose stored error is an envelope with an error code of
/// its code, the id of that code (4 bytes), so that the feed event of the end
/// carries the code; otherwise none. The code is registered in
/// `perennial_error_codes` in `tx` when it is new.
///
/// Errors: [`BrokerError`] for a statement that failed, and
/// [`BrokerError::ReadContract`] for a stored error that has the envelope
/// header and does not decode.
async fn end_event_data_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, BrokerError> {
    if let Some(data) = &end.event_data {
        return Ok(Some(data.clone()));
    }
    let failed = end.end_state == WorkflowRunState::Failed;
    let envelope = match (&end.result_or_error, failed) {
        (Some(bytes), true) if is_step_error_envelope(bytes) => bytes,
        _ => return Ok(None),
    };
    let run = format!("the failed workflow run {}", end.run.workflow_run_id);
    let decoded = decode_step_error_envelope(envelope)
        .map_err(|cause| ContractBreach::does_not_decode(format!("the error of {run}"), cause))?;
    let code = stored_error_code_of(&decoded.code, &run)?;
    let id = lookup_error_code_id_in(tx, log, &code, deadline).await?;
    Ok(Some(id.to_be_bytes().to_vec()))
}

/// The SQLSTATE that `perennial_end_workflow_run` raises for an end to cancelled
/// or expired that names no ending cause on a run that is not ending. Nothing of
/// the call is written.
pub(crate) const ENDING_CAUSE_MISSING_SQLSTATE: &str = "22H01";

/// Whether the server refused the end with [`ENDING_CAUSE_MISSING_SQLSTATE`].
fn is_ending_cause_missing(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            cause.server_error().code().code() == ENDING_CAUSE_MISSING_SQLSTATE
        }
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

#[derive(Debug, Clone, Copy)]
enum EndWriteOutcome {
    Ended(DateTime<Utc>),
    AlreadyEnded { same_state: bool },
    LostClaim,
    RunAbsent,
}

async fn call_end_function_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<EndWriteOutcome, BrokerError> {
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
    let rows = match query_in(tx, log, &bound, deadline).await {
        Ok(rows) => rows,
        Err(failure) if is_ending_cause_missing(&failure) => {
            return Err(BrokerError::EndingCauseMissing {
                workflow_run_id: end.run.workflow_run_id,
                end_state: end.end_state,
            });
        }
        Err(failure) => return Err(BrokerError::Statement(failure)),
    };
    let row = one_row(rows, &END_WORKFLOW_RUN)?;
    let status: &str = column(&row, &END_WORKFLOW_RUN, "write_status")?;
    let ended_at: Option<DateTime<Utc>> = column(&row, &END_WORKFLOW_RUN, "ended_at")?;
    match (status, ended_at) {
        ("ENDED", Some(ended_at)) => Ok(EndWriteOutcome::Ended(ended_at)),
        ("ALREADY_ENDED", _) => Ok(EndWriteOutcome::AlreadyEnded { same_state: true }),
        ("ALREADY_ENDED_OTHER_STATE", _) => Ok(EndWriteOutcome::AlreadyEnded { same_state: false }),
        ("LOST_CLAIM", _) => Ok(EndWriteOutcome::LostClaim),
        ("RUN_ABSENT", _) => Ok(EndWriteOutcome::RunAbsent),
        (other, found_at) => Err(ContractBreach::impossible(
            format!("the end of workflow run {}", end.run.workflow_run_id),
            format!("perennial_end_workflow_run answered {other:?} with the end time {found_at:?}"),
        )
        .into()),
    }
}

/// Checks that the run ended with the version from which `plan` read its hooks. Pure.
fn check_version_matches(plan: &RunHookPlan, ended_version_id: i32) -> Result<(), BrokerError> {
    match ended_version_id == plan.workflow_version_id {
        true => Ok(()),
        false => Err(ContractBreach::impossible(
            ended_run(plan),
            format!(
                "it ended with the version {ended_version_id} and its hooks were read from the \
                 version {}",
                plan.workflow_version_id
            ),
        )
        .into()),
    }
}

/// The run ended with the version that the plan read: the end holds the run
/// row now, and a version move between the plan read and the end would start
/// the hooks of another version.
///
/// Errors: a failed statement; no run row, or another version
/// ([`BrokerError::ReadContract`]). The caller rolls back, so nothing is written.
async fn confirm_version_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let confirmed = read_ended_run_facts_in(tx, log, plan, deadline).await?;
    check_version_matches(plan, confirmed.workflow_version_id)
}

/// The run of `plan`, which this transaction ended, as the subject of a breach.
/// Pure.
fn ended_run(plan: &RunHookPlan) -> String {
    format!("workflow run {}", plan.owner.run.workflow_run_id)
}

/// The facts of the run of `plan`, which this transaction ended.
///
/// Errors: a failed statement; no run row ([`BrokerError::ReadContract`]).
async fn read_ended_run_facts_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<RunFacts, BrokerError> {
    let facts = read_run_facts_in(tx, log, plan.owner.run, deadline).await?;
    let place = "perennial_workflow_runs, right after this transaction wrote its end";
    Ok(facts.ok_or_else(|| ContractBreach::row_missing(ended_run(plan), place))?)
}

/// Starts the run hooks of `plan`'s run, which a statement of this transaction
/// ended (the refusal of a run at its limit arrival ends it inside the arrival
/// function). The caller holds the plan's limit key locks.
///
/// Errors: a failed statement; a run that has no row, no end time or another
/// version ([`BrokerError::ReadContract`]). The caller rolls back.
pub(crate) async fn start_run_hooks_of_ended_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    plan: &RunHookPlan,
    deadline: WorkDeadline,
) -> Result<HookStartReport, BrokerError> {
    let facts = read_ended_run_facts_in(tx, log, plan, deadline).await?;
    let ended_at = facts.ended_at.ok_or_else(|| {
        ContractBreach::fact_missing(ended_run(plan), "end time after a statement ended it")
    })?;
    check_version_matches(plan, facts.workflow_version_id)?;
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
        run_trace_id: facts.run_trace_id,
        run_span_id: facts.run_span_id,
    }))
}
