//! The step hooks of a durable function run: the ids of the targets that a
//! step call declares (before the step's transaction), and, for the
//! transactions that end steps, the steps that are open with work, their hook
//! lists from their step rows, and the steps of those that a transaction
//! ended.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use crate::durable::replay::RecordedStepRow;
use crate::durable::{DurableBodyError, InvalidDurableCall};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{query_leaf_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::hooks::model::{
    DeclaredEndHooks, EndHookList, HookOwnerRun,
};
use perennial_core_store::workflow_engine::hooks::read::stored_hook_list;
use perennial_core_store::workflow_engine::hooks::run_end::read_hook_owner_in;
use perennial_core_store::workflow_engine::hooks::steps::StepHookPlan;
use perennial_core_store::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets, EndHookDeclarationRefusal, HookTargetCache, ResolveEndHooksError,
};
use perennial_core_store::workflow_engine::quarantine::{
    DetailTarget, QuarantineDetail, StepCallKind,
};
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

/// The step and the context call that declare end hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StepCall {
    pub step_seq: i32,
    /// The call that declares the hooks, for the quarantine detail.
    pub call: StepCallKind,
}

/// The ids of the end hooks that `step` declares, written as target rows on
/// first use. Runs before the step's transaction.
///
/// Errors: a target whose task or workflow version is not registered
/// quarantines the run with `END_HOOK_TARGET_NOT_IN_DEFINITIONS`; new targets
/// that would pass the maximum of target rows quarantine it with
/// `STEP_START_DEPLOYMENT_PROBLEM` and the cause
/// `END_HOOK_TARGET_MAXIMUM_REACHED` (in both, no step is written, so the next
/// wake-up after an unblock makes the call again); a declaration that cannot
/// be stored is an invalid call; a failed statement.
pub(crate) async fn resolve_step_end_hooks(
    pool: &CorePool,
    cache: &HookTargetCache,
    log: StatementLog,
    step: StepCall,
    declared: &[HookTargetSpec],
    deadline: WorkDeadline,
) -> Result<DeclaredEndHooks, DurableBodyError> {
    match resolve_end_hook_targets(pool, cache, log, declared, deadline).await {
        Ok(hooks) => Ok(hooks),
        Err(ResolveEndHooksError::Database(cause)) => Err(DurableBodyError::Broker(cause)),
        Err(ResolveEndHooksError::MaximumReached(_reached)) => Err(DurableBodyError::Quarantine(
            QuarantineDetail::StepStartDeploymentProblem {
                step_seq: step.step_seq,
                call: step.call,
                deploy_code: DeployCode::EndHookTargetMaximumReached,
            },
        )),
        Err(ResolveEndHooksError::Refused(refusal)) => match refusal {
            EndHookDeclarationRefusal::TargetNotRegistered { target, .. } => Err(
                DurableBodyError::Quarantine(QuarantineDetail::EndHookTargetNotInDefinitions {
                    step_seq: step.step_seq,
                    target: hook_detail_target(&target),
                }),
            ),
            refused @ EndHookDeclarationRefusal::TooManyHooks { .. } => Err(
                DurableBodyError::InvalidCall(InvalidDurableCall::EndHooksAboveMaximum {
                    detail: format!("step {}: {refused}", step.step_seq),
                }),
            ),
            refused @ EndHookDeclarationRefusal::InvalidDeadline { .. } => Err(
                DurableBodyError::InvalidCall(InvalidDurableCall::EndHookDeadlineRefused {
                    detail: format!("step {}: {refused}", step.step_seq),
                }),
            ),
            refused @ EndHookDeclarationRefusal::TaskTargetNotQueued { .. } => Err(
                DurableBodyError::InvalidCall(InvalidDurableCall::EndHookTargetNotQueuedTask {
                    detail: format!("step {}: {refused}", step.step_seq),
                }),
            ),
            refused @ EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField { .. } => Err(
                DurableBodyError::InvalidCall(InvalidDurableCall::EndHookTargetKeyedByInputField {
                    detail: format!("step {}: {refused}", step.step_seq),
                }),
            ),
        },
    }
}

/// The detail target of an end hook target. Pure.
pub(crate) fn hook_detail_target(target: &HookTargetSpec) -> DetailTarget {
    match target {
        HookTargetSpec::Task { task_name, .. } => DetailTarget::task(task_name),
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => DetailTarget::workflow_version(workflow_name, *version),
    }
}

/// The plan of the hooks of one step that a transaction ends, from a list
/// that the caller holds (a step whose row the transaction writes with its
/// end). Reads only; the caller takes the plan's limit key locks before its
/// first in-flight write.
///
/// Errors: as [`read_step_hook_plan_in`].
pub(crate) async fn read_declared_step_hook_plan_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    (step_seq, hooks): (i32, &DeclaredEndHooks),
    deadline: WorkDeadline,
) -> Result<StepHookPlan, BrokerError> {
    let mut lists = BTreeMap::new();
    match hooks {
        DeclaredEndHooks::NoHooks => {}
        DeclaredEndHooks::Listed(list) => {
            let _replaced = lists.insert(step_seq, list.clone());
        }
    }
    read_declared_step_hook_plans_in(tx, log, run, lists, deadline).await
}

/// As [`read_declared_step_hook_plan_in`], for several steps: the number of each step
/// with its list.
pub(crate) async fn read_declared_step_hook_plans_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    lists: BTreeMap<i32, EndHookList>,
    deadline: WorkDeadline,
) -> Result<StepHookPlan, BrokerError> {
    if lists.is_empty() {
        return Ok(StepHookPlan::empty());
    }
    let owner = owner_of_ending_steps_in(tx, log, run, deadline).await?;
    StepHookPlan::read_in(tx, log, owner, lists, deadline).await
}

/// Whether a step of this kind has work outside its record: a task run or a
/// child run.
const fn kind_has_work(kind: DurableStepKind) -> bool {
    match kind {
        DurableStepKind::QueuedTask
        | DurableStepKind::InlineTask
        | DurableStepKind::DatabaseTask
        | DurableStepKind::ChildWorkflow => true,
        DurableStepKind::Sleep
        | DurableStepKind::SignalWait
        | DurableStepKind::RecordedCommand
        | DurableStepKind::PublishedValue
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
        | DurableStepKind::Start => false,
    }
}

/// The steps that are open with work (started task or child steps).
pub(crate) fn open_steps_with_work(steps: &[RecordedStepRow]) -> BTreeSet<i32> {
    steps
        .iter()
        .filter(|step| kind_has_work(step.kind) && step.state == DurableStepState::Started)
        .map(|step| step.step_seq)
        .collect()
}

/// The steps of `open` that are ended now.
pub(crate) fn steps_ended_since(open: &BTreeSet<i32>, steps: &[RecordedStepRow]) -> Vec<i32> {
    steps
        .iter()
        .filter(|step| open.contains(&step.step_seq) && step.state.is_ended())
        .map(|step| step.step_seq)
        .collect()
}

/// The hook owner facts of `run`, whose steps end under its row lock.
///
/// Errors: a failed statement; no run row ([`BrokerError::ReadContract`]).
async fn owner_of_ending_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<HookOwnerRun, BrokerError> {
    let owner = read_hook_owner_in(tx, log, run, deadline).await?;
    Ok(owner.ok_or_else(|| {
        ContractBreach::row_missing(
            format!("workflow run {}", run.workflow_run_id),
            "perennial_workflow_runs, while its steps end under its row lock",
        )
    })?)
}

/// Reads the step hook plan of `open` (steps of `run`, rows in `steps_leaf`).
///
/// Errors: a failed statement; no run row, or a stored hook list or a target
/// that breaks its contract ([`BrokerError::ReadContract`]).
pub(crate) async fn read_step_hook_plan_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    run: WorkflowRunLocation,
    open: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<StepHookPlan, BrokerError> {
    if open.is_empty() {
        return Ok(StepHookPlan::empty());
    }
    let lists = read_hook_lists_in(tx, log, steps_leaf, run, open, deadline).await?;
    if lists.is_empty() {
        return Ok(StepHookPlan::empty());
    }
    let owner = owner_of_ending_steps_in(tx, log, run, deadline).await?;
    StepHookPlan::read_in(tx, log, owner, lists, deadline).await
}

async fn read_hook_lists_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    run: WorkflowRunLocation,
    open: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<BTreeMap<i32, EndHookList>, BrokerError> {
    if open.is_empty() {
        return Ok(BTreeMap::new());
    }
    let seqs: Vec<i32> = open.iter().copied().collect();
    let sql = format!(
        "SELECT step_seq, hook_target_ids FROM perennial.{steps_leaf} \
         WHERE workflow_run_id = $1 AND retention_class_id = $2 AND step_seq = ANY($3) \
           AND hook_target_ids IS NOT NULL"
    );
    let rows = query_leaf_in(
        tx,
        log,
        HOOK_LISTS_STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4Array,
        ],
        &[&run.workflow_run_id, &run.retention_class_id, &seqs],
        deadline,
    )
    .await?;
    let mut lists = BTreeMap::new();
    for row in &rows {
        let seq: i32 = list_column(row, "step_seq")?;
        let stored: Option<Vec<i32>> = list_column(row, "hook_target_ids")?;
        let step = format!("step {seq} of workflow run {}", run.workflow_run_id);
        match stored_hook_list(&step, stored)? {
            DeclaredEndHooks::NoHooks => {}
            DeclaredEndHooks::Listed(list) => {
                let _replaced = lists.insert(seq, list);
            }
        }
    }
    Ok(lists)
}

/// The name of the read of the hook lists in logs and decode errors.
const HOOK_LISTS_STATEMENT: &str = "durable_read_step_hook_lists";

/// One column of a hook list row: the statement names its type.
fn list_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: HOOK_LISTS_STATEMENT,
        column,
        cause,
    })
}
