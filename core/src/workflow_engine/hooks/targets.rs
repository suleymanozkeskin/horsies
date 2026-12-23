//! The registered facts of hook targets, read in one statement.
//!
//! A hook start runs no workflow code, so each target row says what to start:
//! a queued task with its written deadline, or a workflow version. The read
//! joins the task name, its options and attempt route, or the version, its
//! form and wake-up route, and the run limit of either. A task target whose
//! task a later deploy made a database step task starts nothing: a database
//! step task runs only inside a wake-up.

use std::collections::BTreeMap;

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{EndHookDeadline, TaskKind, WorkflowForm, WorkflowRunDeadline};
use crate::core::history::identity::keys::{creating_run_limit_key_digest, whole_limit_key_digest};
use crate::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use crate::worker::retry::stored_max_retries;
use crate::workflow_engine::hooks::model::HookTargetId;

static READ_HOOK_TARGETS: TypedStatement = TypedStatement::new(
    "end_hooks_read_targets",
    "SELECT \
         t.hook_target_id, t.kind, t.deadline_kind, \
         (EXTRACT(EPOCH FROM t.deadline_length) * 1000000)::int8 AS deadline_micros, \
         tn.task_name_id, tn.options_id, tn.kind AS task_kind, o.options AS task_options, \
         ar.route_id AS attempt_route_id, \
         tn.run_limit_id AS task_run_limit_id, tn.run_limit_scope AS task_run_limit_scope, \
         trl.name AS task_run_limit_name, \
         wv.workflow_version_id, wv.version, wf.name AS workflow_name, wf.form, wv.wake_up_priority, \
         wv.run_deadline_kind, \
         (EXTRACT(EPOCH FROM wv.run_deadline_length) * 1000000)::int8 AS run_deadline_micros, \
         wr.route_id AS wake_up_route_id, \
         wv.run_limit_id AS workflow_run_limit_id, wv.run_limit_scope AS workflow_run_limit_scope, \
         wrl.name AS workflow_run_limit_name \
     FROM horsies.horsies_hook_targets t \
     LEFT JOIN horsies.horsies_task_names tn ON tn.task_name_id = t.task_name_id \
     LEFT JOIN horsies.horsies_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN horsies.horsies_claim_routes ar \
       ON ar.kind = 1 AND ar.queue_id = tn.queue_id AND ar.execution_mode = tn.execution_mode \
     LEFT JOIN horsies.horsies_run_limits trl ON trl.run_limit_id = tn.run_limit_id \
     LEFT JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = t.workflow_version_id \
     LEFT JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     LEFT JOIN horsies.horsies_claim_routes wr \
       ON wr.kind = 2 AND wr.workflow_version_id = wv.workflow_version_id \
      AND wr.queue_id = wv.wake_up_queue_id AND wr.execution_mode = wv.execution_mode \
     LEFT JOIN horsies.horsies_run_limits wrl ON wrl.run_limit_id = wv.run_limit_id \
     WHERE t.hook_target_id = ANY($1::int4[]) \
     ORDER BY t.hook_target_id",
    &[ParameterType::Int4Array],
);

/// The run limit that a target names, with the key that a hook start takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HookTargetLimit {
    Unlimited,
    /// One key for the whole limit.
    WholeLimit {
        run_limit_id: i32,
        key_digest: Uuid,
    },
    /// One key per creating run: the hook's creating run is its owner run.
    PerCreatingRun {
        run_limit_id: i32,
    },
}

impl HookTargetLimit {
    /// The `(run_limit_id, key_digest)` that a start under `owner_run_id` takes.
    pub(crate) fn key(&self, owner_run_id: Uuid) -> Option<(i32, Uuid)> {
        match self {
            Self::Unlimited => None,
            Self::WholeLimit {
                run_limit_id,
                key_digest,
            } => Some((*run_limit_id, *key_digest)),
            Self::PerCreatingRun { run_limit_id } => {
                Some((*run_limit_id, creating_run_limit_key_digest(owner_run_id)))
            }
        }
    }
}

/// A queued task target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskHookTarget {
    pub task_name_id: i32,
    pub options_id: i32,
    pub attempt_route_id: i32,
    /// One attempt plus the retries of the task's stored retry policy.
    pub max_attempts: i16,
    pub deadline: EndHookDeadline,
    pub limit: HookTargetLimit,
}

/// A workflow version target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkflowHookTarget {
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub wake_up_route_id: i32,
    pub wake_up_priority: i16,
    /// The run deadline of the version: the deadline of the hook workflow run.
    pub run_deadline: WorkflowRunDeadline,
    pub limit: HookTargetLimit,
}

/// One registered hook target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HookTarget {
    /// A queued task: the hook starts a hook task run.
    Task(TaskHookTarget),
    /// A task target whose task a later deploy made a database step task: the
    /// hook starts nothing, and the owner run gets the event 'end hook not
    /// started' (`TARGET_IS_NOT_A_QUEUED_TASK`). A hook task run that an
    /// earlier end started for it stays a hook task run.
    DatabaseStepTask,
    /// A workflow version: the hook starts a hook workflow run.
    Workflow(WorkflowHookTarget),
}

impl HookTarget {
    /// The limit key that a start of this target under `owner_run_id` takes.
    pub(crate) fn limit_key(&self, owner_run_id: Uuid) -> Option<(i32, Uuid)> {
        match self {
            Self::Task(target) => target.limit.key(owner_run_id),
            Self::Workflow(target) => target.limit.key(owner_run_id),
            Self::DatabaseStepTask => None,
        }
    }
}

/// The targets of one or more hook lists, by id.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct HookTargets {
    by_id: BTreeMap<HookTargetId, HookTarget>,
}

impl HookTargets {
    /// The target of `id`. Every caller reads the targets of a list with the
    /// list, so each id of the list is here.
    pub(crate) fn get(&self, id: HookTargetId) -> &HookTarget {
        self.by_id.get(&id).unwrap_or_else(|| {
            panic!(
                "end hook target {} was not read with its hook list",
                id.get()
            )
        })
    }

    /// The distinct route pairs `(route_id, priority)` that the starts of every
    /// target write: a task target's attempt route with `task_priority` (the
    /// owner version's wake-up priority), a workflow target's wake-up route
    /// with its version's priority.
    pub(crate) fn route_pairs(&self, task_priority: i16) -> Vec<(i32, i16)> {
        let mut pairs: Vec<(i32, i16)> = self
            .by_id
            .values()
            .filter_map(|target| match target {
                HookTarget::Task(task) => Some((task.attempt_route_id, task_priority)),
                HookTarget::Workflow(workflow) => {
                    Some((workflow.wake_up_route_id, workflow.wake_up_priority))
                }
                HookTarget::DatabaseStepTask => None,
            })
            .collect();
        pairs.sort_unstable();
        pairs.dedup();
        pairs
    }

    /// The distinct limit keys of every target, for starts under `owner_run_id`.
    pub(crate) fn limit_keys(&self, owner_run_id: Uuid) -> Vec<(i32, Uuid)> {
        let mut keys: Vec<(i32, Uuid)> = self
            .by_id
            .values()
            .filter_map(|target| target.limit_key(owner_run_id))
            .collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

/// Reads the targets of `ids`. Every id comes from a stored hook list, which
/// holds only ids of written target rows, and no path deletes a target row.
///
/// Errors: a failed statement; a missing or broken target row
/// ([`BrokerError::ReadContract`]).
pub(crate) async fn read_hook_targets_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    ids: &[HookTargetId],
    deadline: WorkDeadline,
) -> Result<HookTargets, BrokerError> {
    let mut wanted: Vec<i32> = ids.iter().map(|id| id.get()).collect();
    wanted.sort_unstable();
    wanted.dedup();
    if wanted.is_empty() {
        return Ok(HookTargets::default());
    }
    let bound = READ_HOOK_TARGETS.bind().value(&wanted).finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let mut by_id = BTreeMap::new();
    for row in &rows {
        let (id, target) = decode_target(row)?;
        by_id.insert(id, target);
    }
    if let Some(missing) = wanted
        .iter()
        .find(|id| !by_id.keys().any(|found| found.get() == **id))
    {
        let place = "horsies_hook_targets, and a stored hook list names it";
        return Err(ContractBreach::row_missing(target_row(*missing), place).into());
    }
    Ok(HookTargets { by_id })
}

/// The target row `raw_id` as the subject of a breach. Pure.
fn target_row(raw_id: i32) -> String {
    format!("end hook target {raw_id}")
}

/// The value `what`, which the target row `raw_id` of its kind always holds.
/// Pure.
///
/// Errors: the row holds none.
fn required<T>(raw_id: i32, what: &'static str, value: Option<T>) -> Result<T, ContractBreach> {
    value.ok_or_else(|| ContractBreach::fact_missing(target_row(raw_id), what))
}

fn decode_target(row: &Row) -> Result<(HookTargetId, HookTarget), BrokerError> {
    let raw_id: i32 = column(row, &READ_HOOK_TARGETS, "hook_target_id")?;
    let id = HookTargetId::new(raw_id)
        .map_err(|cause| ContractBreach::does_not_decode(target_row(raw_id), cause))?;
    let kind: i16 = column(row, &READ_HOOK_TARGETS, "kind")?;
    let target = match kind {
        1 => decode_task_target(row, raw_id)?,
        2 => HookTarget::Workflow(decode_workflow_target(row, raw_id)?),
        other => {
            return Err(ContractBreach::outside_its_set(target_row(raw_id), "kind", other).into())
        }
    };
    Ok((id, target))
}

/// A task target: a queued task, or a task that a later deploy made a
/// database step task (the registration of a task name writes its newest
/// kind).
fn decode_task_target(row: &Row, raw_id: i32) -> Result<HookTarget, BrokerError> {
    let task_kind: Option<i16> = column(row, &READ_HOOK_TARGETS, "task_kind")?;
    let task_kind = required(raw_id, "task kind", task_kind)?;
    let kind = TaskKind::from_i16(task_kind).map_err(|_outside| {
        ContractBreach::outside_its_set(target_row(raw_id), "task kind", task_kind)
    })?;
    match kind {
        TaskKind::Queued => Ok(HookTarget::Task(decode_queued_task_target(row, raw_id)?)),
        TaskKind::DatabaseStep => Ok(HookTarget::DatabaseStepTask),
    }
}

fn decode_queued_task_target(row: &Row, raw_id: i32) -> Result<TaskHookTarget, BrokerError> {
    let task_name_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "task_name_id")?;
    let options_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "options_id")?;
    let options: Option<Vec<u8>> = column(row, &READ_HOOK_TARGETS, "task_options")?;
    let route: Option<i32> = column(row, &READ_HOOK_TARGETS, "attempt_route_id")?;
    let options = required(raw_id, "stored options", options)?;
    Ok(TaskHookTarget {
        task_name_id: required(raw_id, "task name", task_name_id)?,
        options_id: required(raw_id, "options id", options_id)?,
        attempt_route_id: required(raw_id, "attempt route", route)?,
        max_attempts: max_attempts_of(raw_id, &options)?,
        deadline: decode_deadline(row, raw_id)?,
        limit: decode_limit(
            row,
            raw_id,
            [
                "task_run_limit_id",
                "task_run_limit_scope",
                "task_run_limit_name",
            ],
        )?,
    })
}

fn decode_workflow_target(row: &Row, raw_id: i32) -> Result<WorkflowHookTarget, BrokerError> {
    let version_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "workflow_version_id")?;
    let version: Option<i16> = column(row, &READ_HOOK_TARGETS, "version")?;
    let name: Option<String> = column(row, &READ_HOOK_TARGETS, "workflow_name")?;
    let form: Option<i16> = column(row, &READ_HOOK_TARGETS, "form")?;
    let route: Option<i32> = column(row, &READ_HOOK_TARGETS, "wake_up_route_id")?;
    let priority: Option<i16> = column(row, &READ_HOOK_TARGETS, "wake_up_priority")?;
    let form = required(raw_id, "form", form)?;
    let form = WorkflowForm::from_i16(form)
        .map_err(|_outside| ContractBreach::outside_its_set(target_row(raw_id), "form", form))?;
    let deadline_kind: Option<i16> = column(row, &READ_HOOK_TARGETS, "run_deadline_kind")?;
    let deadline_micros: Option<i64> = column(row, &READ_HOOK_TARGETS, "run_deadline_micros")?;
    let run_deadline = WorkflowRunDeadline::from_stored(
        required(raw_id, "run deadline kind", deadline_kind)?,
        deadline_micros,
    )
    .map_err(|cause| ContractBreach::does_not_decode(target_row(raw_id), cause))?;
    Ok(WorkflowHookTarget {
        workflow_version_id: required(raw_id, "version id", version_id)?,
        workflow_name: required(raw_id, "workflow name", name)?,
        version: required(raw_id, "version number", version)?,
        form,
        wake_up_route_id: required(raw_id, "wake-up route", route)?,
        wake_up_priority: required(raw_id, "wake-up priority", priority)?,
        run_deadline,
        limit: decode_limit(
            row,
            raw_id,
            [
                "workflow_run_limit_id",
                "workflow_run_limit_scope",
                "workflow_run_limit_name",
            ],
        )?,
    })
}

fn decode_deadline(row: &Row, raw_id: i32) -> Result<EndHookDeadline, BrokerError> {
    let kind: Option<i16> = column(row, &READ_HOOK_TARGETS, "deadline_kind")?;
    let micros: Option<i64> = column(row, &READ_HOOK_TARGETS, "deadline_micros")?;
    let kind = required(raw_id, "deadline kind", kind)?;
    let deadline = EndHookDeadline::from_stored(kind, micros)
        .map_err(|cause| ContractBreach::does_not_decode(target_row(raw_id), cause))?;
    Ok(deadline)
}

fn decode_limit(
    row: &Row,
    raw_id: i32,
    columns: [&'static str; 3],
) -> Result<HookTargetLimit, BrokerError> {
    let [id_column, scope_column, name_column] = columns;
    let limit_id: Option<i32> = column(row, &READ_HOOK_TARGETS, id_column)?;
    let scope: Option<i16> = column(row, &READ_HOOK_TARGETS, scope_column)?;
    let name: Option<String> = column(row, &READ_HOOK_TARGETS, name_column)?;
    match (limit_id, scope, name) {
        (None, None, None) => Ok(HookTargetLimit::Unlimited),
        (Some(run_limit_id), Some(1), Some(name)) => Ok(HookTargetLimit::WholeLimit {
            run_limit_id,
            key_digest: whole_limit_key_digest(&name),
        }),
        (Some(run_limit_id), Some(3), Some(_)) => {
            Ok(HookTargetLimit::PerCreatingRun { run_limit_id })
        }
        // The declaration of a target refuses such a limit, and the limit of a
        // definition never changes.
        (Some(_), Some(2), Some(_)) => Err(ContractBreach::impossible(
            target_row(raw_id),
            "its run limit is keyed by an input field",
        )
        .into()),
        (found_id, found_scope, _) => Err(ContractBreach::impossible(
            target_row(raw_id),
            format!("it has the run limit {found_id:?} with the scope {found_scope:?}"),
        )
        .into()),
    }
}

/// The attempts of the target's task: one plus the retries of its stored
/// options, which the registration checked. Pure.
///
/// Errors: options that do not read, or that allow more attempts than an
/// attempt number holds.
fn max_attempts_of(raw_id: i32, options: &[u8]) -> Result<i16, ContractBreach> {
    let options_of = || format!("the task options of end hook target {raw_id}");
    let text = std::str::from_utf8(options)
        .map_err(|cause| ContractBreach::does_not_decode(options_of(), cause))?;
    let retries = stored_max_retries(Some(text))
        .map_err(|cause| ContractBreach::does_not_decode(options_of(), cause))?;
    let attempts = i64::from(retries).saturating_add(1);
    i16::try_from(attempts).map_err(|_above| {
        ContractBreach::impossible(
            options_of(),
            format!("they allow {attempts} attempts, above the stored maximum"),
        )
    })
}
