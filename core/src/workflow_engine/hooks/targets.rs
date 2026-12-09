//! The registered facts of hook targets, read in one statement.
//!
//! A hook start runs no workflow code, so each target row says what to start:
//! a queued task with its written deadline, or a workflow version. The read
//! joins the task name, its options and attempt route, or the version, its
//! form and wake-up route, and the run limit of either.

use std::collections::BTreeMap;

use uuid::Uuid;

use crate::broker::core_rows::{column, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{EndHookDeadline, WorkflowForm, WorkflowRunDeadline};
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
     FROM horsies_hook_targets t \
     LEFT JOIN horsies_task_names tn ON tn.task_name_id = t.task_name_id \
     LEFT JOIN horsies_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN horsies_claim_routes ar \
       ON ar.kind = 1 AND ar.queue_id = tn.queue_id AND ar.execution_mode = tn.execution_mode \
     LEFT JOIN horsies_run_limits trl ON trl.run_limit_id = tn.run_limit_id \
     LEFT JOIN horsies_workflow_versions wv ON wv.workflow_version_id = t.workflow_version_id \
     LEFT JOIN horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     LEFT JOIN horsies_claim_routes wr \
       ON wr.kind = 2 AND wr.workflow_version_id = wv.workflow_version_id \
      AND wr.queue_id = wv.wake_up_queue_id AND wr.execution_mode = wv.execution_mode \
     LEFT JOIN horsies_run_limits wrl ON wrl.run_limit_id = wv.run_limit_id \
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
    Task(TaskHookTarget),
    Workflow(WorkflowHookTarget),
}

impl HookTarget {
    pub(crate) fn limit(&self) -> &HookTargetLimit {
        match self {
            Self::Task(target) => &target.limit,
            Self::Workflow(target) => &target.limit,
        }
    }
}

/// The targets of one or more hook lists, by id.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct HookTargets {
    by_id: BTreeMap<HookTargetId, HookTarget>,
}

impl HookTargets {
    /// The target of `id`. A list names only read targets, so a miss is a defect.
    pub(crate) fn get(&self, id: HookTargetId) -> Result<&HookTarget, BrokerError> {
        self.by_id.get(&id).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "end hook target {} was not read with its hook list",
                id.get()
            ))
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
            .map(|target| match target {
                HookTarget::Task(task) => (task.attempt_route_id, task_priority),
                HookTarget::Workflow(workflow) => {
                    (workflow.wake_up_route_id, workflow.wake_up_priority)
                }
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
            .filter_map(|target| target.limit().key(owner_run_id))
            .collect();
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}

/// Reads the targets of `ids`. A missing row is a defect: registration writes
/// every target row and no path deletes one.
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
        return Err(BrokerError::HistoryReadContract(format!(
            "end hook target {missing} has no registered row"
        )));
    }
    Ok(HookTargets { by_id })
}

fn decode_target(row: &Row) -> Result<(HookTargetId, HookTarget), BrokerError> {
    let raw_id: i32 = column(row, &READ_HOOK_TARGETS, "hook_target_id")?;
    let id = HookTargetId::new(raw_id).map_err(|cause| defect(raw_id, &cause.to_string()))?;
    let kind: i16 = column(row, &READ_HOOK_TARGETS, "kind")?;
    let target = match kind {
        1 => HookTarget::Task(decode_task_target(row, raw_id)?),
        2 => HookTarget::Workflow(decode_workflow_target(row, raw_id)?),
        other => return Err(defect(raw_id, &format!("unknown target kind {other}"))),
    };
    Ok((id, target))
}

fn decode_task_target(row: &Row, raw_id: i32) -> Result<TaskHookTarget, BrokerError> {
    let missing = |what: &str| defect(raw_id, &format!("task target has no {what}"));
    let task_name_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "task_name_id")?;
    let options_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "options_id")?;
    let task_kind: Option<i16> = column(row, &READ_HOOK_TARGETS, "task_kind")?;
    let options: Option<Vec<u8>> = column(row, &READ_HOOK_TARGETS, "task_options")?;
    let route: Option<i32> = column(row, &READ_HOOK_TARGETS, "attempt_route_id")?;
    if task_kind != Some(1) {
        return Err(defect(raw_id, "the task is not a queued task"));
    }
    let options = options.ok_or_else(|| missing("stored options"))?;
    Ok(TaskHookTarget {
        task_name_id: task_name_id.ok_or_else(|| missing("task name"))?,
        options_id: options_id.ok_or_else(|| missing("options id"))?,
        attempt_route_id: route.ok_or_else(|| missing("attempt route"))?,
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
    let missing = |what: &str| defect(raw_id, &format!("workflow target has no {what}"));
    let version_id: Option<i32> = column(row, &READ_HOOK_TARGETS, "workflow_version_id")?;
    let version: Option<i16> = column(row, &READ_HOOK_TARGETS, "version")?;
    let name: Option<String> = column(row, &READ_HOOK_TARGETS, "workflow_name")?;
    let form: Option<i16> = column(row, &READ_HOOK_TARGETS, "form")?;
    let route: Option<i32> = column(row, &READ_HOOK_TARGETS, "wake_up_route_id")?;
    let priority: Option<i16> = column(row, &READ_HOOK_TARGETS, "wake_up_priority")?;
    let form = WorkflowForm::from_i16(form.ok_or_else(|| missing("form"))?)
        .map_err(|cause| defect(raw_id, &cause.to_string()))?;
    let deadline_kind: Option<i16> = column(row, &READ_HOOK_TARGETS, "run_deadline_kind")?;
    let deadline_micros: Option<i64> = column(row, &READ_HOOK_TARGETS, "run_deadline_micros")?;
    let run_deadline = WorkflowRunDeadline::from_stored(
        deadline_kind.ok_or_else(|| missing("run deadline kind"))?,
        deadline_micros,
    )
    .map_err(|cause| defect(raw_id, &cause.to_string()))?;
    Ok(WorkflowHookTarget {
        workflow_version_id: version_id.ok_or_else(|| missing("version id"))?,
        workflow_name: name.ok_or_else(|| missing("workflow name"))?,
        version: version.ok_or_else(|| missing("version number"))?,
        form,
        wake_up_route_id: route.ok_or_else(|| missing("wake-up route"))?,
        wake_up_priority: priority.ok_or_else(|| missing("wake-up priority"))?,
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
    let Some(kind) = kind else {
        return Err(defect(raw_id, "task target has no deadline kind"));
    };
    EndHookDeadline::from_stored(kind, micros).map_err(|cause| defect(raw_id, &cause.to_string()))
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
        (Some(_), Some(2), Some(_)) => Err(defect(
            raw_id,
            "the target's run limit is keyed by an input field, which a hook target cannot take",
        )),
        (found_id, found_scope, _) => Err(defect(
            raw_id,
            &format!("run limit {found_id:?} with scope {found_scope:?}"),
        )),
    }
}

fn max_attempts_of(raw_id: i32, options: &[u8]) -> Result<i16, BrokerError> {
    let text = std::str::from_utf8(options).map_err(|cause| {
        defect(
            raw_id,
            &format!("stored task options are not UTF-8: {cause}"),
        )
    })?;
    let retries = stored_max_retries(Some(text))
        .map_err(|cause| defect(raw_id, &format!("stored task options: {cause}")))?;
    let attempts = i64::from(retries).saturating_add(1);
    i16::try_from(attempts).map_err(|_| {
        defect(
            raw_id,
            &format!("{attempts} attempts exceed the stored maximum"),
        )
    })
}

fn defect(raw_id: i32, cause: &str) -> BrokerError {
    BrokerError::HistoryReadContract(format!("end hook target {raw_id}: {cause}"))
}
