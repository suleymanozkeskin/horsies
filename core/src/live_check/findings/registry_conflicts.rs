//! The registry conflict checks of the live check: what a registration of
//! this build would refuse, found by the compare functions of the
//! registration on the rows that the registry stores. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Display;

use super::{bound, LiveFinding, FINDINGS_PER_CHECK_MAXIMUM};
use perennial_core_db::db::{
    CorePool, ParameterType, PooledConnection, Row, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::declarations::{
    CodeSchedules, EndHookDeadline, HookTargetSpec, RunLimitScope, WaitEdgeSpec, WorkflowForm,
    WorkflowVersionDeclaration, RESERVED_END_REQUEST_SIGNAL,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::registries::conflicts::{
    compare_run_limit_definition, compare_task_run_limit, compare_version_definition,
    compare_version_hooks, compare_version_wait_edges, compare_workflow_form,
    refuse_hook_target_rows_above_maximum, refuse_schedule_name_of_another_owner, stored_wait_edge,
    RunLimitDefinition, ScheduleOwner, TaskRunLimitBinding, VersionDefinition,
    READ_VERSION_WAIT_EDGES_SQL,
};
use perennial_core_store::broker::registries::{RegistrationError, RegistrationRequest};
use perennial_core_store::workflow_engine::hooks::target_ids::COUNT_HOOK_TARGETS_SQL;

static RUN_LIMIT_ROWS: TypedStatement = TypedStatement::new(
    "check_live_run_limit_rows",
    "SELECT name, run_limit_id, \
            CASE WHEN place_reuse_after IS NULL THEN NULL \
                 ELSE ROUND(EXTRACT(EPOCH FROM place_reuse_after) * 1000000::numeric)::bigint END \
                AS place_reuse_after_us, \
            place_reuse_from, when_full, key_field, scope \
     FROM perennial.perennial_run_limits WHERE name = ANY ($1::text[]) \
     ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static TASK_LIMIT_ROWS: TypedStatement = TypedStatement::new(
    "check_live_task_limit_rows",
    "SELECT name, run_limit_id, run_limit_scope FROM perennial.perennial_task_names \
     WHERE name = ANY ($1::text[]) ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static QUEUE_ROWS: TypedStatement = TypedStatement::new(
    "check_live_queue_rows",
    "SELECT name, queue_id FROM perennial.perennial_queues WHERE name = ANY ($1::text[]) \
     ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static WORKFLOW_FORM_ROWS: TypedStatement = TypedStatement::new(
    "check_live_workflow_form_rows",
    "SELECT name, form FROM perennial.perennial_workflows WHERE name = ANY ($1::text[]) \
     ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static VERSION_ROWS: TypedStatement = TypedStatement::new(
    "check_live_version_rows",
    "SELECT f.name AS workflow, f.form, v.workflow_version_id, v.version, v.wake_up_queue_id, \
            v.wake_up_priority, v.execution_mode, v.run_limit_id, v.run_limit_scope, \
            v.run_deadline_kind, \
            (EXTRACT(EPOCH FROM v.run_deadline_length) * 1000000::numeric)::int8 AS deadline_us, \
            v.signal_name_ids, v.hook_target_ids \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.name = ANY ($1::text[]) ORDER BY f.name, v.version LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

/// The wait edges of the versions `$1`. No bound of its own: a version has at
/// most one edge for each entry of its two definition lists.
static VERSION_WAIT_EDGES: TypedStatement = TypedStatement::new(
    "check_live_version_wait_edges",
    READ_VERSION_WAIT_EDGES_SQL,
    &[ParameterType::Int4Array],
);

static SIGNAL_ROWS: TypedStatement = TypedStatement::new(
    "check_live_signal_rows",
    "SELECT f.name AS workflow, sn.name AS signal, sn.signal_name_id \
     FROM perennial.perennial_signal_names sn \
     JOIN perennial.perennial_workflows f ON f.workflow_id = sn.workflow_id \
     WHERE f.name = ANY ($1::text[]) ORDER BY sn.signal_name_id LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static SCHEDULE_OWNER_ROWS: TypedStatement = TypedStatement::new(
    "check_live_schedule_owner_rows",
    "SELECT n.name, d.owner, d.schedule_set FROM perennial.perennial_schedule_names n \
     JOIN perennial.perennial_schedule_definitions d ON d.schedule_name_id = n.schedule_name_id \
     WHERE n.name = ANY ($1::text[]) ORDER BY n.name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static HOOK_TARGET_COUNT: TypedStatement =
    TypedStatement::new("check_live_hook_target_count", COUNT_HOOK_TARGETS_SQL, &[]);

static TASK_HOOK_TARGETS_BATCH: TypedStatement = TypedStatement::new(
    "check_live_task_hook_targets_batch",
    "SELECT u.idx, t.hook_target_id \
     FROM unnest($1::int4[], $2::text[], $3::int2[], $4::int8[]) \
          AS u(idx, task_name, deadline_kind, deadline_us) \
     JOIN perennial.perennial_task_names tn ON tn.name = u.task_name \
     JOIN perennial.perennial_hook_targets t \
       ON t.kind = 1 AND t.task_name_id = tn.task_name_id AND t.workflow_version_id IS NULL \
      AND t.deadline_kind = u.deadline_kind \
      AND t.deadline_length IS NOT DISTINCT FROM u.deadline_us::float8 * interval '1 microsecond'",
    &[
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::Int8Array,
    ],
);

static WORKFLOW_HOOK_TARGETS_BATCH: TypedStatement = TypedStatement::new(
    "check_live_workflow_hook_targets_batch",
    "SELECT u.idx, t.hook_target_id \
     FROM unnest($1::int4[], $2::text[], $3::int2[]) \
          AS u(idx, workflow_name, version) \
     JOIN perennial.perennial_workflows wf ON wf.name = u.workflow_name \
     JOIN perennial.perennial_workflow_versions wv \
       ON wv.workflow_id = wf.workflow_id AND wv.version = u.version \
     JOIN perennial.perennial_hook_targets t \
       ON t.kind = 2 AND t.task_name_id IS NULL AND t.workflow_version_id = wv.workflow_version_id \
      AND t.deadline_kind IS NULL AND t.deadline_length IS NULL",
    &[
        ParameterType::Int4Array,
        ParameterType::TextArray,
        ParameterType::Int2Array,
    ],
);

/// The registry conflict that a registration of this build would meet: one
/// variant for each refusal of the registration that the live check names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryConflict {
    /// A run limit of this build differs from its stored definition.
    RunLimitDefinition {
        limit: String,
        field: &'static str,
        stored: String,
        declared: String,
    },
    /// A task binds another run limit than its stored name row does.
    TaskRunLimit { task: String, detail: String },
    /// A code schedule of this build has the name of a data schedule.
    ScheduleNameOwnedByData { schedule: String },
    /// A code schedule of this build has the name of a schedule of another
    /// schedule set.
    ScheduleNameOwnedByOtherSet {
        schedule: String,
        declared_set: String,
        owner_set: String,
    },
    /// A workflow of this build has another form than the stored workflow of
    /// its name. The registry keeps the form for every version.
    WorkflowForm {
        workflow: String,
        stored: WorkflowForm,
        declared: WorkflowForm,
    },
    /// A workflow version of this build differs from its stored definition.
    VersionDefinition {
        workflow: String,
        version: i16,
        field: &'static str,
        detail: String,
    },
    /// The run hooks of this build would make more target rows than the
    /// registry holds at most.
    EndHookTargetMaximum { rows: i64 },
}

/// Why a refusal of a compare function is no registry conflict.
#[derive(Debug)]
pub(super) enum NotAConflict {
    /// The compare function refused with an error that is no conflict.
    OtherRefusal(RegistrationError),
}

impl RegistryConflict {
    /// The conflict of the run limit of the task `task`. Pure.
    fn of_task_run_limit(task: String) -> Self {
        Self::TaskRunLimit {
            detail: "the run limit or its scope differs from the stored name row".to_owned(),
            task,
        }
    }

    /// The conflict of a refusal of the compare functions.
    ///
    /// Errors: [`NotAConflict`] for a refusal that is none of the seven.
    pub(super) fn of_refusal(refusal: RegistrationError) -> Result<Self, NotAConflict> {
        match refusal {
            RegistrationError::RunLimitDefinitionConflict {
                limit_name,
                field,
                stored,
                declared,
            } => Ok(Self::RunLimitDefinition {
                limit: limit_name,
                field,
                stored,
                declared,
            }),
            RegistrationError::TaskRunLimitConflict { task_name, .. } => {
                Ok(Self::of_task_run_limit(task_name))
            }
            RegistrationError::ScheduleNameOwnedByData { name } => {
                Ok(Self::ScheduleNameOwnedByData { schedule: name })
            }
            RegistrationError::ScheduleNameOwnedByOtherSet {
                name,
                declared_set,
                owner_set,
            } => Ok(Self::ScheduleNameOwnedByOtherSet {
                schedule: name,
                declared_set,
                owner_set,
            }),
            RegistrationError::WorkflowFormConflict {
                workflow_name,
                stored,
                declared,
            } => Ok(Self::WorkflowForm {
                workflow: workflow_name,
                stored,
                declared,
            }),
            RegistrationError::VersionDefinitionConflict {
                workflow_name,
                version,
                field,
                detail,
            } => Ok(Self::VersionDefinition {
                workflow: workflow_name,
                version,
                field,
                detail,
            }),
            RegistrationError::EndHookTargetMaximumReached { rows } => {
                Ok(Self::EndHookTargetMaximum { rows })
            }
            other @ (RegistrationError::RunLimitBindingScopeConflict { .. }
            | RegistrationError::ReservedSignalName { .. }
            | RegistrationError::SignalOnGraphWorkflow { .. }
            | RegistrationError::RunLimitWaitCycle { .. }
            | RegistrationError::ScheduleInputOverLimit { .. }
            | RegistrationError::ClusterCapWithPrefetch
            | RegistrationError::InvalidDeclaration(_)
            | RegistrationError::RefusedByCheckRule { .. }
            | RegistrationError::WorkerNotRegistered { .. }
            | RegistrationError::WorkerNotLive { .. }
            | RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. }
            | RegistrationError::Statement(_)
            | RegistrationError::StoredCodeUnexpected { .. }
            | RegistrationError::HostNameInvalid { .. }
            | RegistrationError::RegistryIdRangeExhausted { .. }
            | RegistrationError::QueueNotRegistered { .. }
            | RegistrationError::RetentionClassNotRegistered { .. }
            | RegistrationError::SchemaIncompatible { .. }
            | RegistrationError::InvariantBroken(_)) => Err(NotAConflict::OtherRefusal(other)),
        }
    }
}

/// The finding of one compare result: a conflict is a finding; a refusal that
/// is no conflict means a stored code outside its enum, which fails the check.
fn finding_of(result: Result<(), RegistrationError>) -> Result<Option<LiveFinding>, BrokerError> {
    let Err(refusal) = result else {
        return Ok(None);
    };
    match RegistryConflict::of_refusal(refusal) {
        Ok(conflict) => Ok(Some(LiveFinding::RegistryConflict(conflict))),
        Err(NotAConflict::OtherRefusal(other)) => {
            Err(registry_row_failure("a row of the registry", other))
        }
    }
}

/// The findings of the registry conflicts, in the order: run limits, task
/// run limits, workflow forms, workflow versions, code schedules, end hook
/// targets.
pub(super) async fn conflict_findings(
    pool: &CorePool,
    log: StatementLog,
    declared: &RegistrationRequest,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RUN_LIMIT_ROWS, deadline).await?;
    let (limits, mut findings) =
        read_run_limits_and_findings(&mut conn, log, declared, deadline).await?;
    let hook_targets = read_hook_targets(&mut conn, log, declared, deadline).await?;
    findings.extend(task_limit_findings(&mut conn, log, declared, &limits, deadline).await?);
    findings.extend(form_findings(&mut conn, log, declared, deadline).await?);
    let stored = (&limits, &hook_targets);
    findings.extend(version_findings(&mut conn, log, declared, stored, deadline).await?);
    findings.extend(schedule_findings(&mut conn, log, declared, deadline).await?);
    findings.extend(hook_target_findings(&mut conn, log, &hook_targets, deadline).await?);
    Ok(findings)
}

fn names_of<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    names.collect()
}

/// Reads every referenced run limit row once, building both the name-to-id map
/// and the run-limit definition conflict findings in a single pass.
async fn read_run_limits_and_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<(HashMap<String, i32>, Vec<LiveFinding>), BrokerError> {
    let mut wanted: Vec<&str> = declared
        .run_limits
        .iter()
        .map(|limit| limit.name.as_str())
        .collect();
    wanted.extend(
        declared
            .tasks
            .iter()
            .filter_map(|task| task.run_limit().map(|binding| binding.limit_name.as_str())),
    );
    wanted.extend(declared.workflow_versions.iter().filter_map(|version| {
        version
            .run_limit
            .as_ref()
            .map(|binding| binding.limit_name.as_str())
    }));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(wanted.len()));
    let read = RUN_LIMIT_ROWS.bind().value(&wanted).value(&limit).finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut ids = HashMap::with_capacity(rows.len());
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &RUN_LIMIT_ROWS, "name")?;
        let run_limit_id: i32 = column(row, &RUN_LIMIT_ROWS, "run_limit_id")?;
        if let Some(declared_limit) = declared.run_limits.iter().find(|limit| limit.name == name) {
            let scope_code: i16 = column(row, &RUN_LIMIT_ROWS, "scope")?;
            let stored = RunLimitDefinition {
                reuse_micros: column(row, &RUN_LIMIT_ROWS, "place_reuse_after_us")?,
                reuse_from_code: column(row, &RUN_LIMIT_ROWS, "place_reuse_from")?,
                when_full_code: column(row, &RUN_LIMIT_ROWS, "when_full")?,
                key_field: column(row, &RUN_LIMIT_ROWS, "key_field")?,
                scope: RunLimitScope::from_i16(scope_code).map_err(|error| {
                    registry_row_failure(format_args!("run limit {name:?}"), error.into())
                })?,
            };
            let reuse_micros = declared_limit
                .place_reuse
                .and_then(|reuse| i64::try_from(reuse.delay.as_micros()).ok());
            let wanted = RunLimitDefinition::declared(declared_limit, reuse_micros);
            findings.extend(finding_of(compare_run_limit_definition(
                &name, &stored, &wanted,
            ))?);
        }
        let _prev = ids.insert(name, run_limit_id);
    }
    Ok((ids, findings))
}

/// An error of the registry rules that is no conflict, as the failure of the
/// check: a failed statement keeps its type, and every other one says that
/// `row` does not decode. Pure.
fn registry_row_failure(row: impl Display, error: RegistrationError) -> BrokerError {
    if let RegistrationError::Statement(failure) = error {
        return failure.into();
    }
    ContractBreach::does_not_decode(row, error).into()
}

fn binding_of(
    binding: Option<&perennial_core_model::core::declarations::RunLimitBinding>,
    limits: &HashMap<String, i32>,
) -> TaskRunLimitBinding {
    match binding {
        Some(binding) => TaskRunLimitBinding {
            limit_id: limits.get(&binding.limit_name).copied(),
            scope_code: Some(binding.scope.as_i16()),
        },
        None => TaskRunLimitBinding {
            limit_id: None,
            scope_code: None,
        },
    }
}

async fn task_limit_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    limits: &HashMap<String, i32>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let names = names_of(declared.tasks.iter().map(|task| task.name.as_str()));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(names.len()));
    let read = TASK_LIMIT_ROWS.bind().value(&names).value(&limit).finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &TASK_LIMIT_ROWS, "name")?;
        let stored = TaskRunLimitBinding {
            limit_id: column(row, &TASK_LIMIT_ROWS, "run_limit_id")?,
            scope_code: column(row, &TASK_LIMIT_ROWS, "run_limit_scope")?,
        };
        let Some(task) = declared.tasks.iter().find(|task| task.name == name) else {
            continue;
        };
        let wanted = binding_of(task.run_limit(), limits);
        findings.extend(finding_of(compare_task_run_limit(&name, stored, wanted))?);
    }
    Ok(findings)
}

/// One finding for each workflow of this build whose stored form is another.
async fn form_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let names = names_of(declared.workflows.iter().map(|w| w.name.as_str()));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(names.len()));
    let read = WORKFLOW_FORM_ROWS
        .bind()
        .value(&names)
        .value(&limit)
        .finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &WORKFLOW_FORM_ROWS, "name")?;
        let stored = stored_form(row, &WORKFLOW_FORM_ROWS, &name)?;
        let Some(workflow) = declared.workflows.iter().find(|w| w.name == name) else {
            continue;
        };
        findings.extend(finding_of(compare_workflow_form(
            &name,
            stored,
            workflow.form,
        ))?);
    }
    Ok(findings)
}

/// The form of the workflow `workflow`, from the column `form` of `row`.
fn stored_form(
    row: &Row,
    statement: &TypedStatement,
    workflow: &str,
) -> Result<WorkflowForm, BrokerError> {
    let code: i16 = column(row, statement, "form")?;
    WorkflowForm::from_i16(code)
        .map_err(|error| registry_row_failure(format_args!("workflow {workflow:?}"), error.into()))
}

/// The stored ids of the names that the versions of this build use.
struct ResolvedNames<'a> {
    queues: HashMap<String, i16>,
    signals: HashMap<(String, String), i32>,
    limits: &'a HashMap<String, i32>,
    hook_targets: &'a HookTargets<'a>,
}

async fn resolve_names<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    (limits, hook_targets): (&'a HashMap<String, i32>, &'a HookTargets<'a>),
    deadline: WorkDeadline,
) -> Result<ResolvedNames<'a>, BrokerError> {
    let queue_names: Vec<&str> = declared
        .workflow_versions
        .iter()
        .map(|version| version.wake_up_queue.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(queue_names.len()));
    let read = QUEUE_ROWS.bind().value(&queue_names).value(&limit).finish();
    let mut queues = HashMap::new();
    for row in &read_on(conn, log, &read, deadline).await? {
        queues.insert(
            column::<String>(row, &QUEUE_ROWS, "name")?,
            column::<i16>(row, &QUEUE_ROWS, "queue_id")?,
        );
    }
    let workflows = names_of(
        declared
            .workflow_versions
            .iter()
            .map(|version| version.workflow_name.as_str()),
    );
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(workflows.len()) * 8);
    let read = SIGNAL_ROWS.bind().value(&workflows).value(&limit).finish();
    let mut signals = HashMap::new();
    for row in &read_on(conn, log, &read, deadline).await? {
        signals.insert(
            (
                column::<String>(row, &SIGNAL_ROWS, "workflow")?,
                column::<String>(row, &SIGNAL_ROWS, "signal")?,
            ),
            column::<i32>(row, &SIGNAL_ROWS, "signal_name_id")?,
        );
    }
    Ok(ResolvedNames {
        queues,
        signals,
        limits,
        hook_targets,
    })
}

/// The declared signal ids of `version`, ascending, or the name of a signal
/// that is not registered. Pure.
fn declared_signal_ids(
    version: &WorkflowVersionDeclaration,
    is_durable_function: bool,
    resolved: &ResolvedNames<'_>,
) -> Result<Option<Vec<i32>>, String> {
    let mut names: Vec<&str> = version.signals.iter().map(String::as_str).collect();
    if is_durable_function {
        names.push(RESERVED_END_REQUEST_SIGNAL);
    }
    if names.is_empty() {
        return Ok(None);
    }
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        let key = (version.workflow_name.clone(), name.to_owned());
        match resolved.signals.get(&key) {
            Some(id) => ids.push(*id),
            None => return Err(name.to_owned()),
        }
    }
    ids.sort_unstable();
    Ok(Some(ids))
}

/// A stored workflow version with what no later declaration may change.
struct StoredVersion {
    workflow_version_id: i32,
    workflow: String,
    version: i16,
    /// The form of its workflow.
    form: WorkflowForm,
    definition: VersionDefinition,
    hook_target_ids: Option<Vec<i32>>,
}

impl StoredVersion {
    /// The version of a row of [`VERSION_ROWS`].
    fn of_row(row: &Row) -> Result<Self, BrokerError> {
        let workflow: String = column(row, &VERSION_ROWS, "workflow")?;
        Ok(Self {
            workflow_version_id: column(row, &VERSION_ROWS, "workflow_version_id")?,
            version: column(row, &VERSION_ROWS, "version")?,
            form: stored_form(row, &VERSION_ROWS, &workflow)?,
            workflow,
            definition: VersionDefinition {
                wake_up_queue_id: column(row, &VERSION_ROWS, "wake_up_queue_id")?,
                wake_up_priority: column(row, &VERSION_ROWS, "wake_up_priority")?,
                execution_mode_code: column(row, &VERSION_ROWS, "execution_mode")?,
                run_limit: TaskRunLimitBinding {
                    limit_id: column(row, &VERSION_ROWS, "run_limit_id")?,
                    scope_code: column(row, &VERSION_ROWS, "run_limit_scope")?,
                },
                run_deadline: (
                    column(row, &VERSION_ROWS, "run_deadline_kind")?,
                    column(row, &VERSION_ROWS, "deadline_us")?,
                ),
                signal_name_ids: column(row, &VERSION_ROWS, "signal_name_ids")?,
            },
            hook_target_ids: column(row, &VERSION_ROWS, "hook_target_ids")?,
        })
    }

    /// The finding that `field` of the version differs. Pure.
    fn conflict(&self, field: &'static str, detail: String) -> LiveFinding {
        LiveFinding::RegistryConflict(RegistryConflict::VersionDefinition {
            workflow: self.workflow.clone(),
            version: self.version,
            field,
            detail,
        })
    }
}

/// The stored versions that this build declares with the stored form of their
/// workflow, each with its declaration. A workflow of another form has its own
/// finding, and nothing of its versions is comparable.
async fn read_declared_versions<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &'a RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<(StoredVersion, &'a WorkflowVersionDeclaration)>, BrokerError> {
    let workflows = names_of(
        declared
            .workflow_versions
            .iter()
            .map(|version| version.workflow_name.as_str()),
    );
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(workflows.len()) * 8);
    let read = VERSION_ROWS.bind().value(&workflows).value(&limit).finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut versions = Vec::new();
    for row in &rows {
        let stored = StoredVersion::of_row(row)?;
        let wanted = declared.workflow_versions.iter().find(|candidate| {
            candidate.workflow_name == stored.workflow
                && candidate.version == stored.version
                && candidate.body.form() == stored.form
        });
        if let Some(wanted) = wanted {
            versions.push((stored, wanted));
        }
    }
    Ok(versions)
}

/// The wait edges of the versions `version_ids`, by version. A version with no
/// edge has no entry.
async fn read_wait_edges(
    conn: &mut PooledConnection,
    log: StatementLog,
    version_ids: &[i32],
    deadline: WorkDeadline,
) -> Result<HashMap<i32, BTreeSet<WaitEdgeSpec>>, BrokerError> {
    let read = VERSION_WAIT_EDGES.bind().value(&version_ids).finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut edges: HashMap<i32, BTreeSet<WaitEdgeSpec>> = HashMap::new();
    for row in &rows {
        let version_id: i32 = column(row, &VERSION_WAIT_EDGES, "workflow_version_id")?;
        let edge = stored_wait_edge(
            column(row, &VERSION_WAIT_EDGES, "edge_kind")?,
            column(row, &VERSION_WAIT_EDGES, "target_kind")?,
            column(row, &VERSION_WAIT_EDGES, "target")?,
        )
        .map_err(|error| {
            registry_row_failure(
                format_args!("a wait edge of workflow version {version_id}"),
                error,
            )
        })?;
        let _is_new = edges.entry(version_id).or_default().insert(edge);
    }
    Ok(edges)
}

async fn version_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    stored: (&HashMap<String, i32>, &HookTargets<'_>),
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let resolved = resolve_names(conn, log, declared, stored, deadline).await?;
    let versions = read_declared_versions(conn, log, declared, deadline).await?;
    let version_ids: Vec<i32> = versions
        .iter()
        .map(|(stored, _wanted)| stored.workflow_version_id)
        .collect();
    let edges = read_wait_edges(conn, log, &version_ids, deadline).await?;
    let no_edge = BTreeSet::new();
    let mut findings = Vec::new();
    for (stored, wanted) in &versions {
        let stored_edges = edges.get(&stored.workflow_version_id).unwrap_or(&no_edge);
        findings.extend(version_conflict(stored, stored_edges, wanted, &resolved)?);
    }
    Ok(findings)
}

/// The first conflict of one stored version with its declaration, in the order
/// of the registration: the settings, the run hooks, the wait edges.
fn version_conflict(
    stored: &StoredVersion,
    stored_edges: &BTreeSet<WaitEdgeSpec>,
    wanted: &WorkflowVersionDeclaration,
    resolved: &ResolvedNames<'_>,
) -> Result<Option<LiveFinding>, BrokerError> {
    if let Some(conflict) = settings_conflict(stored, wanted, resolved)? {
        return Ok(Some(conflict));
    }
    if let Some(conflict) = hooks_conflict(stored, wanted, resolved.hook_targets)? {
        return Ok(Some(conflict));
    }
    finding_of(compare_version_wait_edges(
        &stored.workflow,
        stored.version,
        stored_edges,
        &wanted.wait_edges().into_iter().collect(),
    ))
}

/// The conflict of the settings of one stored version. A declared queue or
/// signal that the registry does not know yet is a conflict of its field.
fn settings_conflict(
    stored: &StoredVersion,
    wanted: &WorkflowVersionDeclaration,
    resolved: &ResolvedNames<'_>,
) -> Result<Option<LiveFinding>, BrokerError> {
    let Some(&queue_id) = resolved.queues.get(&wanted.wake_up_queue) else {
        return Ok(Some(stored.conflict(
            "wake_up_queue_id",
            format!("the queue `{}` is not registered", wanted.wake_up_queue),
        )));
    };
    let is_durable_function = stored.form == WorkflowForm::DurableFunction;
    let signal_ids = match declared_signal_ids(wanted, is_durable_function, resolved) {
        Ok(ids) => ids,
        Err(missing) => {
            return Ok(Some(stored.conflict(
                "signal_name_ids",
                format!("the signal `{missing}` is not registered"),
            )))
        }
    };
    let Ok(deadline) = wanted.run_deadline.stored() else {
        return Ok(None);
    };
    let declared = VersionDefinition {
        wake_up_queue_id: queue_id,
        wake_up_priority: wanted.wake_up_priority,
        execution_mode_code: wanted.execution_mode.to_db_code(),
        run_limit: binding_of(wanted.run_limit.as_ref(), resolved.limits),
        run_deadline: deadline,
        signal_name_ids: signal_ids,
    };
    finding_of(compare_version_definition(
        &stored.workflow,
        stored.version,
        &stored.definition,
        &declared,
    ))
}

/// The conflict of the run hooks of one stored version. A declared hook whose
/// target the registry does not know yet is a conflict: no stored version has it.
fn hooks_conflict(
    stored: &StoredVersion,
    wanted: &WorkflowVersionDeclaration,
    targets: &HookTargets<'_>,
) -> Result<Option<LiveFinding>, BrokerError> {
    let mut declared = Vec::with_capacity(wanted.run_hooks.len());
    for hook in &wanted.run_hooks {
        let Some(target) = targets.get(hook) else {
            panic!("the target of the run hook {hook:?} was not read before its version");
        };
        match target {
            HookTarget::Registered(id) => declared.push(*id),
            HookTarget::NotRegistered => {
                return Ok(Some(stored.conflict(
                    "hook_target_ids",
                    format!("the end hook target {} is not registered", hook_text(hook)),
                )))
            }
            HookTarget::DeadlineNotStorable => return Ok(None),
        }
    }
    let declared = (!declared.is_empty()).then_some(declared);
    finding_of(compare_version_hooks(
        &stored.workflow,
        stored.version,
        stored.hook_target_ids.as_deref(),
        declared.as_deref(),
    ))
}

/// The target of a run hook in the words of a declaration. Pure.
fn hook_text(hook: &HookTargetSpec) -> String {
    match hook {
        HookTargetSpec::Task {
            task_name,
            deadline: EndHookDeadline::NoDeadline,
        } => format!("task `{task_name}` with no deadline"),
        HookTargetSpec::Task {
            task_name,
            deadline: EndHookDeadline::AfterEnd(length),
        } => format!("task `{task_name}` with a deadline of {length:?}"),
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => format!("workflow `{workflow_name}` version {version}"),
    }
}

async fn schedule_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let CodeSchedules::Set(set) = &declared.code_schedules else {
        return Ok(Vec::new());
    };
    let names = names_of(set.schedules.iter().map(|s| s.name.as_str()));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(names.len()));
    let read = SCHEDULE_OWNER_ROWS
        .bind()
        .value(&names)
        .value(&limit)
        .finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &SCHEDULE_OWNER_ROWS, "name")?;
        let owner = ScheduleOwner::of_stored(
            column(row, &SCHEDULE_OWNER_ROWS, "owner")?,
            column(row, &SCHEDULE_OWNER_ROWS, "schedule_set")?,
        );
        findings.extend(finding_of(owner.and_then(|owner| {
            refuse_schedule_name_of_another_owner(&name, &set.name, &owner)
        }))?);
    }
    Ok(findings)
}

async fn hook_target_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    hook_targets: &HookTargets<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let rows = read_on(conn, log, &HOOK_TARGET_COUNT.bind().finish(), deadline).await?;
    let stored_rows: i64 = match rows.first() {
        Some(row) => column(row, &HOOK_TARGET_COUNT, "target_rows")?,
        None => 0,
    };
    let new_targets = hook_targets
        .values()
        .filter(|target| **target == HookTarget::NotRegistered)
        .count();
    Ok(finding_of(refuse_hook_target_rows_above_maximum(
        stored_rows.saturating_add(bound(new_targets)),
    ))?
    .into_iter()
    .collect())
}

/// What the registry holds of the target of a declared run hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookTarget {
    /// The id of its row.
    Registered(i32),
    /// No row: the registration of this build writes one.
    NotRegistered,
    /// The deadline of the hook has no stored form: the registration refuses
    /// the declaration before it reads a target.
    DeadlineNotStorable,
}

/// The target of each run hook that the versions of a build declare.
type HookTargets<'a> = HashMap<&'a HookTargetSpec, HookTarget>;

/// Reads the target of each distinct run hook of `declared` in at most two
/// batched queries (one for task hooks and one for workflow version hooks).
async fn read_hook_targets<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &'a RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<HookTargets<'a>, BrokerError> {
    let hooks: HashSet<&HookTargetSpec> = declared
        .workflow_versions
        .iter()
        .flat_map(|version| version.run_hooks.iter())
        .collect();
    let mut targets = HashMap::with_capacity(hooks.len());
    let mut task_specs: Vec<(&'a HookTargetSpec, &'a str, i16, Option<i64>)> = Vec::new();
    let mut workflow_specs: Vec<(&'a HookTargetSpec, &'a str, i16)> = Vec::new();
    for hook in hooks {
        match hook {
            HookTargetSpec::Task {
                task_name,
                deadline: hook_deadline,
            } => match hook_deadline.stored() {
                Ok((kind, micros)) => {
                    task_specs.push((hook, task_name.as_str(), kind, micros));
                    let _none = targets.insert(hook, HookTarget::NotRegistered);
                }
                Err(_) => {
                    let _none = targets.insert(hook, HookTarget::DeadlineNotStorable);
                }
            },
            HookTargetSpec::WorkflowVersion {
                workflow_name,
                version,
            } => {
                workflow_specs.push((hook, workflow_name.as_str(), *version));
                let _none = targets.insert(hook, HookTarget::NotRegistered);
            }
        }
    }
    read_task_hook_targets_batch(conn, log, &task_specs, &mut targets, deadline).await?;
    read_workflow_hook_targets_batch(conn, log, &workflow_specs, &mut targets, deadline).await?;
    Ok(targets)
}

async fn read_task_hook_targets_batch<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    specs: &[(&'a HookTargetSpec, &'a str, i16, Option<i64>)],
    targets: &mut HookTargets<'a>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if specs.is_empty() {
        return Ok(());
    }
    let mut indices = Vec::with_capacity(specs.len());
    let mut names = Vec::with_capacity(specs.len());
    let mut kinds = Vec::with_capacity(specs.len());
    let mut micros = Vec::with_capacity(specs.len());
    for (idx, (_, name, kind, duration_us)) in specs.iter().enumerate() {
        indices.push(i32::try_from(idx).unwrap_or(i32::MAX));
        names.push(*name);
        kinds.push(*kind);
        micros.push(*duration_us);
    }
    let read = TASK_HOOK_TARGETS_BATCH
        .bind()
        .value(&indices)
        .value(&names)
        .value(&kinds)
        .value(&micros)
        .finish();
    for row in &read_on(conn, log, &read, deadline).await? {
        let idx: i32 = column(row, &TASK_HOOK_TARGETS_BATCH, "idx")?;
        let id: i32 = column(row, &TASK_HOOK_TARGETS_BATCH, "hook_target_id")?;
        if let Some((spec, _, _, _)) = usize::try_from(idx).ok().and_then(|i| specs.get(i)) {
            let _prev = targets.insert(spec, HookTarget::Registered(id));
        }
    }
    Ok(())
}

async fn read_workflow_hook_targets_batch<'a>(
    conn: &mut PooledConnection,
    log: StatementLog,
    specs: &[(&'a HookTargetSpec, &'a str, i16)],
    targets: &mut HookTargets<'a>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if specs.is_empty() {
        return Ok(());
    }
    let mut indices = Vec::with_capacity(specs.len());
    let mut names = Vec::with_capacity(specs.len());
    let mut versions = Vec::with_capacity(specs.len());
    for (idx, (_, name, version)) in specs.iter().enumerate() {
        indices.push(i32::try_from(idx).unwrap_or(i32::MAX));
        names.push(*name);
        versions.push(*version);
    }
    let read = WORKFLOW_HOOK_TARGETS_BATCH
        .bind()
        .value(&indices)
        .value(&names)
        .value(&versions)
        .finish();
    for row in &read_on(conn, log, &read, deadline).await? {
        let idx: i32 = column(row, &WORKFLOW_HOOK_TARGETS_BATCH, "idx")?;
        let id: i32 = column(row, &WORKFLOW_HOOK_TARGETS_BATCH, "hook_target_id")?;
        if let Some((spec, _, _)) = usize::try_from(idx).ok().and_then(|i| specs.get(i)) {
            let _prev = targets.insert(spec, HookTarget::Registered(id));
        }
    }
    Ok(())
}
