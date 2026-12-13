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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::{bound, LiveFinding, FINDINGS_PER_CHECK_MAXIMUM};
use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::conflicts::{
    compare_run_limit_definition, compare_task_run_limit, compare_version_definition,
    refuse_hook_target_rows_above_maximum, refuse_schedule_name_owned_by_data, RunLimitDefinition,
    ScheduleOwner, TaskRunLimitBinding, VersionDefinition,
};
use crate::broker::registries::{
    HookTargetSpec, RegistrationError, RegistrationRequest, RunLimitScope,
    WorkflowVersionDeclaration, RESERVED_END_REQUEST_SIGNAL,
};
use crate::db::{CorePool, ParameterType, PooledConnection, TypedStatement, WorkDeadline};
use crate::workflow_engine::hooks::target_ids::{
    COUNT_HOOK_TARGETS_SQL, READ_TASK_HOOK_TARGET_SQL, READ_WORKFLOW_HOOK_TARGET_SQL,
};

static RUN_LIMIT_ROWS: TypedStatement = TypedStatement::new(
    "check_live_run_limit_rows",
    "SELECT name, run_limit_id, \
            CASE WHEN place_reuse_after IS NULL THEN NULL \
                 ELSE ROUND(EXTRACT(EPOCH FROM place_reuse_after) * 1000000)::bigint END \
                AS place_reuse_after_us, \
            when_full, key_field, scope \
     FROM horsies.horsies_run_limits WHERE name = ANY ($1::text[]) \
     ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static TASK_LIMIT_ROWS: TypedStatement = TypedStatement::new(
    "check_live_task_limit_rows",
    "SELECT name, run_limit_id, run_limit_scope FROM horsies.horsies_task_names \
     WHERE name = ANY ($1::text[]) ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static QUEUE_ROWS: TypedStatement = TypedStatement::new(
    "check_live_queue_rows",
    "SELECT name, queue_id FROM horsies.horsies_queues WHERE name = ANY ($1::text[]) \
     ORDER BY name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static VERSION_ROWS: TypedStatement = TypedStatement::new(
    "check_live_version_rows",
    "SELECT f.name AS workflow, v.version, v.wake_up_queue_id, v.wake_up_priority, \
            v.execution_mode, v.run_limit_id, v.run_limit_scope, v.run_deadline_kind, \
            (EXTRACT(EPOCH FROM v.run_deadline_length) * 1000000)::int8 AS deadline_us, \
            v.signal_name_ids \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.name = ANY ($1::text[]) ORDER BY f.name, v.version LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static SIGNAL_ROWS: TypedStatement = TypedStatement::new(
    "check_live_signal_rows",
    "SELECT f.name AS workflow, sn.name AS signal, sn.signal_name_id \
     FROM horsies.horsies_signal_names sn \
     JOIN horsies.horsies_workflows f ON f.workflow_id = sn.workflow_id \
     WHERE f.name = ANY ($1::text[]) ORDER BY sn.signal_name_id LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static SCHEDULE_OWNER_ROWS: TypedStatement = TypedStatement::new(
    "check_live_schedule_owner_rows",
    "SELECT n.name, d.owner FROM horsies.horsies_schedule_names n \
     JOIN horsies.horsies_schedule_definitions d ON d.schedule_name_id = n.schedule_name_id \
     WHERE n.name = ANY ($1::text[]) ORDER BY n.name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static HOOK_TARGET_COUNT: TypedStatement =
    TypedStatement::new("check_live_hook_target_count", COUNT_HOOK_TARGETS_SQL, &[]);

static TASK_HOOK_TARGET: TypedStatement = TypedStatement::new(
    "check_live_task_hook_target",
    READ_TASK_HOOK_TARGET_SQL,
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

static WORKFLOW_HOOK_TARGET: TypedStatement = TypedStatement::new(
    "check_live_workflow_hook_target",
    READ_WORKFLOW_HOOK_TARGET_SQL,
    &[ParameterType::Text, ParameterType::Int2],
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
    /// The conflict of a refusal of the compare functions.
    ///
    /// Errors: [`NotAConflict`] for a refusal that is none of the five.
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
            RegistrationError::TaskRunLimitConflict { task_name, .. } => Ok(Self::TaskRunLimit {
                detail: "the run limit or its scope differs from the stored name row".to_owned(),
                task: task_name,
            }),
            RegistrationError::ScheduleNameOwnedByData { name } => {
                Ok(Self::ScheduleNameOwnedByData { schedule: name })
            }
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
            | RegistrationError::WorkflowFormConflict { .. }
            | RegistrationError::ReservedSignalName { .. }
            | RegistrationError::SignalOnGraphWorkflow { .. }
            | RegistrationError::SegmentLimitOnGraphVersion { .. }
            | RegistrationError::SegmentLimitMissing { .. }
            | RegistrationError::RunLimitWaitCycle { .. }
            | RegistrationError::ClusterCapWithPrefetch
            | RegistrationError::InvalidDeclaration(_)
            | RegistrationError::WorkerNotRegistered { .. }
            | RegistrationError::WorkerNotLive { .. }
            | RegistrationError::EndHookTargetRunLimitKeyedByInputField { .. }
            | RegistrationError::Statement(_)
            | RegistrationError::StoredCodeUnexpected { .. }
            | RegistrationError::HostNameInvalid { .. }
            | RegistrationError::RegistryIdRangeExhausted { .. }
            | RegistrationError::QueueNotRegistered { .. }
            | RegistrationError::WorkflowListedTwice { .. }
            | RegistrationError::QueuedTaskWithoutQueueName { .. }
            | RegistrationError::QueuedTaskWithoutExecutionMode { .. }
            | RegistrationError::DatabaseStepTaskWithQueueOrExecutionMode { .. }
            | RegistrationError::DatabaseStepTaskWithRunLimit { .. }
            | RegistrationError::EndHookTargetNotQueuedTask { .. }
            | RegistrationError::ScheduleTargetNotQueuedTask { .. }
            | RegistrationError::TaskScheduleRetentionClassNotOfTasks { .. }
            | RegistrationError::WorkflowScheduleRetentionClassNotOfWorkflows { .. }
            | RegistrationError::SchedulePriorityOutOfRange { .. }
            | RegistrationError::GraphVersionDeclaresObservedOrSentRuns { .. }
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
        Err(NotAConflict::OtherRefusal(other)) => Err(registration_error_row(&other)),
    }
}

/// The findings of the five registry conflicts, in the order: run limits,
/// task run limits, workflow versions, code schedules, end hook targets.
pub(super) async fn conflict_findings(
    pool: &CorePool,
    log: StatementLog,
    declared: &RegistrationRequest,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RUN_LIMIT_ROWS, deadline).await?;
    let limits = run_limit_ids(&mut conn, log, declared, deadline).await?;
    let mut findings = run_limit_findings(&mut conn, log, declared, deadline).await?;
    findings.extend(task_limit_findings(&mut conn, log, declared, &limits, deadline).await?);
    findings.extend(version_findings(&mut conn, log, declared, &limits, deadline).await?);
    findings.extend(schedule_findings(&mut conn, log, declared, deadline).await?);
    findings.extend(hook_target_findings(&mut conn, log, declared, deadline).await?);
    Ok(findings)
}

fn names_of<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    names.map(str::to_owned).collect()
}

async fn run_limit_ids(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<HashMap<String, i32>, BrokerError> {
    let mut wanted = names_of(declared.run_limits.iter().map(|limit| limit.name.as_str()));
    wanted.extend(names_of(declared.tasks.iter().filter_map(|task| {
        task.run_limit
            .as_ref()
            .map(|binding| binding.limit_name.as_str())
    })));
    wanted.extend(names_of(declared.workflow_versions.iter().filter_map(
        |version| {
            version
                .run_limit
                .as_ref()
                .map(|binding| binding.limit_name.as_str())
        },
    )));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(wanted.len()));
    let read = RUN_LIMIT_ROWS.bind().value(&wanted).value(&limit).finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut ids = HashMap::with_capacity(rows.len());
    for row in &rows {
        let name: String = column(row, &RUN_LIMIT_ROWS, "name")?;
        ids.insert(name, column(row, &RUN_LIMIT_ROWS, "run_limit_id")?);
    }
    Ok(ids)
}

async fn run_limit_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let names = names_of(declared.run_limits.iter().map(|limit| limit.name.as_str()));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(names.len()));
    let read = RUN_LIMIT_ROWS.bind().value(&names).value(&limit).finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &RUN_LIMIT_ROWS, "name")?;
        let scope_code: i16 = column(row, &RUN_LIMIT_ROWS, "scope")?;
        let stored = RunLimitDefinition {
            reuse_micros: column(row, &RUN_LIMIT_ROWS, "place_reuse_after_us")?,
            when_full_code: column(row, &RUN_LIMIT_ROWS, "when_full")?,
            key_field: column(row, &RUN_LIMIT_ROWS, "key_field")?,
            scope: RunLimitScope::from_i16(scope_code)
                .map_err(|error| registration_error_row(&error))?,
        };
        let Some(limit) = declared.run_limits.iter().find(|limit| limit.name == name) else {
            continue;
        };
        let reuse_micros = limit
            .place_reuse_after
            .and_then(|delay| i64::try_from(delay.as_micros()).ok());
        let wanted = RunLimitDefinition::declared(limit, reuse_micros);
        findings.extend(finding_of(compare_run_limit_definition(
            &name, &stored, &wanted,
        ))?);
    }
    Ok(findings)
}

/// A stored code outside its enum, as the row error of the statement.
fn registration_error_row(error: &RegistrationError) -> BrokerError {
    BrokerError::HistoryReadContract(format!(
        "a stored registry code is outside its enum: {error}"
    ))
}

fn binding_of(
    binding: Option<&crate::broker::registries::RunLimitBinding>,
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
    let rows = query_on(conn, log, &read, deadline).await?;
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
        let wanted = binding_of(task.run_limit.as_ref(), limits);
        findings.extend(finding_of(compare_task_run_limit(&name, stored, wanted))?);
    }
    Ok(findings)
}

/// The id of a queue name and of each signal name that the versions use.
struct ResolvedNames {
    queues: HashMap<String, i16>,
    signals: HashMap<(String, String), i32>,
}

async fn resolve_names(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<ResolvedNames, BrokerError> {
    let queue_names: Vec<String> = declared
        .workflow_versions
        .iter()
        .map(|version| version.wake_up_queue.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(queue_names.len()));
    let read = QUEUE_ROWS.bind().value(&queue_names).value(&limit).finish();
    let mut queues = HashMap::new();
    for row in &query_on(conn, log, &read, deadline).await? {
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
    for row in &query_on(conn, log, &read, deadline).await? {
        signals.insert(
            (
                column::<String>(row, &SIGNAL_ROWS, "workflow")?,
                column::<String>(row, &SIGNAL_ROWS, "signal")?,
            ),
            column::<i32>(row, &SIGNAL_ROWS, "signal_name_id")?,
        );
    }
    Ok(ResolvedNames { queues, signals })
}

/// The declared signal ids of `version`, ascending, or the name of a signal
/// that is not registered. Pure.
fn declared_signal_ids(
    version: &WorkflowVersionDeclaration,
    is_durable_function: bool,
    resolved: &ResolvedNames,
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

async fn version_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    limits: &HashMap<String, i32>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let resolved = resolve_names(conn, log, declared, deadline).await?;
    let workflows = names_of(
        declared
            .workflow_versions
            .iter()
            .map(|version| version.workflow_name.as_str()),
    );
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(workflows.len()) * 8);
    let read = VERSION_ROWS.bind().value(&workflows).value(&limit).finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let forms: BTreeMap<&str, bool> = declared
        .workflows
        .iter()
        .map(|workflow| {
            (
                workflow.name.as_str(),
                workflow.form == crate::broker::registries::WorkflowForm::DurableFunction,
            )
        })
        .collect();
    let mut findings = Vec::new();
    for row in &rows {
        let workflow: String = column(row, &VERSION_ROWS, "workflow")?;
        let version: i16 = column(row, &VERSION_ROWS, "version")?;
        let Some(wanted) = declared
            .workflow_versions
            .iter()
            .find(|candidate| candidate.workflow_name == workflow && candidate.version == version)
        else {
            continue;
        };
        let stored = VersionDefinition {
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
        };
        findings.extend(version_conflict(
            &workflow,
            version,
            &stored,
            wanted,
            forms.get(workflow.as_str()).copied().unwrap_or(false),
            (&resolved, limits),
        )?);
    }
    Ok(findings)
}

/// The finding of one stored version against its declaration. A declared queue
/// or signal that the registry does not know yet is a conflict of its field.
fn version_conflict(
    workflow: &str,
    version: i16,
    stored: &VersionDefinition,
    wanted: &WorkflowVersionDeclaration,
    is_durable_function: bool,
    (resolved, limits): (&ResolvedNames, &HashMap<String, i32>),
) -> Result<Option<LiveFinding>, BrokerError> {
    let conflict = |field: &'static str, detail: String| {
        Ok(Some(LiveFinding::RegistryConflict(
            RegistryConflict::VersionDefinition {
                workflow: workflow.to_owned(),
                version,
                field,
                detail,
            },
        )))
    };
    let Some(&queue_id) = resolved.queues.get(&wanted.wake_up_queue) else {
        return conflict(
            "wake_up_queue_id",
            format!("the queue `{}` is not registered", wanted.wake_up_queue),
        );
    };
    let signal_ids = match declared_signal_ids(wanted, is_durable_function, resolved) {
        Ok(ids) => ids,
        Err(missing) => {
            return conflict(
                "signal_name_ids",
                format!("the signal `{missing}` is not registered"),
            )
        }
    };
    let Ok(deadline) = wanted.run_deadline.stored() else {
        return Ok(None);
    };
    let declared = VersionDefinition {
        wake_up_queue_id: queue_id,
        wake_up_priority: wanted.wake_up_priority,
        execution_mode_code: wanted.execution_mode.as_i16(),
        run_limit: binding_of(wanted.run_limit.as_ref(), limits),
        run_deadline: deadline,
        signal_name_ids: signal_ids,
    };
    finding_of(compare_version_definition(
        workflow, version, stored, &declared,
    ))
}

async fn schedule_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let names = names_of(declared.code_schedules.iter().map(|s| s.name.as_str()));
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM.max(names.len()));
    let read = SCHEDULE_OWNER_ROWS
        .bind()
        .value(&names)
        .value(&limit)
        .finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let name: String = column(row, &SCHEDULE_OWNER_ROWS, "name")?;
        let owner_code: i16 = column(row, &SCHEDULE_OWNER_ROWS, "owner")?;
        if let Some(owner) = ScheduleOwner::of_stored(owner_code) {
            findings.extend(finding_of(refuse_schedule_name_owned_by_data(
                &name, owner,
            ))?);
        }
    }
    Ok(findings)
}

async fn hook_target_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let rows = query_on(conn, log, &HOOK_TARGET_COUNT.bind().finish(), deadline).await?;
    let stored_rows: i64 = match rows.first() {
        Some(row) => column(row, &HOOK_TARGET_COUNT, "target_rows")?,
        None => 0,
    };
    let mut new_targets: i64 = 0;
    let mut seen: HashSet<&HookTargetSpec> = HashSet::new();
    for spec in declared
        .workflow_versions
        .iter()
        .flat_map(|version| version.run_hooks.iter())
    {
        if seen.insert(spec) {
            new_targets += i64::from(hook_target_is_new(conn, log, spec, deadline).await?);
        }
    }
    Ok(finding_of(refuse_hook_target_rows_above_maximum(
        stored_rows.saturating_add(new_targets),
    ))?
    .into_iter()
    .collect())
}

/// Whether the registration would write a new row for the hook target `spec`.
async fn hook_target_is_new(
    conn: &mut PooledConnection,
    log: StatementLog,
    spec: &HookTargetSpec,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let rows = match spec {
        HookTargetSpec::Task {
            task_name,
            deadline: hook_deadline,
        } => match hook_deadline.stored() {
            Ok((kind, micros)) => {
                let read = TASK_HOOK_TARGET
                    .bind()
                    .value(task_name)
                    .value(&kind)
                    .value(&micros)
                    .finish();
                query_on(conn, log, &read, deadline).await?
            }
            Err(_) => return Ok(false),
        },
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => {
            let read = WORKFLOW_HOOK_TARGET
                .bind()
                .value(workflow_name)
                .value(version)
                .finish();
            query_on(conn, log, &read, deadline).await?
        }
    };
    let Some(row) = rows.first() else {
        return Ok(true);
    };
    let target: Option<i32> = match spec {
        HookTargetSpec::Task { .. } => column(row, &TASK_HOOK_TARGET, "hook_target_id")?,
        HookTargetSpec::WorkflowVersion { .. } => {
            column(row, &WORKFLOW_HOOK_TARGET, "hook_target_id")?
        }
    };
    Ok(target.is_none())
}
