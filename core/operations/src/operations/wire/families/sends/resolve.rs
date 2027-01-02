//! What a build of a creating call reads and makes before the prepare step:
//! the id of a retention class, the location of a workflow run, the run ids of
//! a client whose ids come from the database clock, and the prepare settings.
//!
//! Each function reads at most one registry row or one run location; none
//! writes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use uuid::Uuid;

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::wire::families::sends::values::{OnceWire, RetentionWire};
use crate::operations::wire::operation::BuildContext;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::send_defaults_cache::{
    QueueOfTask, RegistryDigest, RouteOnQueue, RunLimitOfTask, TaskSendDefaults,
};
use perennial_core_db::db::{ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::task::retry::stored_max_retries;
use perennial_core_model::refusal::{
    CoreComponent, DefectCause, Failure, RefusalKind, StoredWhat, WorkflowRunId,
};
use perennial_core_store::broker::claims::remember_class_of_row;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, first_row, read_on, StatementLog,
};
use perennial_core_store::broker::enqueue_task::SendTaskError;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::read_task_run_detail;
use perennial_core_store::broker::ops::database_time::read_database_time;
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::broker::workflow_reads::{
    locate_workflow_run, read_workflow_run_definition, WorkflowAbsenceReason, WorkflowReadOutcome,
    WorkflowRunDefinition, WorkflowRunLocation,
};
use perennial_core_store::history::enqueue::{PrepareSendConfig, SendValidationError};
use perennial_core_store::history::identity::keys::{task_key_digest, workflow_key_digest};
use perennial_core_store::history::identity::placement_group::IdPlacement;
use perennial_core_store::history::identity::uuid7::{
    mint_task_id_at_placed, mint_workflow_id_placed, Uuid7Error,
};
use perennial_core_store::history::reads::TaskReadOutcome;
use perennial_core_store::history::rerun::{end_kind_of, retention_class_of_rerun, TaskRerunError};
use perennial_core_store::workflow_engine::start::PrepareWorkflowStartConfig;

/// The class of a period retention of a family, with what [`remember_class_of_row`] keeps of it.
pub(crate) static PERIOD_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_period_class",
    "SELECT retention_class_id, kind AS class_kind, leaf_days AS class_leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND kind = $2 AND period_days = $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The forever class of a family, with what [`remember_class_of_row`] keeps of it.
pub(crate) static FOREVER_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_forever_class",
    "SELECT retention_class_id, kind AS class_kind, leaf_days AS class_leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND kind = $2",
    &[ParameterType::Int2, ParameterType::Int2],
);

/// The site of a read of a build: it writes nothing.
pub(crate) fn build_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The refusal of a task that no worker registered. Its text names who
/// registers it: a program that starts its first worker and sends at once
/// meets this refusal. Pure.
pub fn task_not_registered(task_name: &str) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::TaskNotRegistered),
        &format!(
            "no worker registered the task {task_name}; a worker registers its definitions when \
             it starts"
        ),
    )
}

/// As [`task_not_registered`], for a version of a workflow. Pure.
pub fn workflow_version_not_registered(workflow_name: &str, version: i16) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
        &format!(
            "no worker registered version {version} of the workflow {workflow_name}; a worker \
             registers its definitions when it starts"
        ),
    )
}

/// The id of the retention class of `family` that `retention` names, read
/// from the registry.
///
/// Errors: `DeployError(RETENTION_CLASS_NOT_REGISTERED)` when no worker
/// registered the class; the failure of the read.
pub(crate) async fn retention_class_id(
    on: &Connected,
    call: CallName,
    family: RetentionFamily,
    retention: RetentionWire,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let family_code = family.as_i16();
    let kind = match retention {
        RetentionWire::Days(days) => RetentionKind::Period { days: days.get() },
        RetentionWire::Forever => RetentionKind::Forever,
    };
    if let Some(known) = pool.send_defaults().class(family, kind) {
        return Ok(known);
    }
    let kind_code = kind.code();
    let period_days = kind.period_days();
    let statement = match period_days {
        Some(_) => &PERIOD_CLASS,
        None => &FOREVER_CLASS,
    };
    let mut connection = checkout_batch(pool, statement, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let bound = match &period_days {
        Some(days) => statement
            .bind()
            .value(&family_code)
            .value(&kind_code)
            .value(days)
            .finish(),
        None => statement
            .bind()
            .value(&family_code)
            .value(&kind_code)
            .finish(),
    };
    let rows = read_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            &format!("no worker registered the {family:?} retention {retention:?}"),
        ));
    };
    let class_id: i16 =
        column(&row, statement, "retention_class_id").map_err(|error| error.failure(&site))?;
    remember_class_of_row(pool, statement, &row, (family, class_id))
        .map_err(|error| error.failure(&site))?;
    pool.send_defaults().remember_class(family, kind, class_id);
    Ok(class_id)
}

/// What the registry gives the sends of the task `$1`: the ids that a send writes with the digest
/// of the registry, its stored options, its queue, and its retention class with what
/// [`remember_class_of_row`] keeps of it. The queues `$2`, as far as they are registered, have one
/// place each in three lists. A task that no queue runs has no queue, no route and no class.
///
/// It is one statement, so every id comes from the registry of the digest.
pub(crate) static TASK_DEFAULTS: TypedStatement = TypedStatement::new(
    "wire_task_send_defaults",
    "SELECT s.registry_digest, t.task_name_id, t.options_id, o.options AS task_options, \
            t.run_limit_id IS NOT NULL AS has_run_limit, \
            q.priority AS queue_priority, r.route_id, \
            t.retention_class_id AS retention_class_id, \
            c.kind AS class_kind, c.leaf_days AS class_leaf_days, \
            coalesce(named.queues, '{}'::text[]) AS named_queues, \
            coalesce(named.priorities, '{}'::smallint[]) AS named_priorities, \
            coalesce(named.routes, '{}'::integer[]) AS named_routes \
     FROM perennial.perennial_task_names t \
     JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
     LEFT JOIN perennial.perennial_cluster_settings s ON true \
     LEFT JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
     LEFT JOIN perennial.perennial_claim_routes r \
       ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
     LEFT JOIN perennial.perennial_retention_classes c \
       ON c.retention_class_id = t.retention_class_id \
     LEFT JOIN LATERAL ( \
         SELECT pg_catalog.array_agg(n.name) AS queues, \
                pg_catalog.array_agg(n.priority) AS priorities, \
                pg_catalog.array_agg(nr.route_id) AS routes \
         FROM perennial.perennial_queues n \
         LEFT JOIN perennial.perennial_claim_routes nr \
           ON nr.kind = 1 AND nr.queue_id = n.queue_id AND nr.execution_mode = t.execution_mode \
         WHERE n.name = ANY ($2::text[]) \
     ) named ON true \
     WHERE t.name = $1",
    &[ParameterType::Text, ParameterType::TextArray],
);

/// The columns of a row of [`TASK_DEFAULTS`].
struct TaskDefaultsRow {
    /// `None` when no registration wrote the cluster settings.
    registry_digest: Option<Uuid>,
    task_name_id: i32,
    options_id: i32,
    options: Vec<u8>,
    has_run_limit: bool,
    queue_priority: Option<i16>,
    route_id: Option<i32>,
    retention_class_id: Option<i16>,
    named_queues: Vec<String>,
    named_priorities: Vec<i16>,
    named_routes: Vec<Option<i32>>,
}

impl TaskDefaultsRow {
    fn of(row: &Row) -> Result<Self, RowDecodeError> {
        let from = &TASK_DEFAULTS;
        Ok(Self {
            registry_digest: column(row, from, "registry_digest")?,
            task_name_id: column(row, from, "task_name_id")?,
            options_id: column(row, from, "options_id")?,
            options: column(row, from, "task_options")?,
            has_run_limit: column(row, from, "has_run_limit")?,
            queue_priority: column(row, from, "queue_priority")?,
            route_id: column(row, from, "route_id")?,
            retention_class_id: column(row, from, "retention_class_id")?,
            named_queues: column(row, from, "named_queues")?,
            named_priorities: column(row, from, "named_priorities")?,
            named_routes: column(row, from, "named_routes")?,
        })
    }
}

/// A queue with the priority `priority`, on which the task has the route `route`. Pure.
fn queue_of_task(priority: i16, route: Option<i32>) -> QueueOfTask {
    QueueOfTask {
        priority,
        route: match route {
            Some(route_id) => RouteOnQueue::Registered { route_id },
            None => RouteOnQueue::NotRegistered,
        },
    }
}

/// The registered retention class of a workflow version, with what
/// [`remember_class_of_row`] keeps of it.
pub(crate) static WORKFLOW_DEFAULT_RETENTION: TypedStatement = TypedStatement::new(
    "wire_workflow_default_retention",
    "SELECT v.retention_class_id, c.kind AS class_kind, c.leaf_days AS class_leaf_days \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
     JOIN perennial.perennial_retention_classes c \
       ON c.retention_class_id = v.retention_class_id \
     WHERE w.name = $1 AND v.version = $2",
    &[ParameterType::Text, ParameterType::Int2],
);

/// The registered default retention class of `task_name`. The schema
/// (`perennial_task_names_shape_by_kind`) requires a class for every queued
/// task, so `None` is a broken storage invariant.
pub(crate) fn task_default_retention_class_id(
    task_name: &str,
    class_id: Option<i16>,
) -> Result<i16, Failure> {
    assert!(
        class_id.is_some(),
        "queued task {task_name} has no retention_class_id"
    );
    class_id.ok_or_else(|| {
        defect(
            DefectCause::StoredValueCorrupt {
                what: StoredWhat::RowShape,
            },
            CoreComponent::Conversion,
        )
    })
}

/// The registered default retention class of workflow `workflow_name` version
/// `version`. The schema (`perennial_workflow_versions.retention_class_id`) is
/// `NOT NULL`. The pool remembers what the read gave.
///
/// Errors: `DeployError(WORKFLOW_VERSION_NOT_REGISTERED)` when the version is
/// absent.
pub async fn workflow_default_retention_class_id(
    on: &Connected,
    call: CallName,
    workflow_name: &str,
    version: i16,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &WORKFLOW_DEFAULT_RETENTION, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let name_text = workflow_name.to_owned();
    let bound = WORKFLOW_DEFAULT_RETENTION
        .bind()
        .value(&name_text)
        .value(&version)
        .finish();
    let rows = read_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(workflow_version_not_registered(workflow_name, version));
    };
    let class_id: i16 = column(&row, &WORKFLOW_DEFAULT_RETENTION, "retention_class_id")
        .map_err(|error| error.failure(&site))?;
    let class = (RetentionFamily::Workflow, class_id);
    remember_class_of_row(pool, &WORKFLOW_DEFAULT_RETENTION, &row, class)
        .map_err(|error| error.failure(&site))?;
    pool.send_defaults()
        .remember_workflow_class(workflow_name, version, class_id);
    Ok(class_id)
}

/// As [`workflow_default_retention_class_id`], from what the pool remembers when it
/// remembers the class, and whether the pool remembered it. Only for the start of one
/// run, which compares a remembered class with the registry before it writes
/// (`operations::sends::workflow_start::class_of_version`).
///
/// Errors: as [`workflow_default_retention_class_id`].
pub(crate) async fn remembered_workflow_class(
    on: &Connected,
    call: CallName,
    workflow_name: &str,
    version: i16,
) -> Result<(i16, DefaultsOrigin), Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    match pools
        .main()
        .send_defaults()
        .workflow_class(workflow_name, version)
    {
        Some(class) => Ok((class, DefaultsOrigin::Remembered)),
        None => workflow_default_retention_class_id(on, call, workflow_name, version)
            .await
            .map(|class| (class, DefaultsOrigin::ReadForThisCall)),
    }
}

/// Resolves the retention class id of each task send item: explicit values via
/// [`retention_class_id`], absent values via `default_class_id`.
pub(crate) async fn resolve_task_retention_classes(
    on: &Connected,
    call: CallName,
    task_name: &str,
    default_class_id: Option<i16>,
    retentions: &[Option<RetentionWire>],
) -> Result<Vec<i16>, Failure> {
    let mut read: HashMap<RetentionWire, i16> = HashMap::new();
    let mut ids = Vec::with_capacity(retentions.len());
    for retention in retentions {
        let id = match retention {
            Some(ret) => match read.get(ret) {
                Some(id) => *id,
                None => {
                    let id = retention_class_id(on, call, RetentionFamily::Task, *ret).await?;
                    let _earlier: Option<i16> = read.insert(*ret, id);
                    id
                }
            },
            None => task_default_retention_class_id(task_name, default_class_id)?,
        };
        ids.push(id);
    }
    Ok(ids)
}

/// Resolves the retention class id of each workflow start item: explicit
/// values via [`retention_class_id`], absent values via the version's
/// registered default class (read at most once).
pub(crate) async fn resolve_workflow_retention_classes(
    on: &Connected,
    call: CallName,
    workflow_name: &str,
    version: i16,
    retentions: &[Option<RetentionWire>],
) -> Result<Vec<i16>, Failure> {
    let mut read: HashMap<RetentionWire, i16> = HashMap::new();
    let mut default_class: Option<i16> = None;
    let mut ids = Vec::with_capacity(retentions.len());
    for retention in retentions {
        let id = match retention {
            Some(ret) => match read.get(ret) {
                Some(id) => *id,
                None => {
                    let id = retention_class_id(on, call, RetentionFamily::Workflow, *ret).await?;
                    let _earlier: Option<i16> = read.insert(*ret, id);
                    id
                }
            },
            None => match default_class {
                Some(id) => id,
                None => {
                    let id = workflow_default_retention_class_id(on, call, workflow_name, version)
                        .await?;
                    default_class = Some(id);
                    id
                }
            },
        };
        ids.push(id);
    }
    Ok(ids)
}

/// The defaults of a send of the task `task_name`, with the queues `queues`
/// that its items name.
///
/// Errors: as [`defaults_of_row`]; the failure of the read.
pub async fn task_send_defaults(
    on: &Connected,
    call: CallName,
    task_name: &str,
    queues: &[&str],
) -> Result<TaskSendDefaults, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &TASK_DEFAULTS, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let bound = TASK_DEFAULTS
        .bind()
        .value(&task_name)
        .value(&queues)
        .finish();
    let rows = read_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let row = first_row(rows).ok_or_else(|| task_not_registered(task_name))?;
    let defaults = defaults_of_row(&row, (task_name, queues), &site)?;
    if let Some(class_id) = defaults.retention_class_id {
        remember_class_of_row(
            pool,
            &TASK_DEFAULTS,
            &row,
            (RetentionFamily::Task, class_id),
        )
        .map_err(|error| error.failure(&site))?;
    }
    pool.send_defaults().remember(&defaults);
    Ok(defaults)
}

/// The defaults of a send of the task `task_name` with the queues `queues`, from `row`, its row
/// of [`TASK_DEFAULTS`]. The caller answers a task that has no row ([`task_not_registered`]).
/// Pure.
///
/// Errors: `DeployError(TASK_NOT_QUEUED)` for a task that is registered
/// without a queue (such as a database step task);
/// `DeployError(QUEUE_NOT_REGISTERED)` for a queue that is not registered, and
/// `DeployError(CLUSTER_SETTINGS_NOT_REGISTERED)` when no registration wrote the cluster
/// settings, both as the apply of the send answers. A stored retry
/// policy that does not read is a defect: the registration refuses it.
pub(crate) fn defaults_of_row(
    row: &Row,
    (task_name, queues): (&str, &[&str]),
    site: &CallSite,
) -> Result<TaskSendDefaults, Failure> {
    let row = TaskDefaultsRow::of(row).map_err(|error| error.failure(site))?;
    let queue_priority = row.queue_priority.ok_or_else(|| {
        Failure::refused(
            RefusalKind::Deploy(DeployCode::TaskNotQueued),
            &format!("task {task_name} is not a queued task"),
        )
    })?;
    let max_attempts = max_attempts_of_options(&row.options)?;
    let named_queues: HashMap<String, QueueOfTask> = row
        .named_queues
        .into_iter()
        .zip(row.named_priorities)
        .zip(row.named_routes)
        .map(|((name, priority), route)| (name, queue_of_task(priority, route)))
        .collect();
    if let Some(queue) = queues
        .iter()
        .find(|queue| !named_queues.contains_key(**queue))
    {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::QueueNotRegistered),
            &format!("queue {queue} is not registered"),
        ));
    }
    let registry = row
        .registry_digest
        .ok_or_else(|| SendTaskError::ClusterSettingsNotRegistered.failure(site))?;
    Ok(TaskSendDefaults {
        registry: RegistryDigest::of_stored(registry),
        task_name: task_name.into(),
        task_name_id: row.task_name_id,
        options_id: row.options_id,
        max_attempts,
        run_limit: match row.has_run_limit {
            true => RunLimitOfTask::Limited,
            false => RunLimitOfTask::Unlimited,
        },
        retention_class_id: row.retention_class_id,
        own_queue: queue_of_task(queue_priority, row.route_id),
        named_queues,
    })
}

/// Where the defaults of one send, or the retention class of one start, came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefaultsOrigin {
    /// A read of the registry for this call. The call writes what it read.
    ReadForThisCall,
    /// The memory of the pool. Nothing compared them with the registry yet: the first
    /// statement of the call does, or a read when that statement writes nothing, and a
    /// repeat that must write does.
    Remembered,
}

/// As [`task_send_defaults`], from what the pool remembers when it remembers all of it,
/// and whether the pool remembered them. Only for a send that compares remembered
/// defaults with the registry before it writes ([`perennial_core_store::broker::send_in_one_statement`]).
///
/// Errors: as [`task_send_defaults`].
pub(crate) async fn remembered_task_send_defaults(
    on: &Connected,
    call: CallName,
    task_name: &str,
    queues: &[&str],
) -> Result<(TaskSendDefaults, DefaultsOrigin), Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    match pools.main().send_defaults().find(task_name, queues) {
        Some(defaults) => Ok((defaults, DefaultsOrigin::Remembered)),
        None => task_send_defaults(on, call, task_name, queues)
            .await
            .map(|defaults| (defaults, DefaultsOrigin::ReadForThisCall)),
    }
}

/// The attempts of a task from its stored options: the first run and the
/// retries of its retry policy.
pub fn max_attempts_of_options(options: &[u8]) -> Result<i16, Failure> {
    let unreadable = || {
        defect(
            DefectCause::StoredValueCorrupt {
                what: StoredWhat::SerializedJson,
            },
            CoreComponent::Conversion,
        )
    };
    let text = std::str::from_utf8(options).map_err(|_| unreadable())?;
    let retries = stored_max_retries(Some(text)).map_err(|_| unreadable())?;
    i16::try_from(retries.saturating_add(1)).map_err(|_| unreadable())
}

/// The facts of a rerun that its source task run gives: the task and the
/// retention class of the new run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskRerunSource {
    pub task_name: String,
    /// The class of the source, or of its task for a step run or a hook run.
    pub retention_class_id: i16,
}

/// The task of the task run `source` and the retention class of its rerun.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention` or
/// `RunNotFoundMayStillCommit` for a source that the read does not find; the
/// refusal of [`retention_class_of_rerun`]; the failure of the reads.
pub(crate) async fn task_rerun_source(
    on: &Connected,
    call: CallName,
    source: Uuid,
) -> Result<TaskRerunSource, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let found = read_task_run_detail(
        pools.main(),
        on.statement_log(),
        source,
        None,
        Some(on.codec().as_ref()),
        None,
    )
    .await
    .map_err(|error| TaskRerunError::Read(error).failure(&site))?;
    let detail = match found {
        TaskReadOutcome::Found(detail) => detail,
        TaskReadOutcome::Absent { reason, .. } => {
            return Err(crate::operations::sends::task_send::convert::absent_source_failure(reason))
        }
    };
    let run = detail.run;
    let retention_class_id = retention_class_of_rerun(
        pools.main(),
        on.statement_log(),
        &run,
        end_kind_of(&detail.state),
    )
    .await
    .map_err(|error| error.failure(&site))?;
    Ok(TaskRerunSource {
        task_name: run.task_name,
        retention_class_id,
    })
}

/// The workflow class of the lowest id.
pub(crate) static FIRST_WORKFLOW_CLASS: TypedStatement = TypedStatement::new(
    "wire_first_workflow_class",
    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
     WHERE family = $1 ORDER BY retention_class_id LIMIT 1",
    &[ParameterType::Int2],
);

/// The retention class of the row that holds a call about a workflow run that
/// the call did not find: the workflow class of the lowest id. The class of
/// the run is not known (the run may start in the caller's own transaction),
/// and a held call needs a registered workflow class to take its id range.
///
/// Errors: `DeployError(RETENTION_CLASS_NOT_REGISTERED)` when no worker
/// registered a workflow class; the failure of the read.
pub(crate) async fn holding_class_of_workflow_calls(
    on: &Connected,
    call: CallName,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let family_code = RetentionFamily::Workflow.as_i16();
    let mut connection = checkout_batch(pool, &FIRST_WORKFLOW_CLASS, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let bound = FIRST_WORKFLOW_CLASS.bind().value(&family_code).finish();
    let rows = read_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            "no worker registered a workflow retention class",
        ));
    };
    column(&row, &FIRST_WORKFLOW_CLASS, "retention_class_id").map_err(|error| error.failure(&site))
}

/// Where the workflow run `run` lives: its retention class.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention` or
/// `RunNotFoundMayStillCommit` for a run that the read does not find; the
/// failure of the read.
pub(crate) async fn workflow_location(
    on: &Connected,
    call: CallName,
    run: WorkflowRunId,
) -> Result<WorkflowRunLocation, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let found = locate_workflow_run(pools.main(), on.statement_log(), run.uuid())
        .await
        .map_err(|error| error.failure(&site))?;
    match found {
        WorkflowReadOutcome::Found(location) => Ok(location),
        WorkflowReadOutcome::Absent(reason) => {
            let detail = format!("no workflow run {} is found", run.uuid());
            let kind = match reason {
                WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
                WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
                WorkflowAbsenceReason::RunDroppedOutsideRetention => {
                    RefusalKind::RunDroppedOutsideRetention
                }
                WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                    RefusalKind::RunNotFoundMayStillCommit
                }
            };
            Err(Failure::refused(kind, &detail))
        }
    }
}

/// The workflow, version and form of the workflow run at `location`: what a
/// rerun of it is a run of. The read decodes no value of the run, so a value
/// that no codec reads does not fail it.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention` or
/// `RunNotFoundMayStillCommit` for a run that the read does not find; the
/// failure of the read.
pub async fn workflow_definition(
    pool: &perennial_core_db::db::CorePool,
    log: StatementLog,
    call: CallName,
    location: WorkflowRunLocation,
) -> Result<WorkflowDefinition, Failure> {
    let run = location.workflow_run_id;
    let class = Some(location.retention_class_id);
    let found = read_workflow_run_definition(pool, log, run, class)
        .await
        .map_err(|error| error.failure(&build_site(call)))?;
    definition_of_read(found, run)
}

/// What the workflow run `run` is a run of, from the read `found`. Pure.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention` or
/// `RunNotFoundMayStillCommit` for an absent run.
pub(crate) fn definition_of_read(
    found: WorkflowReadOutcome<WorkflowRunDefinition>,
    run: Uuid,
) -> Result<WorkflowDefinition, Failure> {
    match found {
        WorkflowReadOutcome::Found(found) => Ok(WorkflowDefinition {
            workflow_name: found.workflow_name,
            version: found.version,
            form: found.form,
        }),
        WorkflowReadOutcome::Absent(reason) => {
            let detail = format!("no workflow run {run} is found");
            let kind = match reason {
                WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
                WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
                WorkflowAbsenceReason::RunDroppedOutsideRetention => {
                    RefusalKind::RunDroppedOutsideRetention
                }
                WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                    RefusalKind::RunNotFoundMayStillCommit
                }
            };
            Err(Failure::refused(kind, &detail))
        }
    }
}

/// Where the run ids of a call come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdSource {
    /// The wall clock: an id that the call does not name is minted by the
    /// prepare step.
    Wall,
    /// The database clock: ids are minted at `perennial_now()`, in
    /// milliseconds since the epoch.
    DatabaseNow { millis: i64 },
}

/// The source of the run ids of the client of `context`. A client on the
/// database clock reads `perennial_now()` once.
///
/// Errors: the failure of the read of the clock.
pub(crate) async fn id_source(
    context: &BuildContext<'_>,
    call: CallName,
) -> Result<IdSource, Failure> {
    match context.facts.ids {
        IdClock::Wall => Ok(IdSource::Wall),
        IdClock::DatabaseClock => {
            let site = build_site(call);
            let pools = context
                .connected
                .open_pools()
                .map_err(|error| error.failure(&site))?;
            let now = read_database_time(pools.main(), context.connected.statement_log())
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(IdSource::DatabaseNow {
                millis: now.timestamp_millis(),
            })
        }
    }
}

impl IdSource {
    /// The run id of an item: `given`, or none (the prepare step mints it from
    /// the wall clock and places it by the same rule), or one minted at the
    /// database clock and placed by `placement`, which runs only then.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn item_id(
        self,
        given: Option<Uuid>,
        placement: impl FnOnce() -> IdPlacement,
    ) -> Result<Option<Uuid>, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(Some(id)),
            (None, IdSource::Wall) => Ok(None),
            (None, IdSource::DatabaseNow { millis }) => {
                mint_task_id_at_placed(millis, placement()).map(Some)
            }
        }
    }

    /// An id that the call needs before its prepare step: `given`, or one
    /// minted from the clock of the client and placed by `placement`.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn required_id(
        self,
        given: Option<Uuid>,
        placement: IdPlacement,
    ) -> Result<Uuid, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(id),
            (None, IdSource::Wall) => mint_workflow_id_placed(placement),
            (None, IdSource::DatabaseNow { millis }) => mint_task_id_at_placed(millis, placement),
        }
    }
}

/// The placement of a new run of the task `task_name` with the key `key`: the
/// group of the key's digest, or any group with no key. Pure.
pub(crate) fn task_run_placement(task_name: &str, key: Option<&OnceWire>) -> IdPlacement {
    IdPlacement::of_key(key.map(|key| task_key_digest(task_name, &key.0.key)))
}

/// The placement of a new run of the workflow `workflow_name` with the key
/// `key`: the group of the key's digest, or any group with no key. Pure.
pub(crate) fn workflow_run_placement(workflow_name: &str, key: Option<&OnceWire>) -> IdPlacement {
    IdPlacement::of_key(key.map(|key| workflow_key_digest(workflow_name, &key.0.key)))
}

/// The failure of an id that the clock could not mint.
pub(crate) fn mint_failure(error: Uuid7Error, call: CallName) -> Failure {
    SendValidationError::IdGenerationFailed(error).failure(&build_site(call))
}

/// Whether an app with the setting `sends_and_starts` runs the creating calls.
/// Pure.
const fn sends_and_starts_enabled(sends_and_starts: SendsAndStarts) -> bool {
    match sends_and_starts {
        SendsAndStarts::Allowed => true,
        SendsAndStarts::TurnedOff => false,
    }
}

/// The settings of the prepare step of a task send: the codec of the app, its
/// stored value limit and its sends and starts rule.
pub(crate) fn send_config<'a>(context: &'a BuildContext<'a>) -> PrepareSendConfig<'a> {
    PrepareSendConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: context.facts.stored_value_limit_length(),
        sends_and_starts_enabled: sends_and_starts_enabled(context.facts.sends_and_starts),
    }
}

/// The settings of the prepare step of a workflow start.
pub(crate) fn start_config<'a>(context: &'a BuildContext<'a>) -> PrepareWorkflowStartConfig<'a> {
    PrepareWorkflowStartConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: context.facts.stored_value_limit_length(),
        sends_and_starts_enabled: sends_and_starts_enabled(context.facts.sends_and_starts),
    }
}

#[cfg(test)]
mod id_source_tests {
    use super::*;
    use perennial_core_model::core::SendOnce;
    use perennial_core_store::history::identity::placement_group::PlacementGroup;
    use perennial_core_store::history::identity::uuid7::{mint_task_id, uuid7_birth_at};

    const MILLIS: i64 = 1_796_688_123_456;

    fn key(text: &str) -> OnceWire {
        OnceWire(SendOnce::forever(text).expect("a key"))
    }

    fn group_number(id: Uuid) -> u16 {
        PlacementGroup::of_id(id).number()
    }

    /// The groups are of the fixed list of the prepare tests of the store
    /// (`TASK_KEY_GROUPS`, `WORKFLOW_KEY_GROUPS`), computed outside the crates.
    #[test]
    fn an_id_on_the_database_clock_takes_the_group_of_its_key_and_the_time_of_the_database() {
        let database = IdSource::DatabaseNow { millis: MILLIS };
        let task_key = key("inv-42");
        let task_run = database
            .item_id(None, || {
                task_run_placement("billing.charge", Some(&task_key))
            })
            .expect("an id")
            .expect("minted here");
        assert_eq!(group_number(task_run), 623);
        assert_eq!(
            uuid7_birth_at(task_run).map(|at| at.timestamp_millis()),
            Some(MILLIS)
        );

        let workflow_key = key("tenant-7:invoice-9");
        let placement = workflow_run_placement("checkout.order", Some(&workflow_key));
        let workflow_run = database.required_id(None, placement).expect("an id");
        assert_eq!(group_number(workflow_run), 2_381);
        assert_eq!(
            uuid7_birth_at(workflow_run).map(|at| at.timestamp_millis()),
            Some(MILLIS)
        );
    }

    #[test]
    fn an_id_that_the_prepare_step_mints_or_the_call_gives_computes_no_placement() {
        let no_placement = || -> IdPlacement { panic!("a placement that nothing mints with") };
        assert_eq!(IdSource::Wall.item_id(None, no_placement), Ok(None));
        let given = mint_task_id().expect("an id");
        let database = IdSource::DatabaseNow { millis: MILLIS };
        assert_eq!(database.item_id(Some(given), no_placement), Ok(Some(given)));
        assert_eq!(
            database.required_id(Some(given), IdPlacement::AnyGroup),
            Ok(given)
        );
    }

    #[test]
    fn a_rerun_id_on_either_clock_takes_the_group_of_its_source() {
        for _ in 0..8 {
            let source = mint_task_id().expect("an id");
            let placement = IdPlacement::of_rerun_source(source);
            for ids in [IdSource::Wall, IdSource::DatabaseNow { millis: MILLIS }] {
                let rerun = ids.required_id(None, placement).expect("an id");
                assert_eq!(PlacementGroup::of_id(rerun), PlacementGroup::of_id(source));
            }
            let rerun = IdSource::DatabaseNow { millis: MILLIS }
                .item_id(None, || placement)
                .expect("an id")
                .expect("minted here");
            assert_eq!(PlacementGroup::of_id(rerun), PlacementGroup::of_id(source));
        }
    }
}
