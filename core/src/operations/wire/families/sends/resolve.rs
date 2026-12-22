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

use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_on, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::read_task_run_detail;
use crate::broker::ops::database_time::read_database_time;
use crate::broker::outbox::WorkflowDefinition;
use crate::broker::registries::{RegistrationError, RetentionFamily, RetentionKind, RunLimitScope};
use crate::broker::workflow_reads::{
    locate_workflow_run, read_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
    WorkflowRunLocation,
};
use crate::catalog::DeployCode;
use crate::check::CheckedClient;
use crate::client::{Connected, IdClock, SendsAndStarts};
use crate::core::history::enqueue::{
    DeclaredRunLimitBinding, PrepareSendConfig, RunLimitKeying, SendValidationError,
};
use crate::core::history::identity::uuid7::{mint_task_id_at, mint_workflow_id, Uuid7Error};
use crate::core::history::reads::TaskReadOutcome;
use crate::core::history::rerun::{end_kind_of, retention_class_of_rerun, TaskRerunError};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::operation::BuildContext;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect, RefusalKind,
    RefusalOf, StoredWhat, WorkflowRunId,
};
use crate::worker::retry::stored_max_retries;
use crate::workflow_engine::start::PrepareWorkflowStartConfig;

/// The class of a period retention of a family.
pub(crate) static PERIOD_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_period_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
     WHERE family = $1 AND kind = $2 AND period_days = $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The forever class of a family.
pub(crate) static FOREVER_CLASS: TypedStatement = TypedStatement::new(
    "wire_retention_forever_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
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
pub(crate) fn task_not_registered(task_name: &str) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::TaskNotRegistered),
        &format!(
            "no worker registered the task {task_name}; a worker registers its definitions when \
             it starts"
        ),
    )
}

/// As [`task_not_registered`], for a version of a workflow. Pure.
pub(crate) fn workflow_version_not_registered(workflow_name: &str, version: i16) -> Failure {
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
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            &format!("no worker registered the {family:?} retention {retention:?}"),
        ));
    };
    column(&row, statement, "retention_class_id").map_err(|error| error.failure(&site))
}

/// The queue priority and the stored options of a registered task, and the
/// priority of the queue that the task is registered on.
pub(crate) static TASK_DEFAULTS: TypedStatement = TypedStatement::new(
    "wire_task_send_defaults",
    "SELECT q.priority AS queue_priority, o.options AS task_options, \
            t.retention_class_id AS retention_class_id \
     FROM horsies.horsies_task_names t \
     JOIN horsies.horsies_task_options o ON o.options_id = t.options_id \
     LEFT JOIN horsies.horsies_queues q ON q.queue_id = t.queue_id \
     WHERE t.name = $1",
    &[ParameterType::Text],
);

/// The registered retention class of a workflow version.
pub(crate) static WORKFLOW_DEFAULT_RETENTION: TypedStatement = TypedStatement::new(
    "wire_workflow_default_retention",
    "SELECT v.retention_class_id \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_workflows w ON w.workflow_id = v.workflow_id \
     WHERE w.name = $1 AND v.version = $2",
    &[ParameterType::Text, ParameterType::Int2],
);

/// The priority of the queue that is registered under a name.
pub(crate) static QUEUE_PRIORITY: TypedStatement = TypedStatement::new(
    "wire_queue_priority",
    "SELECT priority FROM horsies.horsies_queues WHERE name = $1",
    &[ParameterType::Text],
);

/// What the registry gives a send for the facts that the call leaves out: the
/// attempts of the task, the priority of the queue that the task is
/// registered on, the priorities of the queues that the items name, and the
/// task's registered retention class (if any).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskSendDefaults {
    pub max_attempts: i16,
    pub(crate) task_queue_priority: i16,
    pub(crate) named_queues: HashMap<String, i16>,
    pub(crate) retention_class_id: Option<i16>,
}

impl TaskSendDefaults {
    /// The priority of a run that names `queue` and `priority`: its own
    /// priority, or the priority of its queue. `queue` must be a queue that
    /// [`task_send_defaults`] read.
    pub(crate) fn priority_of(&self, queue: Option<&str>, priority: Option<i16>) -> i16 {
        match (priority, queue) {
            (Some(priority), _) => priority,
            (None, None) => self.task_queue_priority,
            (None, Some(queue)) => self
                .named_queues
                .get(queue)
                .copied()
                .unwrap_or(self.task_queue_priority),
        }
    }
}

/// The registered default retention class of `task_name`. The schema
/// (`horsies_task_names_shape_by_kind`) requires a class for every queued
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
/// `version`. The schema (`horsies_workflow_versions.retention_class_id`) is
/// `NOT NULL`.
///
/// Errors: `DeployError(WORKFLOW_VERSION_NOT_REGISTERED)` when the version is
/// absent.
pub(crate) async fn workflow_default_retention_class_id(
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
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(workflow_version_not_registered(workflow_name, version));
    };
    column(&row, &WORKFLOW_DEFAULT_RETENTION, "retention_class_id")
        .map_err(|error| error.failure(&site))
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
/// Errors: `DeployError(TASK_NOT_REGISTERED)` for a task that is not
/// registered; `DeployError(TASK_NOT_QUEUED)` for a task that is registered
/// without a queue (such as a database step task);
/// `DeployError(QUEUE_NOT_REGISTERED)` for a queue that is not registered, as
/// the apply of the send answers; the failure of the reads. A stored retry
/// policy that does not read is a defect: the registration refuses it.
pub(crate) async fn task_send_defaults(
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
    let task_text = task_name.to_owned();
    let bound = TASK_DEFAULTS.bind().value(&task_text).finish();
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let row = first_row(rows).ok_or_else(|| task_not_registered(task_name))?;
    let queue_priority: Option<i16> =
        column(&row, &TASK_DEFAULTS, "queue_priority").map_err(|error| error.failure(&site))?;
    let task_queue_priority = queue_priority.ok_or_else(|| {
        Failure::refused(
            RefusalKind::Deploy(DeployCode::TaskNotQueued),
            &format!("task {task_name} is not a queued task"),
        )
    })?;
    let options: Vec<u8> =
        column(&row, &TASK_DEFAULTS, "task_options").map_err(|error| error.failure(&site))?;
    let retention_class_id: Option<i16> =
        column(&row, &TASK_DEFAULTS, "retention_class_id").map_err(|error| error.failure(&site))?;
    let max_attempts = max_attempts_of_options(&options)?;
    let mut named_queues = HashMap::new();
    for queue in queues {
        if named_queues.contains_key(*queue) {
            continue;
        }
        let queue_text = (*queue).to_owned();
        let bound = QUEUE_PRIORITY.bind().value(&queue_text).finish();
        let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
            .await
            .map_err(|error| error.failure(&site))?;
        let row = first_row(rows).ok_or_else(|| {
            Failure::refused(
                RefusalKind::Deploy(DeployCode::QueueNotRegistered),
                &format!("queue {queue} is not registered"),
            )
        })?;
        let priority: i16 =
            column(&row, &QUEUE_PRIORITY, "priority").map_err(|error| error.failure(&site))?;
        let _earlier: Option<i16> = named_queues.insert((*queue).to_owned(), priority);
    }
    Ok(TaskSendDefaults {
        max_attempts,
        task_queue_priority,
        named_queues,
        retention_class_id,
    })
}

/// The attempts of a task from its stored options: the first run and the
/// retries of its retry policy.
pub(crate) fn max_attempts_of_options(options: &[u8]) -> Result<i16, Failure> {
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

/// The facts of a rerun that its source task run gives: the task, the
/// retention class of the new run and the run limit that the source holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskRerunSource {
    pub task_name: String,
    /// The class of the source, or of its task for a step run or a hook run.
    pub retention_class_id: i16,
    pub run_limit: Option<DeclaredRunLimitBinding>,
}

/// The name and the scope of a run limit.
static RUN_LIMIT_BINDING: TypedStatement = TypedStatement::new(
    "wire_task_rerun_run_limit",
    "SELECT name, scope, key_field FROM horsies.horsies_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

/// The retention class and the run limit of the rerun of the task run
/// `source`. The key of an input-field limit is the key of the source run;
/// a limit keyed by the creating run counts no creating run, as every rerun of
/// the app or an operator does.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention` or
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
    let run_limit = match run.run_limit_id {
        None => None,
        Some(run_limit_id) => {
            let pool = pools.main();
            let deadline = pool.caller_work_deadline();
            let mut connection = checkout_batch(pool, &RUN_LIMIT_BINDING, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
            let bound = RUN_LIMIT_BINDING.bind().value(&run_limit_id).finish();
            let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
            let row = first_row(rows).ok_or_else(|| {
                Failure::refused(
                    RefusalKind::Deploy(DeployCode::RunLimitNotRegistered),
                    &format!(
                        "the source holds the run limit {run_limit_id}, which is not registered"
                    ),
                )
            })?;
            let name: String =
                column(&row, &RUN_LIMIT_BINDING, "name").map_err(|error| error.failure(&site))?;
            let scope: i16 =
                column(&row, &RUN_LIMIT_BINDING, "scope").map_err(|error| error.failure(&site))?;
            let key_field: Option<String> = column(&row, &RUN_LIMIT_BINDING, "key_field")
                .map_err(|error| error.failure(&site))?;
            let binding = LimitBinding {
                name,
                scope,
                key_field,
            };
            let limit = rerun_limit_of(binding, run.limit_key_digest)
                .map_err(|error| error.failure(&site))?;
            Some(limit)
        }
    };
    Ok(TaskRerunSource {
        task_name: run.task_name,
        retention_class_id,
        run_limit,
    })
}

/// The run limit that a rerun declares, read on the open transaction `tx`
/// (a database step): the binding of the source run, or none for a source
/// that holds no run limit.
///
/// Errors: the failure of the read at `site`; `RUN_LIMIT_NOT_REGISTERED` when
/// the binding is not there.
pub(crate) async fn rerun_limit_in(
    tx: &mut crate::db::Transaction<'_>,
    log: StatementLog,
    deadline: crate::db::WorkDeadline,
    run_limit_id: Option<i32>,
    source_key: Option<Uuid>,
    site: &CallSite,
) -> Result<Option<DeclaredRunLimitBinding>, Failure> {
    read_rerun_limit_in(tx, log, deadline, run_limit_id, source_key)
        .await
        .map_err(|error| error.failure(site))
}

/// Why the run limit that a rerun declares is not known.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RerunLimitError {
    /// No row registers the run limit that the source holds.
    #[error("the source holds the run limit {run_limit_id}, which is not registered")]
    NotRegistered { run_limit_id: i32 },
    /// The source holds no key of its input-field run limit.
    #[error("the source of a rerun holds no key of its input-field run limit")]
    SourceKeyMissing,
    /// The stored scope of the limit is no scope.
    #[error(transparent)]
    Scope(RegistrationError),
    /// The read failed, or its row does not decode.
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl RefusalOf for RerunLimitError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            Self::NotRegistered { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::RunLimitNotRegistered),
                &detail,
            ),
            Self::SourceKeyMissing => {
                Failure::refused(RefusalKind::Deploy(DeployCode::RunValueUnreadable), &detail)
            }
            Self::Scope(error) => error.failure(site),
            Self::Broker(error) => error.failure(site),
        }
    }
}

/// The run limit that a rerun declares, read on the open transaction `tx`: the
/// binding of the run limit `run_limit_id` that the source holds, with its key
/// `source_key`; none for a source that holds no run limit.
///
/// Errors: [`RerunLimitError`]; nothing is written.
pub(crate) async fn read_rerun_limit_in(
    tx: &mut crate::db::Transaction<'_>,
    log: StatementLog,
    deadline: crate::db::WorkDeadline,
    run_limit_id: Option<i32>,
    source_key: Option<Uuid>,
) -> Result<Option<DeclaredRunLimitBinding>, RerunLimitError> {
    let Some(run_limit_id) = run_limit_id else {
        return Ok(None);
    };
    let bound = RUN_LIMIT_BINDING.bind().value(&run_limit_id).finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = first_row(rows).ok_or(RerunLimitError::NotRegistered { run_limit_id })?;
    let binding = LimitBinding {
        name: column(&row, &RUN_LIMIT_BINDING, "name").map_err(BrokerError::from)?,
        scope: column(&row, &RUN_LIMIT_BINDING, "scope").map_err(BrokerError::from)?,
        key_field: column(&row, &RUN_LIMIT_BINDING, "key_field").map_err(BrokerError::from)?,
    };
    rerun_limit_of(binding, source_key).map(Some)
}

/// One row of [`RUN_LIMIT_BINDING`]: the registered limit of a rerun's source.
struct LimitBinding {
    name: String,
    scope: i16,
    key_field: Option<String>,
}

/// The run limit that a rerun declares, from the binding of its source: the
/// limit's name and keying (an input-field limit with the key field that the
/// limit stores), and the key of the source run.
fn rerun_limit_of(
    binding: LimitBinding,
    source_key: Option<Uuid>,
) -> Result<DeclaredRunLimitBinding, RerunLimitError> {
    let LimitBinding {
        name,
        scope,
        key_field,
    } = binding;
    let scope = RunLimitScope::from_i16(scope).map_err(RerunLimitError::Scope)?;
    match (scope, key_field, source_key) {
        (RunLimitScope::WholeLimit, _, _) => Ok(DeclaredRunLimitBinding::whole(name)),
        (RunLimitScope::CreatingRun, _, _) => Ok(DeclaredRunLimitBinding::creating_run(name, None)),
        (RunLimitScope::InputField, Some(key_field), Some(limit_key_digest)) => {
            Ok(DeclaredRunLimitBinding {
                limit_name: name,
                keying: RunLimitKeying::InputField { key_field },
                limit_key_digest,
            })
        }
        // CHECK `horsies_run_limits_scope_matches_key_field`.
        (RunLimitScope::InputField, None, _) => Err(RerunLimitError::Broker(BrokerError::from(
            RowDecodeError::Shape {
                statement: RUN_LIMIT_BINDING.name(),
                reason: format!("the input-field run limit {name:?} stores no key field"),
            },
        ))),
        (RunLimitScope::InputField, Some(_), None) => Err(RerunLimitError::SourceKeyMissing),
    }
}

/// The workflow class of the lowest id.
pub(crate) static FIRST_WORKFLOW_CLASS: TypedStatement = TypedStatement::new(
    "wire_first_workflow_class",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes \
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
    let rows = query_on(&mut connection, on.statement_log(), &bound, deadline)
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

/// The ids of the retention classes of `family` that `retentions` name, in
/// the order of `retentions`: one read for each distinct retention (at most
/// one for each item of a batch).
///
/// Errors: as [`retention_class_id`].
pub(crate) async fn retention_class_ids(
    on: &Connected,
    call: CallName,
    family: RetentionFamily,
    retentions: &[RetentionWire],
) -> Result<Vec<i16>, Failure> {
    let mut read: HashMap<RetentionWire, i16> = HashMap::new();
    let mut ids = Vec::with_capacity(retentions.len());
    for retention in retentions {
        let id = match read.get(retention) {
            Some(id) => *id,
            None => {
                let id = retention_class_id(on, call, family, *retention).await?;
                let _earlier: Option<i16> = read.insert(*retention, id);
                id
            }
        };
        ids.push(id);
    }
    Ok(ids)
}

/// Where the workflow run `run` lives: its retention class.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention` or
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
                WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                    RefusalKind::RunNotFoundMayStillCommit
                }
            };
            Err(Failure::refused(kind, &detail))
        }
    }
}

/// The workflow, version and form of the workflow run at `location`: what a
/// rerun of it is a run of.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention` or
/// `RunNotFoundMayStillCommit` for a run that the read does not find; the
/// failure of the read.
pub(crate) async fn workflow_definition(
    on: &Connected,
    call: CallName,
    location: &WorkflowRunLocation,
) -> Result<WorkflowDefinition, Failure> {
    let site = build_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&site))?;
    let found = read_workflow_run(
        pools.main(),
        on.statement_log(),
        location.workflow_run_id,
        Some(location.retention_class_id),
        None,
    )
    .await
    .map_err(|error| error.failure(&site))?;
    match found {
        WorkflowReadOutcome::Found(detail) => Ok(WorkflowDefinition {
            workflow_name: detail.run.workflow_name,
            version: detail.run.version,
            form: detail.run.form,
        }),
        WorkflowReadOutcome::Absent(reason) => {
            let detail = format!("no workflow run {} is found", location.workflow_run_id);
            let kind = match reason {
                WorkflowAbsenceReason::RunNotFound => RefusalKind::RunNotFound,
                WorkflowAbsenceReason::RunDroppedByRetention => RefusalKind::RunDroppedByRetention,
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
    /// The database clock: ids are minted at `horsies_now()`, in
    /// milliseconds since the epoch.
    DatabaseNow { millis: i64 },
}

/// The source of the run ids of the client of `context`. A client on the
/// database clock reads `horsies_now()` once.
///
/// Errors: the failure of the read of the clock.
pub(crate) async fn id_source(
    context: &BuildContext<'_>,
    call: CallName,
) -> Result<IdSource, Failure> {
    match context.ids {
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
    /// the wall clock), or one minted at the database clock.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn item_id(self, given: Option<Uuid>) -> Result<Option<Uuid>, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(Some(id)),
            (None, IdSource::Wall) => Ok(None),
            (None, IdSource::DatabaseNow { millis }) => mint_task_id_at(millis).map(Some),
        }
    }

    /// An id that the call needs before its prepare step: `given`, or one
    /// minted from the clock of the client.
    ///
    /// Errors: [`Uuid7Error`] for a clock outside the range of an id.
    pub(crate) fn required_id(self, given: Option<Uuid>) -> Result<Uuid, Uuid7Error> {
        match (given, self) {
            (Some(id), IdSource::Wall | IdSource::DatabaseNow { .. }) => Ok(id),
            (None, IdSource::Wall) => mint_workflow_id(),
            (None, IdSource::DatabaseNow { millis }) => mint_task_id_at(millis),
        }
    }
}

/// The failure of an id that the clock could not mint.
pub(crate) fn mint_failure(error: Uuid7Error, call: CallName) -> Failure {
    SendValidationError::IdGenerationFailed(error).failure(&build_site(call))
}

/// The stored value limit of the checked definitions, in bytes.
pub(crate) fn stored_value_limit(checked: &CheckedClient) -> usize {
    let limit = checked.definitions().cluster_settings.stored_value_limit;
    match usize::try_from(limit) {
        Ok(bytes) => bytes,
        Err(_) => HorsiesDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise(),
    }
}

/// Whether the client runs the creating calls.
fn sends_and_starts_enabled(checked: &CheckedClient) -> bool {
    match checked.config().sends_and_starts() {
        SendsAndStarts::Allowed => true,
        SendsAndStarts::TurnedOff => false,
    }
}

/// The settings of the prepare step of a task send: the codec of the client,
/// the stored value limit and the sends and starts rule of its check.
pub(crate) fn send_config<'a>(context: &'a BuildContext<'a>) -> PrepareSendConfig<'a> {
    PrepareSendConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: stored_value_limit(context.checked),
        sends_and_starts_enabled: sends_and_starts_enabled(context.checked),
    }
}

/// The settings of the prepare step of a workflow start.
pub(crate) fn start_config<'a>(context: &'a BuildContext<'a>) -> PrepareWorkflowStartConfig<'a> {
    PrepareWorkflowStartConfig {
        codec: Some(context.connected.codec().as_ref()),
        stored_value_limit: stored_value_limit(context.checked),
        sends_and_starts_enabled: sends_and_starts_enabled(context.checked),
    }
}
