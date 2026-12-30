//! The checks of the live check that read the facts of the workers: a live
//! worker that registered other task or cluster facts than this build
//! declares, a child process whose exit no worker saw, and waiting task runs
//! of a task whose registering worker is dead.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{bound, count_of, LiveFinding, FINDINGS_PER_CHECK_MAXIMUM};
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, ClusterSettingsDeclaration, TaskDeclaration,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::ops::worker_facts::{WorkerFactsRead, WorkerStateOfRow};
use perennial_core_store::broker::worker_state::ChildState;

static TASK_REGISTRATIONS: TypedStatement = TypedStatement::new(
    "check_live_task_registrations",
    "SELECT t.name, t.execution_mode, q.name AS queue, o.options_digest, t.registered_by \
     FROM perennial.perennial_task_names t \
     JOIN perennial.perennial_workers w ON w.worker_id = t.registered_by AND w.dead_at IS NULL AND w.stopped_at IS NULL \
     JOIN perennial.perennial_task_options o ON o.options_id = t.options_id \
     LEFT JOIN perennial.perennial_queues q ON q.queue_id = t.queue_id \
     WHERE t.name = ANY ($1::text[]) \
     ORDER BY t.name LIMIT $2::bigint",
    &[ParameterType::TextArray, ParameterType::Int8],
);

static CLUSTER_REGISTRATION: TypedStatement = TypedStatement::new(
    "check_live_cluster_registration",
    "SELECT c.stored_value_limit, c.cluster_cap, c.worker_snapshot_days, c.incident_record_days, \
            c.request_record_days, c.batches_at_once, c.registered_by \
     FROM perennial.perennial_cluster_settings c \
     JOIN perennial.perennial_workers w ON w.worker_id = c.registered_by AND w.dead_at IS NULL AND w.stopped_at IS NULL",
    &[],
);

static WAITING_RUNS_OF_DEAD_REGISTRANTS: TypedStatement = TypedStatement::new(
    "check_live_waiting_runs_of_dead_registrants",
    "SELECT t.name AS task_name, count(*) AS task_runs \
     FROM perennial.perennial_attempt_queue q \
     JOIN perennial.perennial_task_names t ON t.task_name_id = q.task_name_id \
     JOIN perennial.perennial_workers w ON w.worker_id = t.registered_by \
     WHERE q.state = 1 AND (w.dead_at IS NOT NULL OR w.stopped_at IS NOT NULL) \
     GROUP BY t.name ORDER BY t.name LIMIT $1::bigint",
    &[ParameterType::Int8],
);

/// The task facts that a live worker registered: what the row of a task name
/// stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RegisteredTask {
    pub name: String,
    pub execution_mode_code: Option<i16>,
    pub queue: Option<String>,
    pub options_digest: Uuid,
    pub registered_by: i32,
}

/// The findings that one registered task gives against its declaration, in the
/// order: mode, then queue and options. Pure.
pub(super) fn task_disagreements(
    registered: &RegisteredTask,
    declared: &TaskDeclaration,
) -> Vec<LiveFinding> {
    let mut findings = Vec::new();
    let declared_mode = declared.execution_mode().map(ExecutionMode::to_db_code);
    if registered.execution_mode_code != declared_mode {
        findings.push(LiveFinding::WorkersDisagreeOnTaskMode {
            task: registered.name.clone(),
            registered_mode_code: registered.execution_mode_code,
            declared_mode: declared.execution_mode(),
            registered_by: registered.registered_by,
        });
    }
    let queue_differs = registered.queue.as_deref() != declared.queue_name();
    let options_differ = registered.options_digest != declared.options.digest;
    if queue_differs || options_differ {
        findings.push(LiveFinding::WorkersDisagreeOnTaskQueueOrOptions {
            task: registered.name.clone(),
            queue_differs,
            options_differ,
            registered_by: registered.registered_by,
        });
    }
    findings
}

/// The cluster settings that a live worker registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RegisteredCluster {
    pub settings: ClusterSettingsDeclaration,
    pub registered_by: i32,
}

/// The cap of the registered row. The stripe count is not stored on the row,
/// so it is the declared one. Pure.
fn registered_cap(
    limit: Option<i32>,
    declared: &ClusterSettingsDeclaration,
) -> Option<ClusterCapDeclaration> {
    limit.map(|limit| ClusterCapDeclaration {
        limit,
        stripes: declared.cluster_cap.and_then(|cap| cap.stripes),
    })
}

/// The names of the cluster settings that differ between the registered and
/// the declared ones, in field order. The stripe count of the cluster cap is
/// not stored on the row, so it is not compared. Pure.
pub(super) fn cluster_differences(
    registered: &ClusterSettingsDeclaration,
    declared: &ClusterSettingsDeclaration,
) -> Vec<&'static str> {
    let pairs: [(&'static str, bool); 6] = [
        (
            "stored_value_limit",
            registered.stored_value_limit != declared.stored_value_limit,
        ),
        (
            "cluster_cap",
            registered.cluster_cap != declared.cluster_cap,
        ),
        (
            "worker_snapshot_days",
            registered.worker_snapshot_days != declared.worker_snapshot_days,
        ),
        (
            "incident_record_days",
            registered.incident_record_days != declared.incident_record_days,
        ),
        (
            "request_record_days",
            registered.request_record_days != declared.request_record_days,
        ),
        (
            "batches_at_once",
            registered.batches_at_once != declared.batches_at_once,
        ),
    ];
    pairs
        .into_iter()
        .filter_map(|(field, differs)| differs.then_some(field))
        .collect()
}

/// The findings of the facts that live workers registered. Both reads run on one
/// connection of `pool`: a second checkout while the first connection is held
/// can only end at the checkout timeout of a pool of one.
pub(super) async fn registration_findings(
    pool: &CorePool,
    log: StatementLog,
    tasks: &[TaskDeclaration],
    cluster: &ClusterSettingsDeclaration,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &TASK_REGISTRATIONS, deadline).await?;
    let names: Vec<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = TASK_REGISTRATIONS
        .bind()
        .value(&names)
        .value(&limit)
        .finish();
    let rows = read_on(&mut conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let registered = RegisteredTask {
            name: column(row, &TASK_REGISTRATIONS, "name")?,
            execution_mode_code: column(row, &TASK_REGISTRATIONS, "execution_mode")?,
            queue: column(row, &TASK_REGISTRATIONS, "queue")?,
            options_digest: column(row, &TASK_REGISTRATIONS, "options_digest")?,
            registered_by: column(row, &TASK_REGISTRATIONS, "registered_by")?,
        };
        if let Some(declared) = tasks.iter().find(|task| task.name == registered.name) {
            findings.extend(task_disagreements(&registered, declared));
        }
    }
    let rows = read_on(
        &mut conn,
        log,
        &CLUSTER_REGISTRATION.bind().finish(),
        deadline,
    )
    .await?;
    for row in &rows {
        let registered = RegisteredCluster {
            settings: ClusterSettingsDeclaration {
                stored_value_limit: column(row, &CLUSTER_REGISTRATION, "stored_value_limit")?,
                cluster_cap: registered_cap(
                    column(row, &CLUSTER_REGISTRATION, "cluster_cap")?,
                    cluster,
                ),
                worker_snapshot_days: column(row, &CLUSTER_REGISTRATION, "worker_snapshot_days")?,
                incident_record_days: column(row, &CLUSTER_REGISTRATION, "incident_record_days")?,
                request_record_days: column(row, &CLUSTER_REGISTRATION, "request_record_days")?,
                batches_at_once: column(row, &CLUSTER_REGISTRATION, "batches_at_once")?,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
                suspected_tasks:
                    perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
            },
            registered_by: column(row, &CLUSTER_REGISTRATION, "registered_by")?,
        };
        let fields = cluster_differences(&registered.settings, cluster);
        if !fields.is_empty() {
            findings.push(LiveFinding::WorkersDisagreeOnClusterSettings {
                fields,
                registered_by: registered.registered_by,
            });
        }
    }
    Ok(findings)
}

/// What the snapshots of the live workers show, from the facts that were read: one
/// finding for each child process that a worker killed and whose exit it did not
/// see, and one for each app database whose relay polls, because it has no LISTEN.
/// Pure.
pub(super) fn snapshot_findings_of(facts: &WorkerFactsRead) -> Vec<LiveFinding> {
    let mut findings = Vec::new();
    for worker in facts.reported() {
        let serving = match worker.state {
            WorkerStateOfRow::Live | WorkerStateOfRow::DrainRequested { .. } => true,
            WorkerStateOfRow::DeclaredDead { .. } | WorkerStateOfRow::Stopped { .. } => false,
        };
        if !serving {
            continue;
        }
        for child in &worker.snapshot.child_processes {
            match child.state {
                ChildState::Killed => findings.push(LiveFinding::ChildProcessExitNotSeen {
                    worker_id: worker.worker_id,
                    child_pid: child.pid,
                }),
                ChildState::Serving | ChildState::Closing | ChildState::Draining => {}
            }
        }
        let without_listen = &worker.snapshot.app_databases_without_listen;
        findings.extend(without_listen.iter().map(|database| {
            LiveFinding::AppDatabaseRelayWithoutListen {
                worker_id: worker.worker_id,
                database: database.name.clone(),
                since: database.since,
            }
        }));
    }
    findings
}

/// One finding for each task that has waiting task runs and whose newest
/// registration was written by a worker that is declared dead. A live worker
/// that registered the same facts before is not seen: the row of a task name
/// keeps its newest writer only.
pub(super) async fn orphaned_task_run_findings(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WAITING_RUNS_OF_DEAD_REGISTRANTS, deadline).await?;
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = WAITING_RUNS_OF_DEAD_REGISTRANTS
        .bind()
        .value(&limit)
        .finish();
    let rows = read_on(&mut conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let task_runs: i64 = column(row, &WAITING_RUNS_OF_DEAD_REGISTRANTS, "task_runs")?;
        findings.push(LiveFinding::TaskRunsWithoutLiveWorker {
            task: column(row, &WAITING_RUNS_OF_DEAD_REGISTRANTS, "task_name")?,
            task_runs: count_of(
                WAITING_RUNS_OF_DEAD_REGISTRANTS.name(),
                "task_runs",
                task_runs,
            )?,
        });
    }
    Ok(findings)
}
