//! Building and executing caller-transaction operations inside a durable
//! database step's open transaction ([`StepCall`]).
//!
//! All reads and writes of the sends, the starts, the signals and the reruns
//! run directly on the open step transaction with no extra pool checkout, so
//! isolated child processes with a single-connection pool never deadlock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::signals::{
    SignalInCallerAnswer, SignalOrStartWorkflowInCaller, SignalWorkflowInCaller,
};
use crate::operations::caller::step_call::StepCall;
use crate::operations::caller::task_send::refusals::RERUN_TASK_IN_CALLER_REFUSALS;
use crate::operations::caller::task_send::send::caller_site;
use crate::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer, RerunTaskRunInCaller,
    SendTaskBatchInCaller, SendTaskInCaller,
};
use crate::operations::caller::workflow_start::{
    CallerStartAnswer, CallerStartBatchAnswer, HeldCallAnswer, RerunWorkflowRunInCaller,
    StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use crate::operations::caller::CallerWorkflowRerunOutcome;
use crate::operations::dispatch::refusal_of_failure;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::reads::ExpectedDefinition;
use crate::operations::sends::task_send::convert::absent_source_failure;
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::wire::families::caller::database::{engine_record_name, CallerDatabaseWire};
use crate::operations::wire::families::caller::InCaller;
use crate::operations::wire::families::sends::build::{
    check_rerun_workflow, narrow, signal_keys, task_send_item, task_trace, workflow_start_item,
    workflow_target, workflow_trace, CallContract,
};
use crate::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest, SendTaskRequest,
    SignalOrStartWorkflowRequest, SignalWorkflowRequest, StartWorkflowBatchRequest,
    StartWorkflowRequest,
};
use crate::operations::wire::families::sends::resolve::{
    definition_of_read, max_attempts_of_options, mint_failure, task_default_retention_class_id,
    IdSource, FIRST_WORKFLOW_CLASS, FOREVER_CLASS, PERIOD_CLASS, QUEUE_PRIORITY, TASK_DEFAULTS,
    WORKFLOW_DEFAULT_RETENTION,
};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::operation::BuildFailure;
use crate::operations::wire::run::refusal_of_build;
use crate::operations::{CallName, CallSite, CallerOperation};
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{RetentionFamily, RetentionKind};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::{
    CallField, Failure, NameKind, Refusal, RefusalKind, RefusalSubject, RunId, SubjectTarget,
    TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::core_rows::{column, first_row, one_row, query_in, StatementLog};
use perennial_core_store::broker::history_reads::{read_task_run_detail_in, TaskRunRead};
use perennial_core_store::broker::ops::database_time::DATABASE_TIME;
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::broker::workflow_reads::{
    locate_workflow_run_in, read_workflow_run_definition_in, WorkflowAbsenceReason,
    WorkflowReadOutcome, WorkflowRunLocation,
};
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendBatch};
use perennial_core_store::history::reads::{TaskReadOutcome, TaskRunDetail};
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::history::rerun::steps::{end_kind_of, rerun_retention, RerunRetention};
use perennial_core_store::history::rerun::{
    CallerCommit, RerunKey, TaskRerunError, TaskRerunRequest, WorkflowRerunRequest,
};
use perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun;
use perennial_core_store::workflow_engine::signals::{
    SignalOrStartRequest, SignalSendRequest, SignalTargetKnowledge,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    WorkflowStartBatch,
};

fn require_perennial_database(wire: &CallerDatabaseWire) -> Result<AppDatabaseName, BuildFailure> {
    match wire {
        CallerDatabaseWire::Engine => Ok(engine_record_name()),
        CallerDatabaseWire::App(name) => Err(BuildFailure::Failed(Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::AppDatabaseNotInConfig,
                field: CallField::Database,
            },
            &format!(
                "a database step runs on the Perennial database only; app database {name:?} is not available"
            ),
        ))),
    }
}

/// The source of the run ids of the call `step`: the wall clock, or
/// `perennial_now()` read once on the step's transaction (a test runtime's
/// clock may run ahead of the wall clock).
///
/// Errors: the failure of the read of the clock.
async fn id_source_in(step: &mut StepCall<'_, '_>, call: CallName) -> Result<IdSource, Failure> {
    match step.ids {
        IdClock::Wall => Ok(IdSource::Wall),
        IdClock::DatabaseClock => {
            let site = build_site(call);
            let deadline = step.unit_deadline();
            let rows = query_in(step.tx, step.log, &DATABASE_TIME.bind().finish(), deadline)
                .await
                .map_err(|error| error.failure(&site))?;
            let row = one_row(rows, &DATABASE_TIME).map_err(|error| error.failure(&site))?;
            let now: DateTime<Utc> = column(&row, &DATABASE_TIME, "database_time")
                .map_err(|error| error.failure(&site))?;
            Ok(IdSource::DatabaseNow {
                millis: now.timestamp_millis(),
            })
        }
    }
}

/// The run id of an item: `given`, or none (the prepare step mints it from
/// the wall clock), or one minted at the clock of the step.
fn item_id_from(
    ids: IdSource,
    given: Option<uuid::Uuid>,
    call: CallName,
) -> Result<Option<uuid::Uuid>, Failure> {
    ids.item_id(given)
        .map_err(|error| mint_failure(error, call))
}

/// The site of a read on the transaction of the database step: the read ran on
/// the step's transaction, so a failure of it aborts that transaction and the
/// answer is a failed caller transaction, not a refusal to try again.
fn build_site(call: CallName) -> CallSite {
    caller_site(call)
}

fn contract_of<O: CallerOperation>() -> CallContract {
    CallContract {
        call: O::CALL,
        refusals: O::REFUSALS,
    }
}

/// The answer of a call in the step's transaction, or its refusal. The core
/// commits the step's transaction, so no caller's commit is watched
/// ([`CallerCommit::committed_by_the_core`]).
fn settle_step<O: CallerOperation>(
    target: SubjectTarget,
    result: Result<CallerCommit<O::Answer>, Failure>,
) -> Result<O::Answer, Refusal> {
    result
        .map(CallerCommit::committed_by_the_core)
        .map_err(|failure| {
            refusal_of_failure(
                failure,
                RefusalSubject {
                    call: O::CALL,
                    target,
                },
                O::REFUSALS,
            )
        })
}

fn send_config(codec: &dyn ValueCodec, stored_value_limit: usize) -> PrepareSendConfig<'_> {
    PrepareSendConfig {
        codec: Some(codec),
        stored_value_limit,
        sends_and_starts_enabled: true,
    }
}

fn start_config(
    codec: &dyn ValueCodec,
    stored_value_limit: usize,
) -> PrepareWorkflowStartConfig<'_> {
    PrepareWorkflowStartConfig {
        codec: Some(codec),
        stored_value_limit,
        sends_and_starts_enabled: true,
    }
}

async fn retention_class_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
    family: RetentionFamily,
    retention: RetentionWire,
) -> Result<i16, Failure> {
    let site = build_site(call);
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
    let rows = query_in(tx, log, &bound, deadline)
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

async fn workflow_default_retention_class_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
    workflow_name: &str,
    version: i16,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let name_text = workflow_name.to_owned();
    let bound = WORKFLOW_DEFAULT_RETENTION
        .bind()
        .value(&name_text)
        .value(&version)
        .finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(
            crate::operations::wire::families::sends::resolve::workflow_version_not_registered(
                workflow_name,
                version,
            ),
        );
    };
    column(&row, &WORKFLOW_DEFAULT_RETENTION, "retention_class_id")
        .map_err(|error| error.failure(&site))
}

async fn resolve_task_retention_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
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
                    let id =
                        retention_class_id_in(tx, log, deadline, call, RetentionFamily::Task, *ret)
                            .await?;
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

async fn resolve_workflow_retention_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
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
                    let id = retention_class_id_in(
                        tx,
                        log,
                        deadline,
                        call,
                        RetentionFamily::Workflow,
                        *ret,
                    )
                    .await?;
                    let _earlier: Option<i16> = read.insert(*ret, id);
                    id
                }
            },
            None => match default_class {
                Some(id) => id,
                None => {
                    let id = workflow_default_retention_class_id_in(
                        tx,
                        log,
                        deadline,
                        call,
                        workflow_name,
                        version,
                    )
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

async fn task_send_defaults_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
    task_name: &str,
    queues: &[&str],
) -> Result<TaskSendDefaults, Failure> {
    let site = build_site(call);
    let task_text = task_name.to_owned();
    let bound = TASK_DEFAULTS.bind().value(&task_text).finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let row = first_row(rows).ok_or_else(|| {
        crate::operations::wire::families::sends::resolve::task_not_registered(task_name)
    })?;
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
        let rows = query_in(tx, log, &bound, deadline)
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
        options_id: column(&row, &TASK_DEFAULTS, "options_id")
            .map_err(|error| error.failure(&site))?,
        max_attempts,
        task_queue_priority,
        named_queues,
        retention_class_id,
    })
}

async fn workflow_location_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
    run: WorkflowRunId,
) -> Result<WorkflowRunLocation, Failure> {
    let site = build_site(call);
    let found = locate_workflow_run_in(tx, log, run.uuid(), deadline)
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

async fn holding_class_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
) -> Result<i16, Failure> {
    let site = build_site(call);
    let family_code = RetentionFamily::Workflow.as_i16();
    let bound = FIRST_WORKFLOW_CLASS.bind().value(&family_code).finish();
    let rows = query_in(tx, log, &bound, deadline)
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

fn build_err<O: CallerOperation>(failure: BuildFailure) -> Refusal {
    refusal_of_build(O::CALL, SubjectTarget::NoTarget, failure, O::REFUSALS)
}

pub(crate) async fn run_send(
    request: InCaller<SendTaskRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerSendAnswer, Refusal> {
    let record_name =
        require_perennial_database(&request.database).map_err(build_err::<SendTaskInCaller>)?;
    let ids = id_source_in(&mut step, SendTaskInCaller::CALL)
        .await
        .map_err(|f| build_err::<SendTaskInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let call = SendTaskInCaller::CALL;
    let queues: Vec<&str> = request
        .call
        .item
        .queue
        .iter()
        .map(|queue| queue.0.as_str())
        .collect();
    let defaults = task_send_defaults_in(
        tx,
        log,
        deadline,
        call,
        request.call.task.name.as_str(),
        &queues,
    )
    .await
    .map_err(|f| build_err::<SendTaskInCaller>(f.into()))?;
    let class = match request.call.item.retention {
        Some(retention) => {
            retention_class_id_in(tx, log, deadline, call, RetentionFamily::Task, retention)
                .await
                .map_err(|f| build_err::<SendTaskInCaller>(f.into()))?
        }
        None => task_default_retention_class_id(
            request.call.task.name.as_str(),
            defaults.retention_class_id,
        )
        .map_err(|f| build_err::<SendTaskInCaller>(f.into()))?,
    };
    let run = item_id_from(ids, request.call.item.run.map(|run| run.uuid()), call)
        .map_err(|f| build_err::<SendTaskInCaller>(f.into()))?;
    let item = task_send_item(
        &request.call.task,
        request.call.trace.as_ref(),
        request.call.item,
        &defaults,
        Some(step.creating_run),
        class,
        run,
    );
    let prepared = SendTask::prepare(&item, &send_config(codec, step.stored_value_limit))?;
    let op = SendTaskInCaller::new(prepared, record_name).with_origin(origin);
    let target = op.target();
    settle_step::<SendTaskInCaller>(target, op.apply_in_tx(tx, log, deadline).await)
}

pub(crate) async fn run_send_batch(
    request: InCaller<SendTaskBatchRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerBatchAnswer, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<SendTaskBatchInCaller>)?;
    let ids = id_source_in(&mut step, SendTaskBatchInCaller::CALL)
        .await
        .map_err(|f| build_err::<SendTaskBatchInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let call = SendTaskBatchInCaller::CALL;
    let queues: Vec<&str> = request
        .call
        .items
        .0
        .iter()
        .filter_map(|item| item.queue.as_ref().map(|queue| queue.0.as_str()))
        .collect();
    let defaults = task_send_defaults_in(
        tx,
        log,
        deadline,
        call,
        request.call.task.name.as_str(),
        &queues,
    )
    .await
    .map_err(|f| build_err::<SendTaskBatchInCaller>(f.into()))?;
    let retentions: Vec<_> = request
        .call
        .items
        .0
        .iter()
        .map(|item| item.retention)
        .collect();
    let classes = resolve_task_retention_classes_in(
        tx,
        log,
        deadline,
        call,
        request.call.task.name.as_str(),
        defaults.retention_class_id,
        &retentions,
    )
    .await
    .map_err(|f| build_err::<SendTaskBatchInCaller>(f.into()))?;
    let mut items = Vec::with_capacity(classes.len());
    for (item, class) in request.call.items.0.into_iter().zip(classes) {
        let run = item_id_from(ids, item.run.map(|run| run.uuid()), call)
            .map_err(|f| build_err::<SendTaskBatchInCaller>(f.into()))?;
        items.push(task_send_item(
            &request.call.task,
            request.call.trace.as_ref(),
            item,
            &defaults,
            Some(step.creating_run),
            class,
            run,
        ));
    }
    let batch = SendTaskBatch::prepare(
        &TaskSendBatch::new(items),
        &send_config(codec, step.stored_value_limit),
    )?;
    let op = SendTaskBatchInCaller::new(batch, record_name).with_origin(origin);
    let target = op.target();
    settle_step::<SendTaskBatchInCaller>(target, op.apply_in_tx(tx, log, deadline).await)
}

pub(crate) async fn run_start(
    request: InCaller<StartWorkflowRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerStartAnswer, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<StartWorkflowInCaller>)?;
    let ids = id_source_in(&mut step, StartWorkflowInCaller::CALL)
        .await
        .map_err(|f| build_err::<StartWorkflowInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let contract = contract_of::<StartWorkflowInCaller>();
    let definition = request.call.workflow.definition();
    let class = match request.call.item.retention {
        Some(retention) => retention_class_id_in(
            tx,
            log,
            deadline,
            contract.call,
            RetentionFamily::Workflow,
            retention,
        )
        .await
        .map_err(|f| build_err::<StartWorkflowInCaller>(f.into()))?,
        None => workflow_default_retention_class_id_in(
            tx,
            log,
            deadline,
            contract.call,
            request.call.workflow.name.as_str(),
            narrow(request.call.workflow.version.0),
        )
        .await
        .map_err(|f| build_err::<StartWorkflowInCaller>(f.into()))?,
    };
    let run = item_id_from(
        ids,
        request.call.item.run.map(|run| run.uuid()),
        contract.call,
    )
    .map_err(|f| build_err::<StartWorkflowInCaller>(f.into()))?;
    let item = workflow_start_item(
        &request.call.workflow,
        request.call.trace.as_ref(),
        request.call.item,
        Some(step.creating_run),
        class,
        run,
    );
    let prepared = prepare_workflow_start(&item, &start_config(codec, step.stored_value_limit))
        .map_err(|error| {
            contract.refused(
                SubjectTarget::NoTarget,
                error.failure(&build_site(contract.call)),
            )
        })
        .map_err(build_err::<StartWorkflowInCaller>)?;
    let op = StartWorkflowInCaller::new(prepared, definition, record_name).with_origin(origin);
    let target = op.target();
    settle_step::<StartWorkflowInCaller>(target, op.apply_in_tx(tx, log, deadline).await)
}

pub(crate) async fn run_start_batch(
    request: InCaller<StartWorkflowBatchRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerStartBatchAnswer, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<StartWorkflowBatchInCaller>)?;
    let ids = id_source_in(&mut step, StartWorkflowBatchInCaller::CALL)
        .await
        .map_err(|f| build_err::<StartWorkflowBatchInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let contract = contract_of::<StartWorkflowBatchInCaller>();
    let definition = request.call.workflow.definition();
    let retentions: Vec<_> = request
        .call
        .items
        .0
        .iter()
        .map(|item| item.retention)
        .collect();
    let classes = resolve_workflow_retention_classes_in(
        tx,
        log,
        deadline,
        contract.call,
        request.call.workflow.name.as_str(),
        narrow(request.call.workflow.version.0),
        &retentions,
    )
    .await
    .map_err(|f| build_err::<StartWorkflowBatchInCaller>(f.into()))?;
    let mut items = Vec::with_capacity(classes.len());
    for (item, class) in request.call.items.0.into_iter().zip(classes) {
        let run = item_id_from(ids, item.run.map(|run| run.uuid()), contract.call)
            .map_err(|f| build_err::<StartWorkflowBatchInCaller>(f.into()))?;
        items.push(workflow_start_item(
            &request.call.workflow,
            request.call.trace.as_ref(),
            item,
            Some(step.creating_run),
            class,
            run,
        ));
    }
    let prepared = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &start_config(codec, step.stored_value_limit),
    )
    .map_err(|error| {
        contract.refused(
            SubjectTarget::NoTarget,
            error.failure(&build_site(contract.call)),
        )
    })
    .map_err(build_err::<StartWorkflowBatchInCaller>)?;
    let op = StartWorkflowBatchInCaller::new(prepared, definition, record_name).with_origin(origin);
    let target = op.target();
    settle_step::<StartWorkflowBatchInCaller>(target, op.apply_in_tx(tx, log, deadline).await)
}

pub(crate) async fn run_signal(
    request: InCaller<SignalWorkflowRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<SignalInCallerAnswer, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<SignalWorkflowInCaller>)?;
    let ids = id_source_in(&mut step, SignalWorkflowInCaller::CALL)
        .await
        .map_err(|f| build_err::<SignalWorkflowInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let contract = contract_of::<SignalWorkflowInCaller>();
    let run = request.call.run;
    let (location, knowledge) =
        match workflow_location_in(tx, log, deadline, contract.call, run).await {
            Ok(location) => (location, SignalTargetKnowledge::Located),
            Err(Failure::Refused {
                kind:
                    RefusalKind::RunNotFound
                    | RefusalKind::RunNotFoundMayStillCommit
                    | RefusalKind::RunDroppedByRetention
                    | RefusalKind::RunDroppedOutsideRetention,
                ..
            }) => {
                let holding = holding_class_in(tx, log, deadline, contract.call)
                    .await
                    .map_err(|failure| {
                        build_err::<SignalWorkflowInCaller>(
                            contract.refused(workflow_target(run), failure),
                        )
                    })?;
                (
                    WorkflowRunLocation {
                        workflow_run_id: run.uuid(),
                        retention_class_id: holding,
                    },
                    SignalTargetKnowledge::NotYetLocated,
                )
            }
            Err(failure) => {
                return Err(build_err::<SignalWorkflowInCaller>(
                    contract.refused(workflow_target(run), failure),
                ))
            }
        };
    let request_id = ids.required_id(request.call.request).map_err(|error| {
        build_err::<SignalWorkflowInCaller>(mint_failure(error, contract.call).into())
    })?;
    let (match_key, dedup) = signal_keys(&request.call.signal);
    let signal = SignalSendRequest {
        target: location,
        expected: ExpectedWorkflowRun::of_ref(request.call.workflow.as_ref(), request.call.form),
        signal_name: request.call.signal.name.0,
        payload: request.call.signal.payload.into_bytes(),
        match_key,
        dedup,
        request_id,
    };
    let op =
        SignalWorkflowInCaller::on_perennial(signal, knowledge, record_name)?.with_origin(origin);
    let target = op.target();
    let mut own = OwnTransaction::new(tx, deadline);
    settle_step::<SignalWorkflowInCaller>(
        target,
        op.apply_with_codec(codec, CallerRun::new(&mut own)).await,
    )
}

pub(crate) async fn run_signal_or_start(
    request: InCaller<SignalOrStartWorkflowRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<HeldCallAnswer, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<SignalOrStartWorkflowInCaller>)?;
    let ids = id_source_in(&mut step, SignalOrStartWorkflowInCaller::CALL)
        .await
        .map_err(|f| build_err::<SignalOrStartWorkflowInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let contract = contract_of::<SignalOrStartWorkflowInCaller>();
    let definition = request.call.workflow.definition();
    let class = match request.call.item.retention {
        Some(retention) => retention_class_id_in(
            tx,
            log,
            deadline,
            contract.call,
            RetentionFamily::Workflow,
            retention,
        )
        .await
        .map_err(|f| build_err::<SignalOrStartWorkflowInCaller>(f.into()))?,
        None => workflow_default_retention_class_id_in(
            tx,
            log,
            deadline,
            contract.call,
            request.call.workflow.name.as_str(),
            narrow(request.call.workflow.version.0),
        )
        .await
        .map_err(|f| build_err::<SignalOrStartWorkflowInCaller>(f.into()))?,
    };
    let given = request.call.item.run.map(|run| run.uuid());
    let run = item_id_from(ids, given, contract.call)
        .map_err(|f| build_err::<SignalOrStartWorkflowInCaller>(f.into()))?;
    let item = workflow_start_item(
        &request.call.workflow,
        request.call.trace.as_ref(),
        request.call.item,
        Some(step.creating_run),
        class,
        run,
    );
    let start = prepare_workflow_start(&item, &start_config(codec, step.stored_value_limit))
        .map_err(|error| {
            contract.refused(
                SubjectTarget::NoTarget,
                error.failure(&build_site(contract.call)),
            )
        })
        .map_err(build_err::<SignalOrStartWorkflowInCaller>)?;
    let (match_key, dedup) = signal_keys(&request.call.signal);
    let call = SignalOrStartRequest {
        start,
        signal_name: request.call.signal.name.0,
        payload: request.call.signal.payload.into_bytes(),
        match_key,
        dedup,
    };
    let op = SignalOrStartWorkflowInCaller::on_perennial(call, definition, record_name)?
        .with_origin(origin);
    let target = op.target();
    let mut own = OwnTransaction::new(tx, deadline);
    settle_step::<SignalOrStartWorkflowInCaller>(
        target,
        op.apply_with_codec(codec, CallerRun::new(&mut own)).await,
    )
}

/// The source of a task rerun that a step makes.
///
/// Errors: `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention` or
/// `RunNotFoundMayStillCommit` for a run that the read does not find; the
/// failure of the read.
async fn task_rerun_source_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    codec: &dyn ValueCodec,
    source: TaskRunId,
) -> Result<TaskRunDetail, Failure> {
    let read = TaskRunRead {
        task_run_id: source.uuid(),
        known_retention_class_id: None,
        codec: Some(codec),
        codec_root_override: None,
    };
    let found = read_task_run_detail_in(tx, log, read, deadline)
        .await
        .map_err(|error| TaskRerunError::Read(error).failure(&build_site(CallName::Rerun)))?;
    match found {
        TaskReadOutcome::Found(detail) => Ok(detail),
        TaskReadOutcome::Absent { reason, .. } => Err(absent_source_failure(reason)),
    }
}

/// The retention class of the new run of a rerun of `source`: the class of the
/// source, or, for a step run and a hook run, the class of its task.
///
/// Errors: the refusals of a send of a task that is not registered or that has
/// no queue; the failure of the read.
async fn task_rerun_class_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    source: &TaskRunDetail,
) -> Result<i16, Failure> {
    match rerun_retention(&source.run, end_kind_of(&source.state)) {
        RerunRetention::OfSource(class) => Ok(class),
        RerunRetention::OfTask => {
            let task = source.run.task_name.as_str();
            let defaults =
                task_send_defaults_in(tx, log, deadline, CallName::Rerun, task, &[]).await?;
            task_default_retention_class_id(task, defaults.retention_class_id)
        }
    }
}

/// The workflow, version and form of the workflow run at `location`, as
/// [`workflow_definition`](super::super::sends::resolve::workflow_definition)
/// reads them on a pool.
async fn workflow_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
    call: CallName,
    location: WorkflowRunLocation,
) -> Result<WorkflowDefinition, Failure> {
    let run = location.workflow_run_id;
    let class = Some(location.retention_class_id);
    let found = read_workflow_run_definition_in(tx, log, run, class, deadline)
        .await
        .map_err(|error| error.failure(&build_site(call)))?;
    definition_of_read(found, run)
}

pub(crate) async fn run_task_rerun(
    request: InCaller<RerunTaskRunRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerRerunAnswer, Refusal> {
    let record_name =
        require_perennial_database(&request.database).map_err(build_err::<RerunTaskRunInCaller>)?;
    let ids = id_source_in(&mut step, RerunTaskRunInCaller::CALL)
        .await
        .map_err(|f| build_err::<RerunTaskRunInCaller>(f.into()))?;
    let origin = step.held_origin();
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let call = RerunTaskRunInCaller::CALL;
    let source_run = request.call.source;
    let refused = |failure: Failure| {
        refusal_at_prepare(
            call,
            SubjectTarget::Run(RunId::Task(source_run)),
            failure,
            RERUN_TASK_IN_CALLER_REFUSALS,
        )
    };
    let source = task_rerun_source_in(tx, log, deadline, codec, source_run)
        .await
        .map_err(refused)?;
    ExpectedDefinition::from(request.call.task)
        .check(NameKind::Task, &source.run.task_name)
        .map_err(refused)?;
    let class = task_rerun_class_in(tx, log, deadline, &source)
        .await
        .map_err(refused)?;
    let source = source.run;
    let mut rerun =
        TaskRerunRequest::new(source_run.uuid(), class, request.call.reason.into_string());
    rerun.source_retention_class_id = Some(source.retention_class_id);
    rerun.command_id = item_id_from(ids, request.call.run.map(|run| run.uuid()), call)
        .map_err(|f| build_err::<RerunTaskRunInCaller>(f.into()))?;
    rerun.once = request.call.key.map(|key| key.0);
    rerun.trace = request.call.trace.as_ref().map(task_trace);
    let prepared = RerunTaskRun::prepare(rerun, source.task_name.clone())?;
    let op = RerunTaskRunInCaller::new(prepared, CallerDatabase::Engine, record_name)
        .with_origin(origin);
    let target = op.target();
    settle_step::<RerunTaskRunInCaller>(target, op.apply_in_tx(tx, log, codec, deadline).await)
}

pub(crate) async fn run_workflow_rerun(
    request: InCaller<RerunWorkflowRunRequest>,
    mut step: StepCall<'_, '_>,
) -> Result<CallerWorkflowRerunOutcome, Refusal> {
    let record_name = require_perennial_database(&request.database)
        .map_err(build_err::<RerunWorkflowRunInCaller>)?;
    let origin = step.held_origin();
    let ids = id_source_in(&mut step, RerunWorkflowRunInCaller::CALL)
        .await
        .map_err(|f| build_err::<RerunWorkflowRunInCaller>(f.into()))?;
    let deadline = step.unit_deadline();
    let (tx, log, codec) = (step.tx, step.log, step.codec);
    let contract = contract_of::<RerunWorkflowRunInCaller>();
    let target_run = SubjectTarget::Run(RunId::Workflow(request.call.source));
    let refused = |failure| {
        build_err::<RerunWorkflowRunInCaller>(contract.refused(target_run.clone(), failure))
    };
    let source = workflow_location_in(tx, log, deadline, contract.call, request.call.source)
        .await
        .map_err(refused)?;
    workflow_definition_in(tx, log, deadline, contract.call, source)
        .await
        .and_then(|found| {
            check_rerun_workflow(request.call.workflow.as_ref(), request.call.form, &found)
        })
        .map_err(refused)?;
    let command_id = ids
        .required_id(request.call.run.map(|run| run.uuid()))
        .map_err(|error| {
            build_err::<RerunWorkflowRunInCaller>(mint_failure(error, contract.call).into())
        })?;
    let key = match request.call.key {
        Some(key) => RerunKey::Keyed(key.0),
        None => RerunKey::Unkeyed,
    };
    let rerun = WorkflowRerunRequest {
        command_id,
        source,
        operator_reason: request.call.reason.into_string(),
        key,
        trace: request.call.trace.as_ref().map(workflow_trace),
    };
    let op = RerunWorkflowRunInCaller::new(rerun, CallerDatabase::Engine, record_name)
        .with_origin(origin);
    let target = op.target();
    settle_step::<RerunWorkflowRunInCaller>(target, op.apply_in_tx(tx, log, codec, deadline).await)
}
