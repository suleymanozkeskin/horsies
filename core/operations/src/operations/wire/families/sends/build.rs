//! The builds of the creating calls: from the request of the wire to the
//! prepared operation value. The own-pool operations and their caller
//! transaction forms use the same builds, so one request reads one way.
//!
//! A build reads the registry (the retention class of each run), the location
//! of a workflow run that the call names, and the database clock of a client
//! whose ids come from it. It writes nothing. A prepare refusal keeps the
//! subject that the prepare step gives it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::reads::{ExpectedDefinition, ExpectedForm, ExpectedWorkflow};
use crate::operations::sends::task_send::made_with::MadeWith;
use crate::operations::sends::task_send::refusals::RERUN_TASK_REFUSALS;
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::StartWorkflow;
use crate::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest, SendTaskRequest,
    SignalOrStartWorkflowRequest, SignalWire, SignalWorkflowRequest, StartWorkflowBatchRequest,
    StartWorkflowRequest, TaskItem, TaskTarget, WorkflowItem, WorkflowTarget,
};
use crate::operations::wire::families::sends::resolve::{
    build_site, holding_class_of_workflow_calls, id_source, mint_failure,
    remembered_task_send_defaults, remembered_workflow_class, resolve_task_retention_classes,
    resolve_workflow_retention_classes, retention_class_id, send_config, start_config,
    task_default_retention_class_id, task_rerun_source, task_run_placement, task_send_defaults,
    workflow_default_retention_class_id, workflow_definition, workflow_location,
    workflow_run_placement, DefaultsOrigin, IdSource,
};
use crate::operations::wire::families::sends::values::{RetentionWire, TraceWire};
use crate::operations::wire::operation::DefaultsFrom;
use crate::operations::wire::operation::{BuildContext, BuildFailure};
use crate::operations::CallName;
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_model::core::declarations::{RetentionFamily, WorkflowForm};
use perennial_core_model::refusal::{
    Failure, NameKind, RefusalCode, RefusalKind, RunId, SubjectTarget, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{
    OptionSource, TaskSendBatch, TaskSendItem, TaskSendTrace,
};
use perennial_core_store::history::identity::placement_group::IdPlacement;
use perennial_core_store::history::rerun::{RerunKey, TaskRerunRequest, WorkflowRerunRequest};
use perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun;
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalTargetKnowledge,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PreparedWorkflowStart,
    PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem, WorkflowStartTrace,
};

/// A call and the refusals that it may answer: what a refusal of a build is
/// checked against.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CallContract {
    pub call: CallName,
    pub refusals: &'static [RefusalCode],
}

impl CallContract {
    /// The refusal of `failure` on `target`, as a failure of the build.
    pub fn refused(self, target: SubjectTarget, failure: Failure) -> BuildFailure {
        BuildFailure::Refused(refusal_at_prepare(
            self.call,
            target,
            failure,
            self.refusals,
        ))
    }
}

pub(crate) fn task_trace(trace: &TraceWire) -> TaskSendTrace {
    TaskSendTrace {
        trace_id: trace.trace_id,
        trace_carrier: trace.carrier.clone(),
    }
}

pub(crate) fn workflow_trace(trace: &TraceWire) -> WorkflowStartTrace {
    WorkflowStartTrace {
        trace_id: trace.trace_id,
        trace_carrier: trace.carrier.clone(),
    }
}

/// The send item of `item` of the task `task`. The priority of an item that
/// names none and the attempts are the ones that `defaults` read from the
/// registry.
pub(crate) fn task_send_item(
    task: &TaskTarget,
    trace: Option<&TraceWire>,
    item: TaskItem,
    defaults: &TaskSendDefaults,
    creating_run: Option<Uuid>,
    retention_class_id: i16,
    task_run_id: Option<Uuid>,
) -> TaskSendItem {
    let queue_override = item.queue.map(String::from);
    let priority_source = OptionSource::of(item.priority.is_some());
    let priority = defaults.priority_of(
        queue_override.as_deref(),
        item.priority.map(|priority| narrow(priority.0)),
    );
    TaskSendItem {
        task_run_id,
        task_name: task.name.as_str().to_owned(),
        queue_override,
        priority,
        priority_source,
        max_attempts: defaults.max_attempts,
        retention_class_id,
        retention_source: OptionSource::of(item.retention.is_some()),
        plain_input: item.input.into_bytes(),
        due: item.due.0,
        deadline: item.deadline.map(|deadline| deadline.0),
        once: item.key.map(|key| key.0),
        declared_run_limit: item.run_limit.map(|limit| limit.declared(creating_run)),
        trace: trace.map(task_trace),
        sent_at: item.sent_at,
    }
}

/// The start item of `item` of the workflow `workflow`.
pub(crate) fn workflow_start_item(
    workflow: &WorkflowTarget,
    trace: Option<&TraceWire>,
    item: WorkflowItem,
    creating_run: Option<Uuid>,
    retention_class_id: i16,
    workflow_run_id: Option<Uuid>,
) -> WorkflowStartItem {
    WorkflowStartItem {
        workflow_run_id,
        workflow_name: workflow.name.as_str().to_owned(),
        version: Some(narrow(workflow.version.0)),
        priority_override: item.priority.map(|priority| narrow(priority.0)),
        retention_class_id,
        retention_source: OptionSource::of(item.retention.is_some()),
        plain_input: item.input.into_bytes(),
        due: item.due.of_workflow(),
        deadline: item.deadline.0,
        once: item.key.map(|key| key.0),
        declared_run_limit: item.run_limit.map(|limit| limit.declared(creating_run)),
        trace: trace.map(workflow_trace),
        started_at: item.started_at,
    }
}

/// A wire integer whose type bounds it inside `i16`.
pub(crate) fn narrow(value: i64) -> i16 {
    match i16::try_from(value) {
        Ok(narrowed) => narrowed,
        Err(_) => perennial_core_model::refusal::PerennialDefect {
            subject: perennial_core_model::refusal::DefectSubject::Component(
                perennial_core_model::refusal::CoreComponent::Dispatch,
            ),
            cause: perennial_core_model::refusal::DefectCause::ContractBroken {
                what: perennial_core_model::refusal::ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise(),
    }
}

/// The run id of an item: the one the call names, or one from `ids`, placed by
/// `placement` when `ids` mints it here.
fn item_id(
    ids: IdSource,
    given: Option<Uuid>,
    placement: impl FnOnce() -> IdPlacement,
    call: CallName,
) -> Result<Option<Uuid>, Failure> {
    ids.item_id(given, placement)
        .map_err(|error| mint_failure(error, call))
}

/// The defaults of a send of `task_name` with the queues `queues`, and whether the pool
/// remembered them or the registry gave them for this call.
///
/// Errors: as [`task_send_defaults`].
async fn defaults_from(
    from: DefaultsFrom,
    context: &BuildContext<'_>,
    call: CallName,
    (task_name, queues): (&str, &[&str]),
) -> Result<(TaskSendDefaults, DefaultsOrigin), Failure> {
    let on = context.connected;
    match from {
        DefaultsFrom::TheRegistry => task_send_defaults(on, call, task_name, queues)
            .await
            .map(|defaults| (defaults, DefaultsOrigin::ReadForThisCall)),
        DefaultsFrom::TheMemoryOfThePool => {
            remembered_task_send_defaults(on, call, task_name, queues).await
        }
    }
}

/// The task send of `request`, prepared.
///
/// Errors: the refusal of the prepare step; a registry or clock read that
/// failed.
pub(crate) async fn task_send(
    request: SendTaskRequest,
    context: &BuildContext<'_>,
    from: DefaultsFrom,
) -> Result<SendTask, BuildFailure> {
    let call = CallName::Send;
    let ids = id_source(context, call).await?;
    let queues: Vec<&str> = request
        .item
        .queue
        .iter()
        .map(|queue| queue.0.as_str())
        .collect();
    let target = (request.task.name.as_str(), queues.as_slice());
    let (defaults, origin) = defaults_from(from, context, call, target).await?;
    let class = match request.item.retention {
        Some(retention) => {
            retention_class_id(context.connected, call, RetentionFamily::Task, retention).await?
        }
        None => task_default_retention_class_id(
            request.task.name.as_str(),
            defaults.retention_class_id,
        )?,
    };
    let key = request.item.key.as_ref();
    let placement = || task_run_placement(request.task.name.as_str(), key);
    let run = item_id(ids, request.item.run.map(|run| run.uuid()), placement, call)?;
    let item = task_send_item(
        &request.task,
        request.trace.as_ref(),
        request.item,
        &defaults,
        context.creating_run(),
        class,
        run,
    );
    let config = send_config(context);
    let send = match origin {
        DefaultsOrigin::ReadForThisCall => SendTask::prepare_read(&item, &config, defaults),
        DefaultsOrigin::Remembered => {
            SendTask::prepare_remembered(&item, &config, MadeWith::of([&item], defaults))
        }
    };
    send.map_err(BuildFailure::Refused)
}

/// The task send batch of `request`, prepared.
///
/// Errors: as [`task_send`].
pub(crate) async fn task_send_batch(
    request: SendTaskBatchRequest,
    context: &BuildContext<'_>,
    from: DefaultsFrom,
) -> Result<SendTaskBatch, BuildFailure> {
    let call = CallName::SendBatch;
    let ids = id_source(context, call).await?;
    let queues: Vec<&str> = request
        .items
        .0
        .iter()
        .filter_map(|item| item.queue.as_ref().map(|queue| queue.0.as_str()))
        .collect();
    let target = (request.task.name.as_str(), queues.as_slice());
    let (defaults, origin) = defaults_from(from, context, call, target).await?;
    let retentions: Vec<_> = request.items.0.iter().map(|item| item.retention).collect();
    let classes = resolve_task_retention_classes(
        context.connected,
        call,
        request.task.name.as_str(),
        defaults.retention_class_id,
        &retentions,
    )
    .await?;
    let mut items = Vec::with_capacity(classes.len());
    for (item, class) in request.items.0.into_iter().zip(classes) {
        let placement = || task_run_placement(request.task.name.as_str(), item.key.as_ref());
        let run = item_id(ids, item.run.map(|run| run.uuid()), placement, call)?;
        items.push(task_send_item(
            &request.task,
            request.trace.as_ref(),
            item,
            &defaults,
            context.creating_run(),
            class,
            run,
        ));
    }
    let (batch, config) = (TaskSendBatch::new(items), send_config(context));
    let prepared = match origin {
        DefaultsOrigin::ReadForThisCall => SendTaskBatch::prepare_read(&batch, &config, defaults),
        DefaultsOrigin::Remembered => {
            let made_with = MadeWith::of(&batch.items, defaults);
            SendTaskBatch::prepare_remembered(&batch, &config, made_with)
        }
    };
    prepared.map_err(BuildFailure::Refused)
}

/// The operation that starts the one run of `request`, for the call `contract`. The
/// class of a run that names no retention comes from `from`.
///
/// Errors: as [`task_send`].
pub(crate) async fn start_workflow(
    request: StartWorkflowRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
    from: DefaultsFrom,
) -> Result<StartWorkflow, BuildFailure> {
    let form = request.workflow.form;
    let (prepared, origin) = start_of(
        request.workflow,
        request.trace,
        request.item,
        (context, from),
        contract,
    )
    .await?;
    let start = match origin {
        DefaultsOrigin::ReadForThisCall => StartWorkflow::of_prepared(prepared, form),
        DefaultsOrigin::Remembered => StartWorkflow::of_remembered(prepared, form),
    };
    start.map_err(BuildFailure::Refused)
}

/// The workflow start of `request`, prepared, for the call `contract`. The class of a
/// run that names no retention is read from the registry for this call.
///
/// Errors: as [`task_send`].
pub(crate) async fn workflow_start(
    request: StartWorkflowRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<PreparedWorkflowStart, BuildFailure> {
    start_of(
        request.workflow,
        request.trace,
        request.item,
        (context, DefaultsFrom::TheRegistry),
        contract,
    )
    .await
    .map(|(start, _read_for_this_call)| start)
}

/// The retention class of a run of `workflow`: the class of `retention`, which its
/// caller names, or the class of the version, from `from`. With it, whether the pool
/// remembered it. A class that the caller names is never a guess.
///
/// Errors: a retention or a version that is not registered; the failure of the read.
async fn class_of_start(
    from: DefaultsFrom,
    on: &Connected,
    call: CallName,
    (workflow, retention): (&WorkflowTarget, Option<RetentionWire>),
) -> Result<(i16, DefaultsOrigin), Failure> {
    let (name, version) = (workflow.name.as_str(), narrow(workflow.version.0));
    match (retention, from) {
        (Some(retention), DefaultsFrom::TheRegistry | DefaultsFrom::TheMemoryOfThePool) => {
            retention_class_id(on, call, RetentionFamily::Workflow, retention)
                .await
                .map(|class| (class, DefaultsOrigin::ReadForThisCall))
        }
        (None, DefaultsFrom::TheRegistry) => {
            workflow_default_retention_class_id(on, call, name, version)
                .await
                .map(|class| (class, DefaultsOrigin::ReadForThisCall))
        }
        (None, DefaultsFrom::TheMemoryOfThePool) => {
            remembered_workflow_class(on, call, name, version).await
        }
    }
}

/// The start of one workflow run, and where its class comes from when the caller names
/// no retention.
///
/// Errors: as [`task_send`].
async fn start_of(
    workflow: WorkflowTarget,
    trace: Option<TraceWire>,
    item: WorkflowItem,
    (context, from): (&BuildContext<'_>, DefaultsFrom),
    contract: CallContract,
) -> Result<(PreparedWorkflowStart, DefaultsOrigin), BuildFailure> {
    let call = contract.call;
    let ids = id_source(context, call).await?;
    let named = (&workflow, item.retention);
    let (class, origin) = class_of_start(from, context.connected, call, named).await?;
    let placement = || workflow_run_placement(workflow.name.as_str(), item.key.as_ref());
    let run = item_id(ids, item.run.map(|run| run.uuid()), placement, call)?;
    let item = workflow_start_item(
        &workflow,
        trace.as_ref(),
        item,
        context.creating_run(),
        class,
        run,
    );
    prepare_workflow_start(&item, &start_config(context))
        .map(|start| (start, origin))
        .map_err(|error| {
            contract.refused(SubjectTarget::NoTarget, error.failure(&build_site(call)))
        })
}

/// The workflow start batch of `request`, prepared, for the call `contract`.
///
/// Errors: as [`task_send`].
pub(crate) async fn workflow_start_batch(
    request: StartWorkflowBatchRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<PreparedWorkflowStartBatch, BuildFailure> {
    let call = contract.call;
    let ids = id_source(context, call).await?;
    let retentions: Vec<_> = request.items.0.iter().map(|item| item.retention).collect();
    let classes = resolve_workflow_retention_classes(
        context.connected,
        call,
        request.workflow.name.as_str(),
        narrow(request.workflow.version.0),
        &retentions,
    )
    .await?;
    let mut items = Vec::with_capacity(classes.len());
    for (item, class) in request.items.0.into_iter().zip(classes) {
        let placement =
            || workflow_run_placement(request.workflow.name.as_str(), item.key.as_ref());
        let run = item_id(ids, item.run.map(|run| run.uuid()), placement, call)?;
        let trace = request.trace.as_ref();
        items.push(workflow_start_item(
            &request.workflow,
            trace,
            item,
            context.creating_run(),
            class,
            run,
        ));
    }
    prepare_workflow_start_batch(&WorkflowStartBatch::new(items), &start_config(context)).map_err(
        |error| contract.refused(SubjectTarget::NoTarget, error.failure(&build_site(call))),
    )
}

/// The task rerun of `request`, prepared. The id of the new run is also the
/// id of its operator command.
///
/// Errors: as [`task_send`], and `RunOfAnotherDefinition` for a source of
/// another task than the ref of the call names.
pub(crate) async fn task_rerun(
    request: RerunTaskRunRequest,
    context: &BuildContext<'_>,
) -> Result<RerunTaskRun, BuildFailure> {
    let call = CallName::Rerun;
    let ids = id_source(context, call).await?;
    let refused = |failure| {
        BuildFailure::Refused(refusal_at_prepare(
            call,
            SubjectTarget::Run(RunId::Task(request.source)),
            failure,
            RERUN_TASK_REFUSALS,
        ))
    };
    let source = task_rerun_source(context.connected, call, request.source.uuid())
        .await
        .map_err(refused)?;
    ExpectedDefinition::from(request.task)
        .check(NameKind::Task, &source.task_name)
        .map_err(refused)?;
    let mut rerun = TaskRerunRequest::new(
        request.source.uuid(),
        source.retention_class_id,
        request.reason.into_string(),
    );
    let placement = || IdPlacement::of_rerun_source(request.source.uuid());
    rerun.command_id = item_id(ids, request.run.map(|run| run.uuid()), placement, call)?;
    rerun.once = request.key.map(|key| key.0);
    rerun.trace = request.trace.as_ref().map(task_trace);
    RerunTaskRun::prepare(rerun, source.task_name).map_err(BuildFailure::Refused)
}

/// The workflow rerun request of `request`: its source located, its command
/// id assigned. With it, what the new run is a run of: the workflow, the
/// version and the form of the source.
///
/// Errors, as refusals of `contract` on the source run: the absence of the
/// source, a failed read, and `RunOfAnotherDefinition` for a source of another
/// workflow than the ref of the call names.
pub(crate) async fn workflow_rerun(
    request: RerunWorkflowRunRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<(WorkflowRerunRequest, WorkflowDefinition), BuildFailure> {
    let call = contract.call;
    let refused =
        |failure| contract.refused(SubjectTarget::Run(RunId::Workflow(request.source)), failure);
    let source = workflow_location(context.connected, call, request.source)
        .await
        .map_err(refused)?;
    let pools = context
        .connected
        .open_pools()
        .map_err(|error| refused(error.failure(&build_site(call))))?;
    let log = context.connected.statement_log();
    let definition = workflow_definition(pools.main(), log, call, source)
        .await
        .map_err(refused)?;
    check_rerun_workflow(request.workflow.as_ref(), request.form, &definition).map_err(refused)?;
    let ids = id_source(context, call).await?;
    let command_id = ids
        .required_id(
            request.run.map(|run| run.uuid()),
            IdPlacement::of_rerun_source(request.source.uuid()),
        )
        .map_err(|error| mint_failure(error, call))?;
    let key = match request.key {
        Some(key) => RerunKey::Keyed(key.0),
        None => RerunKey::Unkeyed,
    };
    let rerun = WorkflowRerunRequest {
        command_id,
        source,
        operator_reason: request.reason.into_string(),
        key,
        trace: request.trace.as_ref().map(workflow_trace),
    };
    Ok((rerun, definition))
}

/// Checks that the source of a rerun, a run of `found`, is the run that the
/// ref of the call names: a run of the workflow `named` (`None`: a ref made
/// from an id names no workflow) in the form `form` (`None`: the call names no
/// form). The version is not compared: a run keeps its workflow when it moves
/// to another version. Pure.
///
/// Errors: as [`ExpectedWorkflow::check`].
pub(crate) fn check_rerun_workflow(
    named: Option<&WorkflowTarget>,
    form: Option<WorkflowForm>,
    found: &WorkflowDefinition,
) -> Result<(), Failure> {
    let definition = ExpectedDefinition::from(named.map(|workflow| workflow.name.clone()));
    let expected = ExpectedWorkflow {
        definition: &definition,
        form: ExpectedForm::of(form),
    };
    expected.check(&found.workflow_name, found.form)
}

/// The match key and the dedup rule of `signal`.
pub(crate) fn signal_keys(signal: &SignalWire) -> (SignalMatchKey, SignalDedup) {
    let match_key = SignalMatchKey::from(signal.match_key.clone());
    let dedup = match &signal.dedup_key {
        Some(key) => SignalDedup::ByKey(key.0.clone()),
        None => SignalDedup::ByRequestId,
    };
    (match_key, dedup)
}

/// The signal request of `request`: its run located, its request id
/// assigned.
///
/// Errors: as [`workflow_rerun`], on the run of the signal.
pub(crate) async fn signal(
    request: SignalWorkflowRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<SignalSendRequest, BuildFailure> {
    let call = contract.call;
    let target = SubjectTarget::Run(RunId::Workflow(request.run));
    let location = workflow_location(context.connected, call, request.run)
        .await
        .map_err(|failure| contract.refused(target, failure))?;
    let ids = id_source(context, call).await?;
    let request_id = ids
        .required_id(request.request, IdPlacement::AnyGroup)
        .map_err(|error| mint_failure(error, call))?;
    let (match_key, dedup) = signal_keys(&request.signal);
    Ok(SignalSendRequest {
        target: location,
        expected: ExpectedWorkflowRun::of_ref(request.workflow.as_ref(), request.form),
        signal_name: request.signal.name.0,
        payload: request.signal.payload.into_bytes(),
        match_key,
        dedup,
        request_id,
    })
}

/// The signal request of `request` for a caller's transaction: its run
/// located when the call finds it. A run that the call does not find may
/// start in the caller's own transaction, so the signal is held with no
/// location and the relay finds the run when it applies the signal; the class
/// of the request is then the class that holds the call. A run that retention
/// dropped is held in the same way: the answer of the held call names the
/// drop.
///
/// Errors: as [`workflow_rerun`], except that an absent run (`RunNotFound`,
/// `RunNotFoundMayStillCommit`, `RunDroppedByRetention`,
/// `RunDroppedOutsideRetention`) is no refusal.
pub(crate) async fn signal_in_caller(
    request: SignalWorkflowRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<(SignalSendRequest, SignalTargetKnowledge), BuildFailure> {
    let call = contract.call;
    let run = request.run;
    let located = workflow_location(context.connected, call, run).await;
    let (location, knowledge) = match located {
        Ok(location) => (location, SignalTargetKnowledge::Located),
        Err(Failure::Refused {
            kind:
                RefusalKind::RunNotFound
                | RefusalKind::RunNotFoundMayStillCommit
                | RefusalKind::RunDroppedByRetention
                | RefusalKind::RunDroppedOutsideRetention,
            ..
        }) => {
            let holding = holding_class_of_workflow_calls(context.connected, call)
                .await
                .map_err(|failure| contract.refused(workflow_target(run), failure))?;
            (
                WorkflowRunLocation {
                    workflow_run_id: run.uuid(),
                    retention_class_id: holding,
                },
                SignalTargetKnowledge::NotYetLocated,
            )
        }
        Err(failure) => return Err(contract.refused(workflow_target(run), failure)),
    };
    let ids = id_source(context, call).await?;
    let request_id = ids
        .required_id(request.request, IdPlacement::AnyGroup)
        .map_err(|error| mint_failure(error, call))?;
    let (match_key, dedup) = signal_keys(&request.signal);
    let signal = SignalSendRequest {
        target: location,
        expected: ExpectedWorkflowRun::of_ref(request.workflow.as_ref(), request.form),
        signal_name: request.signal.name.0,
        payload: request.signal.payload.into_bytes(),
        match_key,
        dedup,
        request_id,
    };
    Ok((signal, knowledge))
}

/// The signal-or-start request of `request`: its start prepared (the id of
/// the new run is the request id of the call). The class of a run that names no
/// retention is read from the registry for this call.
///
/// Errors: as [`workflow_start`].
pub(crate) async fn signal_or_start(
    request: SignalOrStartWorkflowRequest,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<SignalOrStartRequest, BuildFailure> {
    let (match_key, dedup) = signal_keys(&request.signal);
    let (start, _read_for_this_call) = start_of(
        request.workflow,
        request.trace,
        request.item,
        (context, DefaultsFrom::TheRegistry),
        contract,
    )
    .await?;
    Ok(SignalOrStartRequest {
        start,
        signal_name: request.signal.name.0,
        payload: request.signal.payload.into_bytes(),
        match_key,
        dedup,
    })
}

/// The id of the workflow run that the request names, for a subject.
pub(crate) fn workflow_target(run: WorkflowRunId) -> SubjectTarget {
    SubjectTarget::Run(RunId::Workflow(run))
}
