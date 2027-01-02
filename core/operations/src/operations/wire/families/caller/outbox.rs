//! The builds of the outbox calls of a caller transaction on a separate app
//! database: pure, with no Perennial database read. The call checks only what it
//! can know alone (the app's definitions, sizes, times and the batch bound)
//! and writes a row that holds names, the encoded input and the pre-assigned
//! run id. The relay resolves the names when it applies the row.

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
use crate::operations::caller::workflow_start::{
    StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{SendTask, SendTaskBatch};
use crate::operations::wire::families::caller::{contract_of, SignalOrStartWorkflowInCaller};
use crate::operations::wire::families::sends::build::{
    signal_keys, task_trace, workflow_trace, CallContract,
};
use crate::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, SendTaskBatchRequest, SendTaskRequest,
    SignalOrStartWorkflowRequest, SignalWorkflowRequest, StartWorkflowBatchRequest,
    StartWorkflowRequest, TaskItem, WorkflowItem, WorkflowTarget,
};
use crate::operations::wire::families::sends::resolve::build_site;
use crate::operations::wire::families::sends::resolve::{
    max_attempts_of_options, send_config, start_config,
};
use crate::operations::wire::families::sends::values::RetentionWire;
use crate::operations::wire::operation::{BuildContext, BuildFailure};
use crate::operations::CallName;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    QueueDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind,
    RunLimitDeclaration, TaskDeclaration, TaskPlacement, WorkflowForm,
};
use perennial_core_model::core::defaults::KEY_TEXT_STORED_MAXIMUM;
use perennial_core_model::core::keys::key_horizon::KeyKeepWindow;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodecError,
};
use perennial_core_model::refusal::{
    CallField, Failure, Refusal, RefusalKind, RunId, SubjectTarget,
};
use perennial_core_store::broker::outbox::call_names::{
    encode_outbox_signal_or_start, encode_outbox_start, encode_outbox_start_batch,
    encode_outbox_task_rerun, encode_outbox_task_send, encode_outbox_task_send_batch,
    encode_outbox_workflow_rerun, unclassed_entries, unclassed_entry, OutboxOnce, OutboxRetention,
    OutboxRow, OutboxSignalOrStart, OutboxStartItem, OutboxTaskItem, OutboxTaskRerun,
    OutboxWorkflowRerun,
};
use perennial_core_store::broker::outbox::{
    encode_held_values, encode_outbox_signal_payload, signal_target_not_yet_located, AppOutbox,
    CallerCommandKind, DeferredVerb, HeldCallOrigin, Keying, OutboxError, PayloadBound,
    RunDefinition,
};
use perennial_core_store::history::enqueue::{
    DeclaredRunLimitBinding, OptionSource, PreparedTaskSend, RunLimitKeying, SendValidationError,
    TaskSendBatch, TaskSendItem, TaskSendTrace,
};
use perennial_core_store::history::identity::placement_group::IdPlacement;
use perennial_core_store::history::identity::uuid7::{
    is_client_uuid7, mint_workflow_id, mint_workflow_id_placed,
};
use perennial_core_store::history::rerun::steps::TaskRerunRequest;
use perennial_core_store::history::rerun::{TaskRerunError, WorkflowRerunError};
use perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun;
use perennial_core_store::workflow_engine::signals::{SignalSendRequest, SignalSender};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PreparedWorkflowStart,
    WorkflowStartBatch, WorkflowStartItem,
};

fn to_i16(value: i64) -> i16 {
    i16::try_from(value).unwrap_or_else(|_| {
        perennial_core_model::refusal::PerennialDefect {
            subject: perennial_core_model::refusal::DefectSubject::Component(
                perennial_core_model::refusal::CoreComponent::Dispatch,
            ),
            cause: perennial_core_model::refusal::DefectCause::ContractBroken {
                what: perennial_core_model::refusal::ContractDefect::ConstantOutsideItsBound,
            },
        }
        .raise()
    })
}

fn invalid_name(field: CallField, detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: InvalidCallCode::NameInvalid,
            field,
        },
        detail,
    )
}

fn task_declaration<'a>(
    defs: &'a AppDefinitions,
    name: &str,
) -> Result<&'a TaskDeclaration, Failure> {
    let Some(task) = defs.tasks.iter().find(|task| task.name == name) else {
        return Err(invalid_name(
            CallField::Task,
            "task is not in this app's definitions",
        ));
    };
    if matches!(task.placement, TaskPlacement::DatabaseStep) {
        return Err(invalid_name(CallField::Task, "task is not a queued task"));
    }
    Ok(task)
}

fn queue_declaration<'a>(
    defs: &'a AppDefinitions,
    name: &str,
    field: CallField,
) -> Result<&'a QueueDeclaration, Failure> {
    defs.queues
        .iter()
        .find(|queue| queue.name == name)
        .ok_or_else(|| invalid_name(field, "queue is not in this app's definitions"))
}

fn explicit_retention(retention: RetentionWire) -> (OutboxRetention, RetentionKind) {
    match retention {
        RetentionWire::Days(days) => (
            OutboxRetention::Days(days.0),
            RetentionKind::Period { days: days.0 },
        ),
        RetentionWire::Forever => (OutboxRetention::Forever, RetentionKind::Forever),
    }
}

fn check_retention(
    defs: &AppDefinitions,
    family: RetentionFamily,
    kind: RetentionKind,
    field: CallField,
) -> Result<(), Failure> {
    let wanted = RetentionClassDeclaration { family, kind };
    defs.retention_classes
        .contains(&wanted)
        .then_some(())
        .ok_or_else(|| invalid_name(field, "retention is not in this app's definitions"))
}

fn resolve_outbox_retention(
    defs: &AppDefinitions,
    family: RetentionFamily,
    explicit: Option<RetentionWire>,
) -> Result<OutboxRetention, Failure> {
    let Some(wire) = explicit else {
        return Ok(OutboxRetention::NotSet);
    };
    let (retention, kind) = explicit_retention(wire);
    check_retention(defs, family, kind, CallField::Retention)?;
    Ok(retention)
}

fn check_run_limit(
    defs: &AppDefinitions,
    limit: Option<&DeclaredRunLimitBinding>,
    field: CallField,
) -> Result<(), Failure> {
    let Some(limit) = limit else {
        return Ok(());
    };
    let found: Option<&RunLimitDeclaration> = defs
        .run_limits
        .iter()
        .find(|declared: &&RunLimitDeclaration| declared.name == limit.limit_name);
    let key_field = match &limit.keying {
        RunLimitKeying::InputField { key_field } => Some(key_field.as_str()),
        RunLimitKeying::WholeLimit | RunLimitKeying::CreatingRun => None,
    };
    match found {
        Some(declared)
            if declared.scope == limit.keying.scope()
                && declared.key_field.as_deref() == key_field =>
        {
            Ok(())
        }
        _ => Err(invalid_name(
            field,
            "run limit is not in this app's definitions",
        )),
    }
}

fn workflow_version_declaration<'a>(
    defs: &'a AppDefinitions,
    target: &WorkflowTarget,
) -> Result<&'a perennial_core_model::core::declarations::WorkflowVersionDeclaration, Failure> {
    let Some(workflow) = defs
        .workflows
        .iter()
        .find(|workflow| workflow.name == target.name.as_str())
    else {
        return Err(invalid_name(
            CallField::Workflow,
            "workflow is not in this app's definitions",
        ));
    };
    if workflow.form != target.form {
        return Err(invalid_name(
            CallField::Workflow,
            "workflow form differs from this app's definitions",
        ));
    }
    let version = to_i16(target.version.0);
    let Some(declared) = defs.workflow_versions.iter().find(|declared| {
        declared.workflow_name == target.name.as_str() && declared.version == version
    }) else {
        return Err(invalid_name(
            CallField::Workflow,
            "workflow version is not in this app's definitions",
        ));
    };
    let _queue = queue_declaration(defs, &declared.wake_up_queue, CallField::Workflow)?;
    Ok(declared)
}

fn check_signal(
    defs: &AppDefinitions,
    workflow_name: &str,
    signal_name: &str,
) -> Result<(), Failure> {
    let Some(workflow) = defs
        .workflows
        .iter()
        .find(|workflow| workflow.name == workflow_name)
    else {
        return Err(invalid_name(
            CallField::Workflow,
            "workflow is not in this app's definitions",
        ));
    };
    if !workflow
        .signals
        .iter()
        .any(|signal| signal.name == signal_name)
    {
        return Err(Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::SignalNotDeclared,
                field: CallField::Payload,
            },
            "signal is not in this app's definitions",
        ));
    }
    Ok(())
}

fn task_priority(
    defs: &AppDefinitions,
    task: &TaskDeclaration,
    queue_override: Option<&str>,
    priority: Option<i16>,
) -> Result<i16, Failure> {
    if let Some(priority) = priority {
        return Ok(priority);
    }
    let Some(queue) = queue_override else {
        let Some(queue) = task.queue_name() else {
            return Err(invalid_name(CallField::Task, "task is not a queued task"));
        };
        return Ok(queue_declaration(defs, queue, CallField::Task)?.priority);
    };
    Ok(queue_declaration(defs, queue, CallField::Task)?.priority)
}

fn raw_task_item(
    defs: &AppDefinitions,
    task_name: &str,
    item: &TaskItem,
    trace: Option<&TaskSendTrace>,
    context: &BuildContext<'_>,
) -> Result<(TaskSendItem, OutboxRetention), Failure> {
    let task = task_declaration(defs, task_name)?;
    let TaskPlacement::Queued {
        queue_name: default_queue,
        ..
    } = &task.placement
    else {
        return Err(invalid_name(CallField::Task, "task is not a queued task"));
    };
    let _default = queue_declaration(defs, default_queue, CallField::Task)?;
    let queue_override = item.queue.as_ref().map(|queue| queue.0.clone());
    if let Some(queue) = queue_override.as_deref() {
        let _queue = queue_declaration(defs, queue, CallField::Task)?;
    }
    let retention = resolve_outbox_retention(defs, RetentionFamily::Task, item.retention)?;
    let declared_run_limit = item
        .run_limit
        .as_ref()
        .map(|limit| limit.declared(context.creating_run()));
    check_run_limit(defs, declared_run_limit.as_ref(), CallField::Task)?;
    let priority = task_priority(
        defs,
        task,
        queue_override.as_deref(),
        item.priority.map(|priority| to_i16(priority.0)),
    )?;
    let max_attempts = max_attempts_of_options(&task.options.encoded)?;
    Ok((
        TaskSendItem {
            task_run_id: item.run.map(|run| run.uuid()),
            task_name: task_name.to_owned(),
            queue_override,
            priority,
            priority_source: OptionSource::of(item.priority.is_some()),
            max_attempts,
            retention_class_id: 1,
            retention_source: OptionSource::of(item.retention.is_some()),
            plain_input: item.input.as_bytes().to_vec(),
            due: item.due.0,
            deadline: item.deadline.map(|deadline| deadline.0),
            once: item.key.as_ref().map(|key| key.0.clone()),
            declared_run_limit,
            trace: trace.cloned(),
            sent_at: item.sent_at,
        },
        retention,
    ))
}

fn outbox_task_item(
    prepared: &PreparedTaskSend,
    item: &TaskItem,
    retention: OutboxRetention,
    trace: Option<&TaskSendTrace>,
) -> OutboxTaskItem {
    let once = prepared.once.as_ref().map(|once| OutboxOnce {
        key_digest: Some(once.key_digest),
        encoded_text: once.encoded_key_text.clone(),
        keep_micros: once.keep_micros,
    });
    OutboxTaskItem {
        task_run_id: prepared.task_run_id,
        task_name: prepared.task_name.clone(),
        queue_override: item.queue.as_ref().map(|queue| queue.0.clone()),
        priority: item.priority.map(|priority| to_i16(priority.0)),
        retention,
        encoded_input: prepared.encoded_input.clone(),
        sent_at: prepared.sent_at,
        due: prepared.due,
        deadline: prepared.deadline,
        once,
        declared_run_limit: prepared.declared_run_limit.clone(),
        trace: trace.cloned(),
    }
}

fn prepare_task_refusal(error: Refusal) -> BuildFailure {
    BuildFailure::Refused(error)
}

/// The outbox call of a task send.
pub(crate) fn send(
    request: &SendTaskRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let defs = context.settings().definitions();
    let trace: Option<TaskSendTrace> = request.trace.as_ref().map(task_trace);
    let (raw, retention) = raw_task_item(
        defs,
        request.task.name.as_str(),
        &request.item,
        trace.as_ref(),
        context,
    )?;
    let config = send_config(context);
    let send = SendTask::prepare(&raw, &config).map_err(prepare_task_refusal)?;
    let prepared = send.prepared();
    let item = outbox_task_item(prepared, &request.item, retention, trace.as_ref());
    let payload = encode_outbox_task_send(&item)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Send))))?;
    let keying = Keying::of_once(&prepared.once);
    let definition = RunDefinition::Task {
        task_name: item.task_name.clone(),
    };
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: item.task_run_id,
        verb: DeferredVerb::of(CallerCommandKind::TaskSend, keying),
        payload,
        definition,
        run_entries: unclassed_entry(item.task_run_id),
    })
}

/// The outbox call of a task send batch.
pub(crate) fn send_batch(
    request: &SendTaskBatchRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let defs = context.settings().definitions();
    let trace: Option<TaskSendTrace> = request.trace.as_ref().map(task_trace);
    let mut raw_items = Vec::with_capacity(request.items.0.len());
    let mut retentions = Vec::with_capacity(request.items.0.len());
    for item in &request.items.0 {
        let (raw, retention) = raw_task_item(
            defs,
            request.task.name.as_str(),
            item,
            trace.as_ref(),
            context,
        )?;
        raw_items.push(raw);
        retentions.push(retention);
    }
    let config = send_config(context);
    let batch = SendTaskBatch::prepare(&TaskSendBatch::new(raw_items), &config)
        .map_err(prepare_task_refusal)?;
    let prepared = batch.prepared();
    let items: Vec<OutboxTaskItem> = prepared
        .items
        .iter()
        .zip(request.items.0.iter())
        .zip(retentions)
        .map(|((prepared, item), retention)| {
            outbox_task_item(prepared, item, retention, trace.as_ref())
        })
        .collect();
    let payload = encode_outbox_task_send_batch(&items)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::SendBatch))))?;
    let command_id = items
        .first()
        .map_or_else(Uuid::nil, |item| item.task_run_id);
    let run_ids: Vec<Uuid> = items.iter().map(|item| item.task_run_id).collect();
    let keying = Keying::of_any(items.iter().map(|item| Keying::of_once(&item.once)));
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::of(CallerCommandKind::TaskSendBatch, keying),
        payload,
        definition: RunDefinition::Task {
            task_name: request.task.name.as_str().to_owned(),
        },
        run_entries: unclassed_entries(&run_ids),
    })
}

fn raw_start_item(
    defs: &AppDefinitions,
    target: &WorkflowTarget,
    item: &WorkflowItem,
    trace: Option<&perennial_core_store::workflow_engine::start::WorkflowStartTrace>,
    creating_run: Option<Uuid>,
) -> Result<(WorkflowStartItem, OutboxRetention), Failure> {
    let _declared = workflow_version_declaration(defs, target)?;
    let retention = resolve_outbox_retention(defs, RetentionFamily::Workflow, item.retention)?;
    let declared_run_limit = item
        .run_limit
        .as_ref()
        .map(|limit| limit.declared(creating_run));
    check_run_limit(defs, declared_run_limit.as_ref(), CallField::Workflow)?;
    Ok((
        WorkflowStartItem {
            workflow_run_id: item.run.map(|run| run.uuid()),
            workflow_name: target.name.as_str().to_owned(),
            version: Some(to_i16(target.version.0)),
            priority_override: item.priority.map(|priority| to_i16(priority.0)),
            retention_class_id: 1,
            retention_source: OptionSource::of(item.retention.is_some()),
            plain_input: item.input.as_bytes().to_vec(),
            due: item.due.of_workflow(),
            deadline: item.deadline.0,
            once: item.key.as_ref().map(|key| key.0.clone()),
            declared_run_limit,
            trace: trace.cloned(),
            started_at: item.started_at,
        },
        retention,
    ))
}

fn prepare_start(
    target: &WorkflowTarget,
    item: &WorkflowItem,
    trace: Option<&perennial_core_store::workflow_engine::start::WorkflowStartTrace>,
    context: &BuildContext<'_>,
    contract: CallContract,
) -> Result<(PreparedWorkflowStart, OutboxRetention), BuildFailure> {
    let (raw, retention) = raw_start_item(
        context.settings().definitions(),
        target,
        item,
        trace,
        context.creating_run(),
    )?;
    let prepared = prepare_workflow_start(&raw, &start_config(context)).map_err(|error| {
        contract.refused(
            SubjectTarget::NoTarget,
            error.failure(&build_site(contract.call)),
        )
    })?;
    Ok((prepared, retention))
}

fn outbox_start_item(
    prepared: &PreparedWorkflowStart,
    item: &WorkflowItem,
    retention: OutboxRetention,
    trace: Option<&perennial_core_store::workflow_engine::start::WorkflowStartTrace>,
) -> OutboxStartItem {
    let once = prepared.once.as_ref().map(|once| OutboxOnce {
        key_digest: Some(once.key_digest),
        encoded_text: once.encoded_key_text.clone(),
        keep_micros: once.keep_micros,
    });
    OutboxStartItem {
        workflow_run_id: prepared.workflow_run_id,
        workflow_name: prepared.workflow_name.clone(),
        version: prepared.version.unwrap_or(0),
        priority_override: item.priority.map(|priority| to_i16(priority.0)),
        retention,
        encoded_input: prepared.encoded_input.clone(),
        started_at: prepared.started_at,
        due: prepared.due,
        deadline: prepared.deadline,
        once,
        declared_run_limit: prepared.declared_run_limit.clone(),
        trace: trace.cloned(),
    }
}

/// The outbox call of a workflow start.
pub(crate) fn start(
    request: &StartWorkflowRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let trace = request.trace.as_ref().map(workflow_trace);
    let contract = contract_of::<StartWorkflowInCaller>();
    let (prepared, retention) = prepare_start(
        &request.workflow,
        &request.item,
        trace.as_ref(),
        context,
        contract,
    )?;
    let item = outbox_start_item(&prepared, &request.item, retention, trace.as_ref());
    let payload = encode_outbox_start(&item)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Start))))?;
    let keying = Keying::of_once(&prepared.once);
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: item.workflow_run_id,
        verb: DeferredVerb::of(CallerCommandKind::WorkflowStart, keying),
        payload,
        definition: RunDefinition::Workflow {
            workflow_name: item.workflow_name.clone(),
            version: item.version,
            form: request.workflow.form,
        },
        run_entries: unclassed_entry(item.workflow_run_id),
    })
}

/// The outbox call of a workflow start batch.
pub(crate) fn start_batch(
    request: &StartWorkflowBatchRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let trace = request.trace.as_ref().map(workflow_trace);
    let contract = contract_of::<StartWorkflowBatchInCaller>();
    let defs = context.settings().definitions();
    let mut raw_items = Vec::with_capacity(request.items.0.len());
    let mut retentions = Vec::with_capacity(request.items.0.len());
    for item in &request.items.0 {
        let (raw, retention) = raw_start_item(
            defs,
            &request.workflow,
            item,
            trace.as_ref(),
            context.creating_run(),
        )?;
        raw_items.push(raw);
        retentions.push(retention);
    }
    let batch =
        prepare_workflow_start_batch(&WorkflowStartBatch::new(raw_items), &start_config(context))
            .map_err(|error| {
            contract.refused(
                SubjectTarget::NoTarget,
                error.failure(&build_site(contract.call)),
            )
        })?;
    let items: Vec<OutboxStartItem> = batch
        .items
        .iter()
        .zip(request.items.0.iter())
        .zip(retentions)
        .map(|((prepared_item, item), retention)| {
            outbox_start_item(prepared_item, item, retention, trace.as_ref())
        })
        .collect();
    let payload = encode_outbox_start_batch(&items)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::StartBatch))))?;
    let command_id = items
        .first()
        .map_or_else(Uuid::nil, |item| item.workflow_run_id);
    let run_ids: Vec<Uuid> = items.iter().map(|item| item.workflow_run_id).collect();
    let keying = Keying::of_any(items.iter().map(|item| Keying::of_once(&item.once)));
    let version = to_i16(request.workflow.version.0);
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::of(CallerCommandKind::WorkflowStartBatch, keying),
        payload,
        definition: RunDefinition::Workflow {
            workflow_name: request.workflow.name.as_str().to_owned(),
            version,
            form: request.workflow.form,
        },
        run_entries: unclassed_entries(&run_ids),
    })
}

fn key_failure(error: &ValueCodecError, call: CallName) -> Failure {
    match error {
        ValueCodecError::KeyTextTooLong { actual, .. } => SendValidationError::InvalidKey {
            actual_bytes: *actual,
        }
        .failure(&build_site(call)),
        ValueCodecError::StoredSizeExceeded { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecReturnedFailure { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_) => Failure::refused(
            RefusalKind::Deploy(DeployCode::ValueCodecRefused),
            &error.to_string(),
        ),
    }
}

fn encode_rerun_key(
    context: &BuildContext<'_>,
    command_id: Uuid,
    once: &perennial_core_model::core::task::SendOnce,
    call: CallName,
) -> Result<OutboxOnce, BuildFailure> {
    let keep = KeyKeepWindow::from_send_once(once).map_err(|_| {
        BuildFailure::Failed(
            SendValidationError::KeyWindowOutOfRange {
                keep_micros: once.keep_micros.unwrap_or(u64::MAX),
            }
            .failure(&build_site(call)),
        )
    })?;
    let ctx = CodecContext::new(CodecRole::KeyText, CodecRoot::HeldCall(command_id));
    let encoded_text = encode_stored_bytes(
        Some(context.connected.codec().as_ref()),
        once.key.as_bytes(),
        &ctx,
        Some(KEY_TEXT_STORED_MAXIMUM),
    )
    .map_err(|error| BuildFailure::Failed(key_failure(&error, call)))?;
    Ok(OutboxOnce {
        key_digest: None,
        encoded_text,
        keep_micros: keep.micros_as_i64(),
    })
}

/// The outbox call of a task rerun.
pub(crate) fn task_rerun(
    request: &RerunTaskRunRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let defs = context.settings().definitions();
    let (source_name, definition) = match request.task.as_ref() {
        Some(name) => {
            let _task = task_declaration(defs, name.as_str())?;
            let owned = name.as_str().to_owned();
            (
                Some(owned.clone()),
                RunDefinition::Task { task_name: owned },
            )
        }
        None => (None, RunDefinition::TaskById),
    };
    let mut rerun =
        TaskRerunRequest::new(request.source.uuid(), 1, request.reason.as_str().to_owned());
    rerun.command_id = request.run.map(|run| run.uuid());
    rerun.once = request.key.as_ref().map(|key| key.0.clone());
    rerun.trace =
        request.trace.as_ref().map(
            |trace| perennial_core_store::history::enqueue::TaskSendTrace {
                trace_id: trace.trace_id,
                trace_carrier: trace.carrier.clone(),
            },
        );
    let (_command_id, new_id) = crate::operations::sends::task_send::rerun::assigned_ids(&rerun)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Rerun))))?;
    let once = rerun
        .once
        .as_ref()
        .map(|once| encode_rerun_key(context, new_id, once, CallName::Rerun))
        .transpose()?;
    let trace = rerun.trace;
    let payload_struct = OutboxTaskRerun {
        new_task_run_id: new_id,
        source_task_run_id: request.source.uuid(),
        operator_reason: request.reason.as_str().to_owned(),
        key: once.clone(),
        trace,
        source_task_name: source_name,
    };
    let payload = encode_outbox_task_rerun(&payload_struct)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Rerun))))?;
    let keying = Keying::of_once(&once);
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id: new_id,
        verb: DeferredVerb::of(CallerCommandKind::TaskRerun, keying),
        payload,
        definition,
        run_entries: unclassed_entry(new_id),
    })
}

struct WorkflowRerunTarget {
    target: Option<(String, i16)>,
    form: WorkflowForm,
    definition: RunDefinition,
}

fn workflow_rerun_target_of(
    defs: &AppDefinitions,
    request: &RerunWorkflowRunRequest,
) -> Result<WorkflowRerunTarget, BuildFailure> {
    match (request.workflow.as_ref(), request.form) {
        (Some(target), declared_form) => {
            let _declared = workflow_version_declaration(defs, target)?;
            let form = target.form;
            if declared_form.is_some_and(|other| other != form) {
                return Err(invalid_name(
                    CallField::Workflow,
                    "workflow form differs from the workflow definition",
                )
                .into());
            }
            let name = target.name.as_str().to_owned();
            let version = to_i16(target.version.0);
            let definition = RunDefinition::Workflow {
                workflow_name: name.clone(),
                version,
                form,
            };
            Ok(WorkflowRerunTarget {
                target: Some((name, version)),
                form,
                definition,
            })
        }
        (None, Some(form)) => Ok(WorkflowRerunTarget {
            target: None,
            form,
            definition: RunDefinition::WorkflowById { form },
        }),
        (None, None) => Err(invalid_name(
            CallField::Workflow,
            "workflow rerun in an app outbox names neither a workflow definition nor a workflow form",
        )
        .into()),
    }
}

/// The outbox call of a workflow rerun.
pub(crate) fn workflow_rerun(
    request: &RerunWorkflowRunRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    let WorkflowRerunTarget {
        target,
        form,
        definition,
    } = workflow_rerun_target_of(context.settings().definitions(), request)?;
    let command_id = match request.run.map(|run| run.uuid()) {
        Some(id) if is_client_uuid7(id) => id,
        Some(id) => {
            return Err(BuildFailure::Failed(
                WorkflowRerunError::CommandIdNotUuid7 { command_id: id }
                    .failure(&build_site(CallName::Rerun)),
            ))
        }
        None => mint_workflow_id_placed(IdPlacement::of_rerun_source(request.source.uuid()))
            .map_err(|error| {
                BuildFailure::Failed(
                    SendValidationError::IdGenerationFailed(error)
                        .failure(&build_site(CallName::Rerun)),
                )
            })?,
    };
    let once = request
        .key
        .as_ref()
        .map(|key| encode_rerun_key(context, command_id, &key.0, CallName::Rerun))
        .transpose()?;
    let trace = request.trace.as_ref().map(workflow_trace);
    let payload_struct = OutboxWorkflowRerun {
        new_workflow_run_id: command_id,
        source_workflow_run_id: request.source.uuid(),
        operator_reason: request.reason.as_str().to_owned(),
        key: once.clone(),
        trace,
        target,
        form,
    };
    let payload = encode_outbox_workflow_rerun(&payload_struct)
        .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Rerun))))?;
    let keying = Keying::of_once(&once);
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::of(CallerCommandKind::WorkflowRerun, keying),
        payload,
        definition,
        run_entries: unclassed_entry(command_id),
    })
}

/// The outbox call of a signal.
pub(crate) fn signal(
    request: &SignalWorkflowRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    // The relay resolves the workflow by its name, and the check needs it to
    // find the declared signal: a ref made from an id alone names none.
    let Some(workflow) = request.workflow.as_ref() else {
        return Err(Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::NameInvalid,
                field: CallField::Workflow,
            },
            "a signal in the outbox of a separate app database names its workflow; a run ref made \
             from an id alone names none",
        )
        .into());
    };
    check_signal(
        context.settings().definitions(),
        workflow.as_str(),
        request.signal.name.0.as_str(),
    )?;
    let command_id = match request.request {
        Some(id) => id,
        None => mint_workflow_id().map_err(|error| {
            BuildFailure::Failed(
                SendValidationError::IdGenerationFailed(error)
                    .failure(&build_site(CallName::Signal)),
            )
        })?,
    };
    let (match_key, dedup) = signal_keys(&request.signal);
    let operation = SignalWorkflow::prepare(SignalSendRequest {
        target: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: request.run.uuid(),
            retention_class_id: 0,
        },
        expected: ExpectedWorkflowRun::of_ref(Some(workflow), request.form),
        signal_name: request.signal.name.0.clone(),
        payload: request.signal.payload.as_bytes().to_vec(),
        match_key,
        dedup,
        request_id: command_id,
    })
    .map_err(BuildFailure::Refused)?;
    let signal = operation.into_prepared();
    let bound = PayloadBound::Registered {
        limit_bytes: context.facts.stored_value_limit_length(),
    };
    let values = encode_held_values(
        Some(context.connected.codec().as_ref()),
        &signal,
        command_id,
        bound,
    )
    .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::Signal))))?;
    let target = signal_target_not_yet_located(request.run.uuid());
    let payload =
        encode_outbox_signal_payload(target, &signal.expected, &values, HeldCallOrigin::Caller)
            .map_err(|error| {
                BuildFailure::Failed(
                    OutboxError::from(error).failure(&build_site(CallName::Signal)),
                )
            })?;
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::Signal,
        payload,
        definition: RunDefinition::SignalTarget,
        run_entries: unclassed_entry(command_id),
    })
}

/// The outbox call of a signal-or-start.
pub(crate) fn signal_or_start(
    request: &SignalOrStartWorkflowRequest,
    context: &BuildContext<'_>,
    outbox: &AppOutbox,
) -> Result<OutboxRow, BuildFailure> {
    check_signal(
        context.settings().definitions(),
        request.workflow.name.as_str(),
        request.signal.name.0.as_str(),
    )?;
    let trace = request.trace.as_ref().map(workflow_trace);
    let contract = contract_of::<SignalOrStartWorkflowInCaller>();
    let (prepared_start, retention) = prepare_start(
        &request.workflow,
        &request.item,
        trace.as_ref(),
        context,
        contract,
    )?;
    let start_item = outbox_start_item(&prepared_start, &request.item, retention, trace.as_ref());
    let (match_key, dedup) = signal_keys(&request.signal);
    let call = perennial_core_store::workflow_engine::signals::SignalOrStartRequest {
        start: prepared_start.clone(),
        signal_name: request.signal.name.0.clone(),
        payload: request.signal.payload.as_bytes().to_vec(),
        match_key,
        dedup,
    };
    let prepared = SignalOrStartWorkflow::prepared_of(call).map_err(BuildFailure::Refused)?;
    let bound = PayloadBound::Registered {
        limit_bytes: context.facts.stored_value_limit_length(),
    };
    let command_id = start_item.workflow_run_id;
    let values = encode_held_values(
        Some(context.connected.codec().as_ref()),
        &prepared.signal,
        command_id,
        bound,
    )
    .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::SignalOrStart))))?;
    let payload = encode_outbox_signal_or_start(&OutboxSignalOrStart {
        start: start_item.clone(),
        values,
    })
    .map_err(|error| BuildFailure::Failed(error.failure(&build_site(CallName::SignalOrStart))))?;
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::SignalOrStart,
        payload,
        definition: RunDefinition::Workflow {
            workflow_name: start_item.workflow_name.clone(),
            version: start_item.version,
            form: request.workflow.form,
        },
        run_entries: unclassed_entry(command_id),
    })
}
