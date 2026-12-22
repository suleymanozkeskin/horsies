//! Resolves the names of an outbox row (payload version 4) on the horsies
//! database when the relay applies it. An unknown name is an apply refusal;
//! the row stays until its answer is committed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{read_task_run_definition, TaskReadError};
use crate::broker::outbox::call_names::{
    decode_outbox_signal_or_start, decode_outbox_start, decode_outbox_start_batch,
    decode_outbox_task_rerun, decode_outbox_task_send, decode_outbox_task_send_batch,
    decode_outbox_workflow_rerun, OutboxOnce, OutboxStartItem, OutboxTaskItem, OutboxTaskRerun,
    OutboxWorkflowRerun,
};
use crate::broker::outbox::{
    decode_outbox_signal_payload, CallRefusedAtApply, CallerCommandKind, HeldCallOrigin,
    HeldSignalCommand, HeldSignalValues, TaskRerunCommandPayload, WorkflowRerunCommand,
};
use crate::broker::registries::{RetentionFamily, RetentionKind, WorkflowForm};
use crate::broker::workflow_reads::{read_workflow_run_definition, WorkflowReadOutcome};
use crate::catalog::DeployCode;
use crate::core::history::enqueue::{
    encode_send_options_fingerprint, PrepareSendConfig, PreparedOnceKey, PreparedTaskSend,
    PreparedTaskSendBatch, TaskSendItem,
};
use crate::core::history::identity::fingerprint::task_request_digest;
use crate::core::history::reads::{TaskAbsenceReason, TaskReadOutcome};
use crate::core::history::rerun::{
    prepare_task_rerun_from_source, prepare_workflow_rerun_for_relay, retention_class_of_rerun,
    to_rerun_command_payload, PrepareTaskRerunOutcome, RerunSourceSnapshot, TaskRerunError,
    TaskRerunRefusal, TaskRerunRequest, WorkflowRerunRefusal,
};
use crate::core::task::SendOnce;
use crate::core::value_codec::{
    decode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, STORED_VALUE_MAXIMUM,
};
use crate::db::{CorePool, Transaction, TypedStatement, WorkDeadline};
use crate::operations::wire::families::sends::resolve::{
    max_attempts_of_options, FOREVER_CLASS, PERIOD_CLASS, QUEUE_PRIORITY, TASK_DEFAULTS,
    WORKFLOW_DEFAULT_RETENTION,
};
use crate::refusal::convert::stored_code::{stored_refusal_code_of, StoredRefusalCode};
use crate::workflow_engine::start::{PreparedWorkflowStart, PreparedWorkflowStartBatch};
use crate::workflow_engine::start_fingerprint::compute_workflow_start_digest;

static READ_STORED_LIMIT: TypedStatement = TypedStatement::new(
    "outbox_names_read_stored_limit",
    "SELECT stored_value_limit FROM horsies.horsies_cluster_settings LIMIT 1",
    &[],
);

/// Why a version 4 outbox payload did not resolve to a prepared call.
pub(super) enum ResolveError {
    Refused(CallRefusedAtApply),
    Database(BrokerError),
}

impl From<BrokerError> for ResolveError {
    fn from(error: BrokerError) -> Self {
        Self::Database(error)
    }
}

/// The prepared call that a version 4 outbox payload resolves to.
pub(super) enum ResolvedOutbox {
    TaskSend(Box<PreparedTaskSend>),
    TaskSendBatch(PreparedTaskSendBatch),
    TaskRerun(TaskRerunCommandPayload),
    Start(Box<PreparedWorkflowStart>),
    StartBatch(PreparedWorkflowStartBatch),
    WorkflowRerun(WorkflowRerunCommand, WorkflowForm),
    Signal(HeldSignalCommand),
    SignalOrStart {
        start: Box<PreparedWorkflowStart>,
        values: HeldSignalValues,
    },
}

fn refused(refusal: CallRefusedAtApply) -> ResolveError {
    ResolveError::Refused(refusal)
}

fn deploy(item_index: u32, code: crate::catalog::DeployCode) -> ResolveError {
    refused(CallRefusedAtApply::DeployRefused { item_index, code })
}

fn index_of(index: usize) -> u32 {
    u32::try_from(index).unwrap_or(u32::MAX)
}

fn malformed() -> ResolveError {
    refused(CallRefusedAtApply::PayloadMalformed)
}

fn once_of(once: &OutboxOnce) -> Result<PreparedOnceKey, ResolveError> {
    let key_digest = once.key_digest.ok_or_else(malformed)?;
    Ok(PreparedOnceKey {
        key_digest,
        encoded_key_text: once.encoded_text.clone(),
        keep_micros: once.keep_micros,
    })
}

async fn retention_class_id(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    kind: RetentionKind,
    index: u32,
    deadline: WorkDeadline,
) -> Result<i16, ResolveError> {
    let family_code = family.as_i16();
    let (statement, kind_code, days) = match kind {
        RetentionKind::Period { days } => (&PERIOD_CLASS, 1_i16, Some(days)),
        RetentionKind::Forever => (&FOREVER_CLASS, 2_i16, None),
    };
    let bound = match days.as_ref() {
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
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(deploy(index, DeployCode::RetentionClassNotRegistered));
    };
    column(&row, statement, "retention_class_id")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))
}

async fn workflow_default_retention_class_id(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_name: &str,
    version: i16,
    index: u32,
    deadline: WorkDeadline,
) -> Result<i16, ResolveError> {
    let name_text = workflow_name.to_owned();
    let bound = WORKFLOW_DEFAULT_RETENTION
        .bind()
        .value(&name_text)
        .value(&version)
        .finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(deploy(index, DeployCode::WorkflowVersionNotRegistered));
    };
    column(&row, &WORKFLOW_DEFAULT_RETENTION, "retention_class_id")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))
}

fn codec_refusal(error: &ValueCodecError, index: u32) -> ResolveError {
    match error {
        ValueCodecError::Erased(erased) => {
            refused(CallRefusedAtApply::ValueErased { root: erased.root })
        }
        ValueCodecError::StoredSizeExceeded { .. } => {
            deploy(index, DeployCode::ValueOverRegisteredLimit)
        }
        ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. } => deploy(index, DeployCode::ValueCodecRefused),
    }
}

fn decode_input(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    role: CodecRole,
    root: CodecRoot,
    index: u32,
) -> Result<Vec<u8>, ResolveError> {
    let context = CodecContext::new(role, root);
    decode_stored_bytes(codec, stored, &context).map_err(|error| codec_refusal(&error, index))
}

struct TaskDefaults {
    queue_priority: i16,
    max_attempts: i16,
    retention_class_id: Option<i16>,
}

async fn read_task_defaults(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_name: &str,
    item_index: u32,
    deadline: WorkDeadline,
) -> Result<TaskDefaults, ResolveError> {
    let task_text = task_name.to_owned();
    let rows = query_in(
        tx,
        log,
        &TASK_DEFAULTS.bind().value(&task_text).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(deploy(item_index, DeployCode::TaskNotRegistered));
    };
    let queue_priority: Option<i16> = column(&row, &TASK_DEFAULTS, "queue_priority")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))?;
    let Some(queue_priority) = queue_priority else {
        return Err(deploy(item_index, DeployCode::TaskNotRegistered));
    };
    let options: Vec<u8> = column(&row, &TASK_DEFAULTS, "task_options")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))?;
    let retention_class_id: Option<i16> = column(&row, &TASK_DEFAULTS, "retention_class_id")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))?;
    let Ok(max_attempts) = max_attempts_of_options(&options) else {
        panic!("a stored task options row of {task_name} does not read")
    };
    Ok(TaskDefaults {
        queue_priority,
        max_attempts,
        retention_class_id,
    })
}

async fn resolve_task_priority(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &OutboxTaskItem,
    task_queue_priority: i16,
    item_index: u32,
    deadline: WorkDeadline,
) -> Result<i16, ResolveError> {
    let Some(priority) = item.priority else {
        let Some(queue) = item.queue_override.as_deref() else {
            return Ok(task_queue_priority);
        };
        let queue_text = queue.to_owned();
        let rows = query_in(
            tx,
            log,
            &QUEUE_PRIORITY.bind().value(&queue_text).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let Some(row) = first_row(rows) else {
            return Err(deploy(item_index, DeployCode::QueueNotRegistered));
        };
        return column(&row, &QUEUE_PRIORITY, "priority")
            .map_err(|error| ResolveError::Database(BrokerError::from(error)));
    };
    Ok(priority)
}

async fn resolve_task_item(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    item: &OutboxTaskItem,
    index: usize,
    deadline: WorkDeadline,
) -> Result<PreparedTaskSend, ResolveError> {
    let item_index = index_of(index);
    let defaults = read_task_defaults(tx, log, &item.task_name, item_index, deadline).await?;
    let priority =
        resolve_task_priority(tx, log, item, defaults.queue_priority, item_index, deadline).await?;
    let retention_class_id = match item.retention.kind() {
        Some(kind) => {
            retention_class_id(tx, log, RetentionFamily::Task, kind, item_index, deadline).await?
        }
        None => match defaults.retention_class_id {
            Some(class_id) => class_id,
            None => panic!("queued task {} has no retention_class_id", item.task_name),
        },
    };
    let max_attempts = defaults.max_attempts;
    let root = value_tree_root(None, None, item.task_run_id);
    let plain = decode_input(
        codec,
        &item.encoded_input,
        CodecRole::Input,
        root,
        item_index,
    )?;
    let fingerprint_item = TaskSendItem {
        task_run_id: Some(item.task_run_id),
        task_name: item.task_name.clone(),
        queue_override: item.queue_override.clone(),
        priority,
        max_attempts,
        retention_class_id,
        plain_input: Vec::new(),
        due: item.due,
        deadline: item.deadline,
        once: None,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: None,
        sent_at: Some(item.sent_at),
    };
    let options_fp = encode_send_options_fingerprint(&fingerprint_item);
    let request_digest = task_request_digest(&item.task_name, &plain, &options_fp);
    let once = item.once.as_ref().map(once_of).transpose()?;
    Ok(PreparedTaskSend {
        task_run_id: item.task_run_id,
        task_name: item.task_name.clone(),
        queue_override: item.queue_override.clone(),
        priority,
        max_attempts,
        retention_class_id,
        request_digest,
        encoded_input: item.encoded_input.clone(),
        sent_at: item.sent_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: item.trace.clone(),
    })
}

async fn resolve_start_item(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    item: &OutboxStartItem,
    index: usize,
    deadline: WorkDeadline,
) -> Result<PreparedWorkflowStart, ResolveError> {
    let item_index = index_of(index);
    let retention_class_id = match item.retention.kind() {
        Some(kind) => {
            retention_class_id(
                tx,
                log,
                RetentionFamily::Workflow,
                kind,
                item_index,
                deadline,
            )
            .await?
        }
        None => {
            workflow_default_retention_class_id(
                tx,
                log,
                &item.workflow_name,
                item.version,
                item_index,
                deadline,
            )
            .await?
        }
    };
    let root = CodecRoot::workflow_run(item.workflow_run_id);
    let plain = decode_input(
        codec,
        &item.encoded_input,
        CodecRole::Input,
        root,
        item_index,
    )?;
    let fingerprint_item = crate::workflow_engine::start::WorkflowStartItem {
        workflow_run_id: Some(item.workflow_run_id),
        workflow_name: item.workflow_name.clone(),
        version: Some(item.version),
        priority_override: item.priority_override,
        retention_class_id,
        plain_input: plain,
        due: item.due,
        deadline: item.deadline,
        once: None,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: None,
        started_at: Some(item.started_at),
    };
    let request_digest = compute_workflow_start_digest(&fingerprint_item);
    let once = item.once.as_ref().map(once_of).transpose()?;
    Ok(PreparedWorkflowStart {
        workflow_run_id: item.workflow_run_id,
        workflow_name: item.workflow_name.clone(),
        version: Some(item.version),
        priority_override: item.priority_override,
        retention_class_id,
        request_digest,
        encoded_input: item.encoded_input.clone(),
        started_at: item.started_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit.clone(),
        trace: item.trace.clone(),
    })
}

async fn stored_limit(pool: &CorePool, log: StatementLog) -> Result<usize, ResolveError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_STORED_LIMIT, deadline).await?;
    let rows = query_on(&mut conn, log, &READ_STORED_LIMIT.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(deploy(0, DeployCode::ClusterSettingsNotRegistered));
    };
    let limit: i64 = column(&row, &READ_STORED_LIMIT, "stored_value_limit")
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))?;
    let maximum = STORED_VALUE_MAXIMUM;
    Ok(usize::try_from(limit).unwrap_or(maximum).min(maximum))
}

fn decode_key(
    codec: Option<&dyn ValueCodec>,
    command_id: Uuid,
    once: &OutboxOnce,
) -> Result<String, ResolveError> {
    let context = CodecContext::new(CodecRole::KeyText, CodecRoot::HeldCall(command_id));
    let plain = decode_stored_bytes(codec, &once.encoded_text, &context)
        .map_err(|error| codec_refusal(&error, 0))?;
    String::from_utf8(plain).map_err(|_| malformed())
}

fn once_from_plain(plain: String, keep_micros: Option<i64>) -> Result<SendOnce, ResolveError> {
    match keep_micros {
        None => SendOnce::forever(plain).map_err(|_| malformed()),
        Some(micros) => {
            let micros = u64::try_from(micros).map_err(|_| malformed())?;
            SendOnce::from_micros(plain, micros).map_err(|_| malformed())
        }
    }
}

/// The end of a task rerun that `error` stopped. A failed read of the source is
/// a failure of the database: the call stays queued for the next pass. Pure.
fn map_task_rerun_error(error: TaskRerunError) -> ResolveError {
    match error {
        TaskRerunError::Broker(broker) | TaskRerunError::Read(TaskReadError::Broker(broker)) => {
            ResolveError::Database(broker)
        }
        other @ (TaskRerunError::InvalidOperatorReason { .. }
        | TaskRerunError::InvalidCommandId { .. }
        | TaskRerunError::Validation(_)
        | TaskRerunError::Read(_)
        | TaskRerunError::Send(_)
        | TaskRerunError::Outbox(_)
        | TaskRerunError::OutcomeUnknown { .. }
        | TaskRerunError::CorruptCommandRecord { .. }) => {
            match stored_refusal_code_of(other, crate::operations::CallName::Rerun) {
                Ok(StoredRefusalCode::Deploy(code)) => deploy(0, code),
                Ok(StoredRefusalCode::InvalidCall(code)) => {
                    refused(CallRefusedAtApply::InvalidCallRefused {
                        item_index: 0,
                        code,
                    })
                }
                Err(_) => malformed(),
            }
        }
    }
}

fn map_task_rerun_refusal(refusal: &TaskRerunRefusal, source_id: Uuid) -> CallRefusedAtApply {
    match refusal {
        TaskRerunRefusal::SourceNotEnded { .. } => CallRefusedAtApply::RerunSourceNotEnded {
            source_task_run_id: source_id,
        },
        TaskRerunRefusal::SourceCompleted { .. } => CallRefusedAtApply::RerunSourceCompleted {
            source_task_run_id: source_id,
        },
        TaskRerunRefusal::SourceInputErased { .. } => CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code: DeployCode::RunValueUnreadable,
        },
        TaskRerunRefusal::SourceAbsent { reason, .. } => match reason {
            TaskAbsenceReason::RunNotFound => CallRefusedAtApply::RunNotFound {
                target_id: source_id,
            },
            TaskAbsenceReason::RunDroppedByRetention => CallRefusedAtApply::RunDroppedByRetention {
                target_id: source_id,
            },
            TaskAbsenceReason::RunNotFoundMayStillCommit => {
                CallRefusedAtApply::RunNotFoundMayStillCommit {
                    target_id: source_id,
                }
            }
        },
        TaskRerunRefusal::KeyConflict { .. }
        | TaskRerunRefusal::RunLimitFull { .. }
        | TaskRerunRefusal::IdRangeClosed { .. }
        | TaskRerunRefusal::TaskRunIdConflict { .. }
        | TaskRerunRefusal::RequestRecordLostToRetention { .. } => {
            CallRefusedAtApply::PayloadMalformed
        }
    }
}

/// Refuses the rerun `command` when its source is a run of another task than
/// the ref of the call named (`None`: a ref made from an id names no task). An
/// absent source is no refusal here: the read of the source gives the reason.
async fn check_rerun_task(
    pool: &CorePool,
    log: StatementLog,
    command: &OutboxTaskRerun,
) -> Result<(), ResolveError> {
    let Some(named) = &command.source_task_name else {
        return Ok(());
    };
    let source = command.source_task_run_id;
    let read = read_task_run_definition(pool, log, source)
        .await
        .map_err(|error| map_task_rerun_error(TaskRerunError::Read(error)))?;
    match read {
        TaskReadOutcome::Found(found) if found != *named => {
            Err(refused(CallRefusedAtApply::RunOfAnotherDefinition {
                target_id: source,
            }))
        }
        TaskReadOutcome::Found(_) | TaskReadOutcome::Absent { .. } => Ok(()),
    }
}

/// As [`check_rerun_task`], for the workflow that the ref of the call named and
/// for its form, which each ref names. The version is not compared: a run
/// keeps its workflow when it moves to another version.
async fn check_rerun_workflow(
    pool: &CorePool,
    log: StatementLog,
    command: &OutboxWorkflowRerun,
) -> Result<(), ResolveError> {
    let source = command.source_workflow_run_id;
    let read = read_workflow_run_definition(pool, log, source, None)
        .await
        .map_err(|error| ResolveError::Database(error.into_broker()))?;
    let WorkflowReadOutcome::Found(found) = read else {
        return Ok(());
    };
    let is_the_named_workflow = match &command.target {
        Some((named, _version)) => found.workflow_name == *named,
        None => true,
    };
    match is_the_named_workflow && found.form == command.form {
        true => Ok(()),
        false => Err(refused(CallRefusedAtApply::RunOfAnotherDefinition {
            target_id: source,
        })),
    }
}

async fn resolve_task_rerun(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &OutboxTaskRerun,
) -> Result<TaskRerunCommandPayload, ResolveError> {
    check_rerun_task(pool, log, command).await?;
    let once = match &command.key {
        None => None,
        Some(once) => {
            let plain = decode_key(codec, command.new_task_run_id, once)?;
            Some(once_from_plain(plain, once.keep_micros)?)
        }
    };
    let limit = stored_limit(pool, log).await?;
    let config = PrepareSendConfig {
        codec,
        stored_value_limit: limit,
        ..PrepareSendConfig::default()
    };
    let mut request = TaskRerunRequest::new(
        command.source_task_run_id,
        1,
        command.operator_reason.clone(),
    );
    request.command_id = Some(command.new_task_run_id);
    request.new_task_run_id = Some(command.new_task_run_id);
    request.once = once;
    request.trace = command.trace.clone();
    let snapshot =
        crate::core::history::rerun::read_rerun_source_on_pool(pool, log, &request, &config)
            .await
            .map_err(map_task_rerun_error)?;
    if let RerunSourceSnapshot::Ended { run, end, .. } = &snapshot {
        request.retention_class_id = retention_class_of_rerun(pool, log, run, Some(end.outcome))
            .await
            .map_err(map_task_rerun_error)?;
    }
    let outcome = prepare_task_rerun_from_source(&request, snapshot, &config)
        .map_err(map_task_rerun_error)?;
    match outcome {
        PrepareTaskRerunOutcome::Ready(prepared) => Ok(to_rerun_command_payload(&prepared)),
        PrepareTaskRerunOutcome::Refused(refusal) => Err(refused(map_task_rerun_refusal(
            &refusal,
            command.source_task_run_id,
        ))),
    }
}

async fn resolve_workflow_rerun(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &OutboxWorkflowRerun,
) -> Result<(WorkflowRerunCommand, WorkflowForm), ResolveError> {
    check_rerun_workflow(pool, log, command).await?;
    let key = match &command.key {
        None => crate::core::history::rerun::RerunKey::Unkeyed,
        Some(once) => {
            let plain = decode_key(codec, command.new_workflow_run_id, once)?;
            crate::core::history::rerun::RerunKey::Keyed(once_from_plain(plain, once.keep_micros)?)
        }
    };
    let (rerun, form) = prepare_workflow_rerun_for_relay(
        pool,
        log,
        codec,
        command.new_workflow_run_id,
        command.source_workflow_run_id,
        &command.operator_reason,
        key,
        command.trace.clone(),
    )
    .await
    .map_err(|error| map_workflow_rerun_error(error, command.source_workflow_run_id))?;
    Ok((rerun, form))
}

fn map_workflow_rerun_error(
    error: crate::core::history::rerun::WorkflowRerunError,
    source_id: Uuid,
) -> ResolveError {
    match error {
        crate::core::history::rerun::WorkflowRerunError::Refused(refusal) => {
            refused(map_workflow_rerun_refusal(&refusal, source_id))
        }
        crate::core::history::rerun::WorkflowRerunError::Broker(broker) => {
            ResolveError::Database(broker)
        }
        other @ (crate::core::history::rerun::WorkflowRerunError::ReasonLength { .. }
        | crate::core::history::rerun::WorkflowRerunError::CommandIdNotUuid7 { .. }
        | crate::core::history::rerun::WorkflowRerunError::SourceInputNotDecoded {
            ..
        }
        | crate::core::history::rerun::WorkflowRerunError::Start(_)
        | crate::core::history::rerun::WorkflowRerunError::Prepare(_)
        | crate::core::history::rerun::WorkflowRerunError::OutcomeUnknown { .. }
        | crate::core::history::rerun::WorkflowRerunError::Held(_)) => {
            match stored_refusal_code_of(other, crate::operations::CallName::Rerun) {
                Ok(StoredRefusalCode::Deploy(code)) => deploy(0, code),
                Ok(StoredRefusalCode::InvalidCall(code)) => {
                    refused(CallRefusedAtApply::InvalidCallRefused {
                        item_index: 0,
                        code,
                    })
                }
                Err(_) => malformed(),
            }
        }
    }
}

fn map_workflow_rerun_refusal(
    refusal: &WorkflowRerunRefusal,
    source_id: Uuid,
) -> CallRefusedAtApply {
    match refusal {
        WorkflowRerunRefusal::SourceCompleted => CallRefusedAtApply::RerunSourceCompleted {
            source_task_run_id: source_id,
        },
        WorkflowRerunRefusal::SourceNotEnded { .. } => CallRefusedAtApply::RerunSourceNotEnded {
            source_task_run_id: source_id,
        },
        WorkflowRerunRefusal::SourceIsChild {
            root_workflow_run_id,
        } => CallRefusedAtApply::RerunSourceIsChild {
            root_workflow_run_id: *root_workflow_run_id,
        },
        WorkflowRerunRefusal::SourceInputErased(_) => CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code: DeployCode::RunValueUnreadable,
        },
        WorkflowRerunRefusal::SourceAbsent(reason) => match reason {
            crate::broker::workflow_reads::WorkflowAbsenceReason::RunNotFound => {
                CallRefusedAtApply::RunNotFound {
                    target_id: source_id,
                }
            }
            crate::broker::workflow_reads::WorkflowAbsenceReason::RunDroppedByRetention => {
                CallRefusedAtApply::RunDroppedByRetention {
                    target_id: source_id,
                }
            }
            crate::broker::workflow_reads::WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                CallRefusedAtApply::RunNotFoundMayStillCommit {
                    target_id: source_id,
                }
            }
        },
        WorkflowRerunRefusal::KeyConflict { .. }
        | WorkflowRerunRefusal::RunLimitFull { .. }
        | WorkflowRerunRefusal::IdRangeClosed { .. }
        | WorkflowRerunRefusal::RequestRecordLostToRetention { .. } => {
            CallRefusedAtApply::PayloadMalformed
        }
    }
}

/// Resolves a version 4 outbox payload of `kind` into its prepared call.
pub(super) async fn resolve_outbox_call(
    tx: &mut Transaction<'_>,
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    _command_id: Uuid,
    kind: CallerCommandKind,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<ResolvedOutbox, ResolveError> {
    match kind {
        CallerCommandKind::TaskSend => {
            let item = decode_outbox_task_send(payload).map_err(|_| malformed())?;
            let prepared = resolve_task_item(tx, log, codec, &item, 0, deadline).await?;
            Ok(ResolvedOutbox::TaskSend(Box::new(prepared)))
        }
        CallerCommandKind::TaskSendBatch => {
            let items = decode_outbox_task_send_batch(payload).map_err(|_| malformed())?;
            let mut prepared = Vec::with_capacity(items.len());
            let mut total = 0usize;
            for (index, item) in items.iter().enumerate() {
                let one = resolve_task_item(tx, log, codec, item, index, deadline).await?;
                total = total.saturating_add(one.stored_bytes());
                prepared.push(one);
            }
            Ok(ResolvedOutbox::TaskSendBatch(PreparedTaskSendBatch {
                items: prepared,
                total_stored_bytes: total,
            }))
        }
        CallerCommandKind::TaskRerun => {
            let command = decode_outbox_task_rerun(payload).map_err(|_| malformed())?;
            let resolved = resolve_task_rerun(pool, log, codec, &command).await?;
            Ok(ResolvedOutbox::TaskRerun(resolved))
        }
        CallerCommandKind::WorkflowStart => {
            let item = decode_outbox_start(payload).map_err(|_| malformed())?;
            let prepared = resolve_start_item(tx, log, codec, &item, 0, deadline).await?;
            Ok(ResolvedOutbox::Start(Box::new(prepared)))
        }
        CallerCommandKind::WorkflowStartBatch => {
            let items = decode_outbox_start_batch(payload).map_err(|_| malformed())?;
            let mut prepared = Vec::with_capacity(items.len());
            let mut total = 0usize;
            for (index, item) in items.iter().enumerate() {
                let one = resolve_start_item(tx, log, codec, item, index, deadline).await?;
                total = total.saturating_add(one.stored_bytes());
                prepared.push(one);
            }
            Ok(ResolvedOutbox::StartBatch(PreparedWorkflowStartBatch {
                items: prepared,
                total_stored_bytes: total,
            }))
        }
        CallerCommandKind::WorkflowRerun => {
            let command = decode_outbox_workflow_rerun(payload).map_err(|_| malformed())?;
            let resolved = resolve_workflow_rerun(pool, log, codec, &command).await?;
            Ok(ResolvedOutbox::WorkflowRerun(resolved.0, resolved.1))
        }
        CallerCommandKind::Signal => {
            let (command, origin) =
                decode_outbox_signal_payload(payload).map_err(|_| malformed())?;
            // An outbox row is written by the caller's own transaction on the
            // app database; a database step never writes one.
            match origin {
                HeldCallOrigin::Caller => Ok(ResolvedOutbox::Signal(command)),
                HeldCallOrigin::DurableRun { .. } => Err(malformed()),
            }
        }
        CallerCommandKind::SignalOrStart => {
            let decoded = decode_outbox_signal_or_start(payload).map_err(|_| malformed())?;
            let start = resolve_start_item(tx, log, codec, &decoded.start, 0, deadline).await?;
            Ok(ResolvedOutbox::SignalOrStart {
                start: Box::new(start),
                values: decoded.values,
            })
        }
    }
}
