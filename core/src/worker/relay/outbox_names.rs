//! Resolves the names of an outbox row (payload version 4) on the horsies
//! database when the relay applies it. An unknown name is an apply refusal;
//! the row stays until its answer is committed.
//!
//! Only an answer of the engine ends the call of a row. A failure of the
//! database, of the value codec or of the relay is no answer: the row stays,
//! and the relay applies it again.
//!
//! The `registered_names` module reads the registry rows of all items of a call
//! first, with one statement for each kind of name.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::registered_names::{SendNames, StartNames};
use super::value_failure::{value_failure, ValueFailure};
use super::RelayError;
use crate::broker::core_rows::{checkout_batch, column, first_row, query_on, StatementLog};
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
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::{read_workflow_run_definition, WorkflowReadOutcome};
use crate::catalog::DeployCode;
use crate::core::history::enqueue::{
    encode_send_options_fingerprint, OptionSource, PrepareSendConfig, PreparedOnceKey,
    PreparedTaskSend, PreparedTaskSendBatch, SendValidationError, TaskSendItem,
};
use crate::core::history::identity::fingerprint::task_request_digest;
use crate::core::history::reads::{TaskAbsenceReason, TaskReadOutcome};
use crate::core::history::rerun::{
    prepare_task_rerun_from_source, prepare_workflow_rerun_for_relay, retention_class_of_rerun,
    to_rerun_command_payload, PrepareTaskRerunOutcome, RerunSourceSnapshot, TaskRerunError,
    TaskRerunRefusal, TaskRerunRequest, WorkflowRerunError, WorkflowRerunRefusal,
};
use crate::core::task::SendOnce;
use crate::core::value_codec::{
    decode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot, ValueCodec,
    STORED_VALUE_MAXIMUM,
};
use crate::db::{CorePool, Transaction, TypedStatement, WorkDeadline};
use crate::operations::wire::families::sends::resolve::{read_rerun_limit_in, RerunLimitError};
use crate::refusal::convert::stored_code::{stored_refusal_code_of, StoredRefusalCode};
use crate::refusal::convert::RefusalOf;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use crate::workflow_engine::start_fingerprint::compute_workflow_start_digest;

static READ_STORED_LIMIT: TypedStatement = TypedStatement::new(
    "outbox_names_read_stored_limit",
    "SELECT stored_value_limit FROM horsies.horsies_cluster_settings LIMIT 1",
    &[],
);

/// Why a version 4 outbox payload did not resolve to a prepared call.
#[derive(Debug)]
pub(super) enum ResolveError {
    /// The answer of the call: the command row stores it.
    Refused(CallRefusedAtApply),
    /// A read of the horsies database failed. The call stays queued.
    Database(BrokerError),
    /// Another failure that is no answer of the call. The call stays queued.
    StaysQueued(RelayError),
}

impl From<BrokerError> for ResolveError {
    fn from(error: BrokerError) -> Self {
        Self::Database(error)
    }
}

impl From<ValueFailure> for ResolveError {
    fn from(failure: ValueFailure) -> Self {
        match failure {
            ValueFailure::Refused(refusal) => Self::Refused(refusal),
            ValueFailure::StaysQueued(error) => Self::StaysQueued(error),
        }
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

fn decode_input(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    role: CodecRole,
    root: CodecRoot,
    index: u32,
) -> Result<Vec<u8>, ResolveError> {
    let context = CodecContext::new(role, root);
    decode_stored_bytes(codec, stored, &context)
        .map_err(|error| ResolveError::from(value_failure(error, index)))
}

/// The priority of `item`: its own, or the priority of the queue that it names,
/// or `task_queue_priority`. Pure.
///
/// Errors: the refusal of a queue that is not registered.
fn priority_of(
    names: &SendNames,
    item: &OutboxTaskItem,
    task_queue_priority: i16,
    item_index: u32,
) -> Result<i16, ResolveError> {
    match (item.priority, item.queue_override.as_deref()) {
        (Some(priority), _) => Ok(priority),
        (None, None) => Ok(task_queue_priority),
        (None, Some(queue)) => names
            .queue_priority(queue)
            .ok_or_else(|| deploy(item_index, DeployCode::QueueNotRegistered)),
    }
}

/// The prepared send of `item`, the item `index` of its call, with the
/// registered `names` of the call. The codec decodes its input.
///
/// Errors: the refusal of a name that is not registered, or a failure of the
/// codec on the input.
fn resolve_task_item(
    codec: Option<&dyn ValueCodec>,
    names: &SendNames,
    item: &OutboxTaskItem,
    index: usize,
) -> Result<PreparedTaskSend, ResolveError> {
    let item_index = index_of(index);
    let defaults = names
        .task(&item.task_name)
        .ok_or_else(|| deploy(item_index, DeployCode::TaskNotRegistered))?;
    let priority = priority_of(names, item, defaults.queue_priority, item_index)?;
    let retention_class_id = match item.retention.kind() {
        Some(kind) => names
            .retention_class(kind)
            .ok_or_else(|| deploy(item_index, DeployCode::RetentionClassNotRegistered))?,
        None => defaults.retention_class_id,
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
        priority_source: OptionSource::of(item.priority.is_some()),
        max_attempts,
        retention_class_id,
        retention_source: OptionSource::of(item.retention.kind().is_some()),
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

/// The prepared start of `item`, the item `index` of its call, with the
/// registered `names` of the call. The codec decodes its input.
///
/// Errors: as [`resolve_task_item`].
fn resolve_start_item(
    codec: Option<&dyn ValueCodec>,
    names: &StartNames,
    item: &OutboxStartItem,
    index: usize,
) -> Result<PreparedWorkflowStart, ResolveError> {
    let item_index = index_of(index);
    let retention_class_id = match item.retention.kind() {
        Some(kind) => names
            .retention_class(kind)
            .ok_or_else(|| deploy(item_index, DeployCode::RetentionClassNotRegistered))?,
        None => names
            .version_class(&item.workflow_name, item.version)
            .ok_or_else(|| deploy(item_index, DeployCode::WorkflowVersionNotRegistered))?,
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
        retention_source: OptionSource::of(item.retention.kind().is_some()),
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

/// The prepared sends of `items`, judged in their order.
///
/// Errors: as [`resolve_task_item`] for the first item that does not resolve,
/// or a failed read of the names.
async fn resolve_send_batch(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[OutboxTaskItem],
    deadline: WorkDeadline,
) -> Result<PreparedTaskSendBatch, ResolveError> {
    let names = SendNames::read_in(tx, log, items, deadline).await?;
    let mut prepared = Vec::with_capacity(items.len());
    let mut total_stored_bytes = 0usize;
    for (index, item) in items.iter().enumerate() {
        let one = resolve_task_item(codec, &names, item, index)?;
        total_stored_bytes = total_stored_bytes.saturating_add(one.stored_bytes());
        prepared.push(one);
    }
    Ok(PreparedTaskSendBatch {
        items: prepared,
        total_stored_bytes,
    })
}

/// The prepared starts of `items`, judged in their order.
///
/// Errors: as [`resolve_send_batch`].
async fn resolve_start_batch(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    items: &[OutboxStartItem],
    deadline: WorkDeadline,
) -> Result<PreparedWorkflowStartBatch, ResolveError> {
    let names = StartNames::read_in(tx, log, items, deadline).await?;
    let mut prepared = Vec::with_capacity(items.len());
    let mut total_stored_bytes = 0usize;
    for (index, item) in items.iter().enumerate() {
        let one = resolve_start_item(codec, &names, item, index)?;
        total_stored_bytes = total_stored_bytes.saturating_add(one.stored_bytes());
        prepared.push(one);
    }
    Ok(PreparedWorkflowStartBatch {
        items: prepared,
        total_stored_bytes,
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
        .map_err(|error| ResolveError::from(value_failure(error, 0)))?;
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

/// The refusal of a rerun that `error` ended, by the closed code that a command
/// row stores. An error with no such code is no answer of the call. Pure.
fn rerun_refusal_by_code<E: RefusalOf + std::fmt::Display>(error: E) -> ResolveError {
    let cause = error.to_string();
    match stored_refusal_code_of(error, crate::operations::CallName::Rerun) {
        Ok(StoredRefusalCode::Deploy(code)) => deploy(0, code),
        Ok(StoredRefusalCode::InvalidCall(code)) => {
            refused(CallRefusedAtApply::InvalidCallRefused {
                item_index: 0,
                code,
            })
        }
        Err(_no_stored_code) => ResolveError::StaysQueued(RelayError::RerunNotPrepared { cause }),
    }
}

/// What `error` does to the task rerun of a row. A failed read of the source is
/// a failure of the database: the call stays queued for the next pass. Pure.
fn map_task_rerun_error(error: TaskRerunError) -> ResolveError {
    match error {
        TaskRerunError::Broker(broker) | TaskRerunError::Read(TaskReadError::Broker(broker)) => {
            ResolveError::Database(broker)
        }
        TaskRerunError::Read(TaskReadError::Codec(codec))
        | TaskRerunError::Validation(SendValidationError::ValueCodecRefused {
            source: codec,
            ..
        }) => ResolveError::from(value_failure(codec, 0)),
        other @ (TaskRerunError::InvalidOperatorReason { .. }
        | TaskRerunError::InvalidCommandId { .. }
        | TaskRerunError::Validation(_)
        | TaskRerunError::Read(_)
        | TaskRerunError::Send(_)
        | TaskRerunError::Outbox(_)
        | TaskRerunError::OutcomeUnknown { .. }
        | TaskRerunError::CorruptCommandRecord { .. }) => rerun_refusal_by_code(other),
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

/// What a failed read of the run limit of the source does to the rerun. Pure.
fn map_rerun_limit_error(error: RerunLimitError) -> ResolveError {
    match error {
        RerunLimitError::Broker(broker) => ResolveError::Database(broker),
        other @ (RerunLimitError::NotRegistered { .. }
        | RerunLimitError::SourceKeyMissing
        | RerunLimitError::Scope(_)) => rerun_refusal_by_code(other),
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
    tx: &mut Transaction<'_>,
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &OutboxTaskRerun,
    deadline: WorkDeadline,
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
    // The new run holds the run limit of its source, as a direct rerun does.
    if let RerunSourceSnapshot::Ended { run, .. } = &snapshot {
        request.declared_run_limit =
            read_rerun_limit_in(tx, log, deadline, run.run_limit_id, run.limit_key_digest)
                .await
                .map_err(map_rerun_limit_error)?;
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

/// What `error` does to the rerun of the workflow run `source_id` of a row.
/// Pure.
fn map_workflow_rerun_error(error: WorkflowRerunError, source_id: Uuid) -> ResolveError {
    match error {
        WorkflowRerunError::Refused(refusal) => {
            refused(map_workflow_rerun_refusal(&refusal, source_id))
        }
        WorkflowRerunError::Broker(broker) => ResolveError::Database(broker),
        WorkflowRerunError::Prepare(WorkflowStartValidationError::ValueCodecRefused {
            source,
            ..
        }) => ResolveError::from(value_failure(source, 0)),
        // The codec cannot decode the input now.
        not_decoded @ WorkflowRerunError::SourceInputNotDecoded { .. } => {
            ResolveError::StaysQueued(RelayError::RerunNotPrepared {
                cause: not_decoded.to_string(),
            })
        }
        other @ (WorkflowRerunError::ReasonLength { .. }
        | WorkflowRerunError::CommandIdNotUuid7 { .. }
        | WorkflowRerunError::Start(_)
        | WorkflowRerunError::Prepare(_)
        | WorkflowRerunError::OutcomeUnknown { .. }
        | WorkflowRerunError::Held(_)) => rerun_refusal_by_code(other),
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
///
/// Errors: [`ResolveError`]: the answer of the call, or a failure that leaves
/// it queued.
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
            let named = std::slice::from_ref(&item);
            let names = SendNames::read_in(tx, log, named, deadline).await?;
            let prepared = resolve_task_item(codec, &names, &item, 0)?;
            Ok(ResolvedOutbox::TaskSend(Box::new(prepared)))
        }
        CallerCommandKind::TaskSendBatch => {
            let items = decode_outbox_task_send_batch(payload).map_err(|_| malformed())?;
            let batch = resolve_send_batch(tx, log, codec, &items, deadline).await?;
            Ok(ResolvedOutbox::TaskSendBatch(batch))
        }
        CallerCommandKind::TaskRerun => {
            let command = decode_outbox_task_rerun(payload).map_err(|_| malformed())?;
            let resolved = resolve_task_rerun(tx, pool, log, codec, &command, deadline).await?;
            Ok(ResolvedOutbox::TaskRerun(resolved))
        }
        CallerCommandKind::WorkflowStart => {
            let item = decode_outbox_start(payload).map_err(|_| malformed())?;
            let named = std::slice::from_ref(&item);
            let names = StartNames::read_in(tx, log, named, deadline).await?;
            let prepared = resolve_start_item(codec, &names, &item, 0)?;
            Ok(ResolvedOutbox::Start(Box::new(prepared)))
        }
        CallerCommandKind::WorkflowStartBatch => {
            let items = decode_outbox_start_batch(payload).map_err(|_| malformed())?;
            let batch = resolve_start_batch(tx, log, codec, &items, deadline).await?;
            Ok(ResolvedOutbox::StartBatch(batch))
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
            let named = std::slice::from_ref(&decoded.start);
            let names = StartNames::read_in(tx, log, named, deadline).await?;
            let start = resolve_start_item(codec, &names, &decoded.start, 0)?;
            Ok(ResolvedOutbox::SignalOrStart {
                start: Box::new(start),
                values: decoded.values,
            })
        }
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::broker::enqueue_task::SendTaskError;
    use crate::broker::outbox::OutboxError;
    use crate::catalog::InvalidCallCode;
    use crate::core::value_codec::{CodecOperation, ValueCodecError};
    use crate::workflow_engine::start_statement::StartWorkflowError;

    /// What a failure does to the call of a row.
    #[derive(Debug, PartialEq, Eq)]
    enum CallEnd {
        Answered(CallRefusedAtApply),
        /// The call stays queued, and the pass stops when the failure can clear.
        DatabaseFailed,
        /// The call stays queued, and the pass goes on.
        StaysQueued,
    }

    fn end_of(error: ResolveError) -> CallEnd {
        match error {
            ResolveError::Refused(refusal) => CallEnd::Answered(refusal),
            ResolveError::Database(_failure) => CallEnd::DatabaseFailed,
            ResolveError::StaysQueued(_failure) => CallEnd::StaysQueued,
        }
    }

    fn lost_connection() -> BrokerError {
        BrokerError::ConnectionFailed("the server closed the connection".to_owned())
    }

    fn codec_raised() -> ValueCodecError {
        ValueCodecError::CodecPanicked {
            role: CodecRole::Input,
            root: CodecRoot::HeldCall(Uuid::from_u128(1)),
            operation: CodecOperation::Decode,
        }
    }

    fn deploy_refusal(code: DeployCode) -> CallEnd {
        CallEnd::Answered(CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code,
        })
    }

    fn invalid_call(code: InvalidCallCode) -> CallEnd {
        CallEnd::Answered(CallRefusedAtApply::InvalidCallRefused {
            item_index: 0,
            code,
        })
    }

    /// A connection that is lost while the relay reads the source, a codec
    /// that raises on the input of the source, and a failure with no stored
    /// code are no answers of a committed rerun.
    #[test]
    fn only_an_answer_of_the_engine_ends_the_task_rerun_of_a_row() {
        let table = [
            (
                TaskRerunError::Broker(lost_connection()),
                CallEnd::DatabaseFailed,
            ),
            (
                TaskRerunError::Read(TaskReadError::Broker(lost_connection())),
                CallEnd::DatabaseFailed,
            ),
            (
                TaskRerunError::Read(TaskReadError::Codec(codec_raised())),
                CallEnd::StaysQueued,
            ),
            (
                TaskRerunError::Validation(SendValidationError::ValueCodecRefused {
                    item_index: 0,
                    source: codec_raised(),
                }),
                CallEnd::StaysQueued,
            ),
            (
                TaskRerunError::Send(SendTaskError::Broker(lost_connection())),
                CallEnd::StaysQueued,
            ),
            (
                TaskRerunError::Outbox(OutboxError::Broker(lost_connection())),
                CallEnd::StaysQueued,
            ),
            (
                TaskRerunError::CorruptCommandRecord {
                    reason: "a stored row".to_owned(),
                },
                CallEnd::StaysQueued,
            ),
            (
                TaskRerunError::Send(SendTaskError::TaskNotRegistered {
                    item_index: 0,
                    task_name: "t.gone".to_owned(),
                }),
                deploy_refusal(DeployCode::TaskNotRegistered),
            ),
            (
                TaskRerunError::InvalidOperatorReason { actual_bytes: 0 },
                invalid_call(InvalidCallCode::TextSizeOutOfRange),
            ),
            (
                TaskRerunError::Validation(SendValidationError::PriorityOutOfRange { priority: 0 }),
                invalid_call(InvalidCallCode::CountOutOfRange),
            ),
        ];
        for (error, expected) in table {
            let text = error.to_string();
            assert_eq!(end_of(map_task_rerun_error(error)), expected, "{text}");
        }
    }

    /// As for a task rerun. The refusals of the source are answers.
    #[test]
    fn only_an_answer_of_the_engine_ends_the_workflow_rerun_of_a_row() {
        let source = Uuid::from_u128(7);
        let table = [
            (
                WorkflowRerunError::Broker(lost_connection()),
                CallEnd::DatabaseFailed,
            ),
            (
                WorkflowRerunError::SourceInputNotDecoded {
                    source_run: source,
                    cause: codec_raised().to_string(),
                },
                CallEnd::StaysQueued,
            ),
            (
                WorkflowRerunError::Prepare(WorkflowStartValidationError::ValueCodecRefused {
                    item_index: 0,
                    source: codec_raised(),
                }),
                CallEnd::StaysQueued,
            ),
            (
                WorkflowRerunError::Start(StartWorkflowError::Broker(lost_connection())),
                CallEnd::StaysQueued,
            ),
            (
                WorkflowRerunError::Held(OutboxError::Broker(lost_connection())),
                CallEnd::StaysQueued,
            ),
            (
                WorkflowRerunError::Refused(WorkflowRerunRefusal::SourceCompleted),
                CallEnd::Answered(CallRefusedAtApply::RerunSourceCompleted {
                    source_task_run_id: source,
                }),
            ),
            (
                WorkflowRerunError::ReasonLength { bytes: 0 },
                invalid_call(InvalidCallCode::TextSizeOutOfRange),
            ),
        ];
        for (error, expected) in table {
            let text = error.to_string();
            assert_eq!(
                end_of(map_workflow_rerun_error(error, source)),
                expected,
                "{text}"
            );
        }
    }

    #[test]
    fn a_failed_read_of_the_run_limit_of_a_source_leaves_the_rerun_queued() {
        let table = [
            (
                RerunLimitError::Broker(lost_connection()),
                CallEnd::DatabaseFailed,
            ),
            (
                RerunLimitError::NotRegistered { run_limit_id: 4 },
                deploy_refusal(DeployCode::RunLimitNotRegistered),
            ),
            (
                RerunLimitError::SourceKeyMissing,
                deploy_refusal(DeployCode::RunValueUnreadable),
            ),
        ];
        for (error, expected) in table {
            let text = error.to_string();
            assert_eq!(end_of(map_rerun_limit_error(error)), expected, "{text}");
        }
    }
}
