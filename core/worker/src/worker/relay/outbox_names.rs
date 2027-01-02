//! Resolves the names of an outbox row (payload version 4) on the Perennial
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

use perennial_core_store::broker::cluster_value_limit::{cluster_value_limit, ClusterValueLimit};
use std::borrow::Cow;

use uuid::Uuid;

use super::registered_names::{SendNames, StartNames};
use super::value_failure::{value_failure, ValueFailure};
use super::RelayError;
use perennial_core_db::db::{Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::keys::PreparedOnceKey;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot, ValueCodec,
    CODEC_HEADER_PLAIN,
};
use perennial_core_operations::client_calls::refusal_of::stored_code::{
    stored_refusal_code_of, StoredRefusalCode,
};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_store::broker::core_rows::{column, first_row, query_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::{read_task_run_definition_in, TaskReadError};
use perennial_core_store::broker::outbox::call_names::{
    decode_outbox_signal_or_start, decode_outbox_start, decode_outbox_start_batch,
    decode_outbox_task_rerun, decode_outbox_task_send, decode_outbox_task_send_batch,
    decode_outbox_workflow_rerun, OutboxOnce, OutboxStartItem, OutboxTaskItem, OutboxTaskRerun,
    OutboxWorkflowRerun,
};
use perennial_core_store::broker::outbox::{
    decode_outbox_signal_payload, CallRefusedAtApply, CallerCommandKind, HeldCallOrigin,
    HeldSignalCommand, HeldSignalValues, TaskRerunCommandPayload, WorkflowRerunCommand,
};
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run_definition_in, WorkflowReadOutcome,
};
use perennial_core_store::history::enqueue::{
    encode_send_options_parts, OptionSource, PrepareSendConfig, PreparedTaskSend,
    PreparedTaskSendBatch, SendValidationError,
};
use perennial_core_store::history::identity::fingerprint::task_request_digest;
use perennial_core_store::history::reads::{TaskAbsenceReason, TaskReadOutcome};
use perennial_core_store::history::rerun::{
    prepare_task_rerun_from_source, prepare_workflow_rerun_for_relay, read_rerun_source_in,
    retention_class_of_rerun_in, to_rerun_command_payload, PrepareTaskRerunOutcome,
    RelayedWorkflowRerun, RerunKey, RerunSourceSnapshot, TaskRerunError, TaskRerunRefusal,
    TaskRerunRequest, WorkflowRerunError, WorkflowRerunRefusal,
};
use perennial_core_store::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartValidationError,
};
use perennial_core_store::workflow_engine::start_fingerprint::compute_workflow_start_digest_parts;

static READ_STORED_LIMIT: TypedStatement = TypedStatement::new(
    "outbox_names_read_stored_limit",
    "SELECT cs.stored_value_limit_kind, cs.stored_value_limit \
     FROM perennial.perennial_cluster_settings cs LIMIT 1",
    &[],
);

/// Why a version 4 outbox payload did not resolve to a prepared call.
#[derive(Debug)]
pub(super) enum ResolveError {
    /// The answer of the call: the command row stores it.
    Refused(CallRefusedAtApply),
    /// A read of the Perennial database failed. The call stays queued.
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

fn deploy(item_index: u32, code: perennial_core_model::catalog::DeployCode) -> ResolveError {
    refused(CallRefusedAtApply::DeployRefused { item_index, code })
}

fn index_of(index: usize) -> u32 {
    u32::try_from(index).unwrap_or(u32::MAX)
}

fn malformed() -> ResolveError {
    refused(CallRefusedAtApply::PayloadMalformed)
}

fn once_of(once: OutboxOnce) -> Result<PreparedOnceKey, ResolveError> {
    let key_digest = once.key_digest.ok_or_else(malformed)?;
    Ok(PreparedOnceKey {
        key_digest,
        encoded_key_text: once.encoded_text,
        keep_micros: once.keep_micros,
    })
}

fn decode_input_borrowed<'a>(
    codec: Option<&dyn ValueCodec>,
    stored: &'a [u8],
    role: CodecRole,
    root: CodecRoot,
    index: u32,
) -> Result<Cow<'a, [u8]>, ResolveError> {
    if let Some((&CODEC_HEADER_PLAIN, body)) = stored.split_first() {
        return Ok(Cow::Borrowed(body));
    }
    let context = CodecContext::new(role, root);
    decode_stored_bytes(codec, stored, &context)
        .map(Cow::Owned)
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
/// registered `names` of the call. Takes `item` by value to move its payload
/// and strings without cloning, and hashes plain stored inputs directly.
///
/// Errors: the refusal of a name that is not registered, or a failure of the
/// codec on the input.
fn resolve_task_item(
    codec: Option<&dyn ValueCodec>,
    names: &SendNames,
    item: OutboxTaskItem,
    index: usize,
) -> Result<PreparedTaskSend, ResolveError> {
    let item_index = index_of(index);
    let defaults = names
        .task(&item.task_name)
        .ok_or_else(|| deploy(item_index, DeployCode::TaskNotRegistered))?;
    let priority = priority_of(names, &item, defaults.queue_priority, item_index)?;
    let retention_class_id = match item.retention.kind() {
        Some(kind) => names
            .retention_class(kind)
            .ok_or_else(|| deploy(item_index, DeployCode::RetentionClassNotRegistered))?,
        None => defaults.retention_class_id,
    };
    let max_attempts = defaults.max_attempts;
    let root = value_tree_root(None, None, item.task_run_id);
    let request_digest = {
        let plain = decode_input_borrowed(
            codec,
            &item.encoded_input,
            CodecRole::Input,
            root,
            item_index,
        )?;
        let options_fp = encode_send_options_parts(
            item.queue_override.as_deref(),
            priority,
            OptionSource::of(item.priority.is_some()),
            retention_class_id,
            OptionSource::of(item.retention.kind().is_some()),
            item.due,
            item.deadline,
        );
        task_request_digest(&item.task_name, &plain, &options_fp)
    };
    let once = item.once.map(once_of).transpose()?;
    Ok(PreparedTaskSend {
        task_run_id: item.task_run_id,
        task_name: item.task_name,
        queue_override: item.queue_override,
        priority,
        max_attempts,
        retention_class_id,
        request_digest,
        encoded_input: item.encoded_input,
        sent_at: item.sent_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit,
        trace: item.trace,
    })
}

/// The prepared start of `item`, the item `index` of its call, with the
/// registered `names` of the call. Takes `item` by value to move its payload
/// and strings without cloning, and hashes plain stored inputs directly.
///
/// Errors: as [`resolve_task_item`].
fn resolve_start_item(
    codec: Option<&dyn ValueCodec>,
    names: &StartNames,
    item: OutboxStartItem,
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
    let request_digest = {
        let plain = decode_input_borrowed(
            codec,
            &item.encoded_input,
            CodecRole::Input,
            root,
            item_index,
        )?;
        compute_workflow_start_digest_parts(
            &item.workflow_name,
            &plain,
            retention_class_id,
            OptionSource::of(item.retention.kind().is_some()),
            item.priority_override,
            item.due,
            item.deadline,
        )
    };
    let once = item.once.map(once_of).transpose()?;
    Ok(PreparedWorkflowStart {
        workflow_run_id: item.workflow_run_id,
        workflow_name: item.workflow_name,
        version: Some(item.version),
        priority_override: item.priority_override,
        retention_class_id,
        request_digest,
        encoded_input: item.encoded_input,
        started_at: item.started_at,
        due: item.due,
        deadline: item.deadline,
        once,
        declared_run_limit: item.declared_run_limit,
        trace: item.trace,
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
    items: Vec<OutboxTaskItem>,
    deadline: WorkDeadline,
) -> Result<PreparedTaskSendBatch, ResolveError> {
    let names = SendNames::read_in(tx, log, &items, deadline).await?;
    let mut prepared = Vec::with_capacity(items.len());
    let mut total_stored_bytes = 0usize;
    for (index, item) in items.into_iter().enumerate() {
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
    items: Vec<OutboxStartItem>,
    deadline: WorkDeadline,
) -> Result<PreparedWorkflowStartBatch, ResolveError> {
    let names = StartNames::read_in(tx, log, &items, deadline).await?;
    let mut prepared = Vec::with_capacity(items.len());
    let mut total_stored_bytes = 0usize;
    for (index, item) in items.into_iter().enumerate() {
        let one = resolve_start_item(codec, &names, item, index)?;
        total_stored_bytes = total_stored_bytes.saturating_add(one.stored_bytes());
        prepared.push(one);
    }
    Ok(PreparedWorkflowStartBatch {
        items: prepared,
        total_stored_bytes,
    })
}

async fn stored_limit(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<usize, ResolveError> {
    let rows = query_in(tx, log, &READ_STORED_LIMIT.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(deploy(0, DeployCode::ClusterSettingsNotRegistered));
    };
    let registered = cluster_value_limit(&row, &READ_STORED_LIMIT)
        .map_err(|error| ResolveError::Database(BrokerError::from(error)))?;
    match registered {
        ClusterValueLimit::Registered { bytes } => Ok(bytes),
        ClusterValueLimit::NoSettingsRow => {
            Err(deploy(0, DeployCode::ClusterSettingsNotRegistered))
        }
    }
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
    match stored_refusal_code_of(
        error,
        perennial_core_operations::operations::CallName::Rerun,
    ) {
        Ok(StoredRefusalCode::Deploy(code)) => deploy(0, code),
        Ok(StoredRefusalCode::InvalidCall { code, field: _ }) => {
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
            // The stored answer never changes, so it does not say that the
            // run may still commit.
            TaskAbsenceReason::RunNotFound | TaskAbsenceReason::RunNotFoundMayStillCommit => {
                CallRefusedAtApply::RunNotFound {
                    target_id: source_id,
                }
            }
            TaskAbsenceReason::RunDroppedByRetention => CallRefusedAtApply::RunDroppedByRetention {
                target_id: source_id,
            },
            TaskAbsenceReason::RunDroppedOutsideRetention => {
                CallRefusedAtApply::RunDroppedOutsideRetention {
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
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &OutboxTaskRerun,
    deadline: WorkDeadline,
) -> Result<(), ResolveError> {
    let Some(named) = &command.source_task_name else {
        return Ok(());
    };
    let source = command.source_task_run_id;
    let read = read_task_run_definition_in(tx, log, source, deadline)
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
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &OutboxWorkflowRerun,
    deadline: WorkDeadline,
) -> Result<(), ResolveError> {
    let source = command.source_workflow_run_id;
    let read = read_workflow_run_definition_in(tx, log, source, None, deadline)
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
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &OutboxTaskRerun,
    deadline: WorkDeadline,
) -> Result<TaskRerunCommandPayload, ResolveError> {
    check_rerun_task(tx, log, command, deadline).await?;
    let once = match &command.key {
        None => None,
        Some(once) => {
            let plain = decode_key(codec, command.new_task_run_id, once)?;
            Some(once_from_plain(plain, once.keep_micros)?)
        }
    };
    let limit = stored_limit(tx, log, deadline).await?;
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
    let snapshot = read_rerun_source_in(tx, log, &request, &config, deadline)
        .await
        .map_err(map_task_rerun_error)?;
    if let RerunSourceSnapshot::Ended { run, end, .. } = &snapshot {
        let outcome = Some(end.outcome);
        let class = retention_class_of_rerun_in(tx, log, run, outcome, deadline).await;
        request.retention_class_id = class.map_err(map_task_rerun_error)?;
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
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &OutboxWorkflowRerun,
    deadline: WorkDeadline,
) -> Result<(WorkflowRerunCommand, WorkflowForm), ResolveError> {
    check_rerun_workflow(tx, log, command, deadline).await?;
    let key = match &command.key {
        None => RerunKey::Unkeyed,
        Some(once) => {
            let plain = decode_key(codec, command.new_workflow_run_id, once)?;
            RerunKey::Keyed(once_from_plain(plain, once.keep_micros)?)
        }
    };
    let rerun = RelayedWorkflowRerun {
        new_run_id: command.new_workflow_run_id,
        source_run_id: command.source_workflow_run_id,
        operator_reason: command.operator_reason.clone(),
        key,
        trace: command.trace.clone(),
    };
    prepare_workflow_rerun_for_relay(tx, log, codec, rerun, deadline)
        .await
        .map_err(|error| map_workflow_rerun_error(error, command.source_workflow_run_id))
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
            // As for the source of a task rerun.
            perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason::RunNotFound
            | perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                CallRefusedAtApply::RunNotFound {
                    target_id: source_id,
                }
            }
            perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason::RunDroppedByRetention => {
                CallRefusedAtApply::RunDroppedByRetention {
                    target_id: source_id,
                }
            }
            perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason::RunDroppedOutsideRetention => {
                CallRefusedAtApply::RunDroppedOutsideRetention {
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

/// Resolves a version 4 outbox payload of `kind` into its prepared call. Every
/// read runs on `tx`, the transaction that applies the row: a relay pass holds
/// one connection of its pool, and a second checkout could wait for relays that
/// wait too.
///
/// Errors: [`ResolveError`]: the answer of the call, or a failure that leaves
/// it queued.
pub(super) async fn resolve_outbox_call(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    kind: CallerCommandKind,
    payload: &[u8],
    deadline: WorkDeadline,
) -> Result<ResolvedOutbox, ResolveError> {
    match kind {
        CallerCommandKind::TaskSend => {
            let item = decode_outbox_task_send(payload).map_err(|_| malformed())?;
            let names = SendNames::read_in(tx, log, std::slice::from_ref(&item), deadline).await?;
            let prepared = resolve_task_item(codec, &names, item, 0)?;
            Ok(ResolvedOutbox::TaskSend(Box::new(prepared)))
        }
        CallerCommandKind::TaskSendBatch => {
            let items = decode_outbox_task_send_batch(payload).map_err(|_| malformed())?;
            let batch = resolve_send_batch(tx, log, codec, items, deadline).await?;
            Ok(ResolvedOutbox::TaskSendBatch(batch))
        }
        CallerCommandKind::TaskRerun => {
            let command = decode_outbox_task_rerun(payload).map_err(|_| malformed())?;
            let resolved = resolve_task_rerun(tx, log, codec, &command, deadline).await?;
            Ok(ResolvedOutbox::TaskRerun(resolved))
        }
        CallerCommandKind::WorkflowStart => {
            let item = decode_outbox_start(payload).map_err(|_| malformed())?;
            let names = StartNames::read_in(tx, log, std::slice::from_ref(&item), deadline).await?;
            let prepared = resolve_start_item(codec, &names, item, 0)?;
            Ok(ResolvedOutbox::Start(Box::new(prepared)))
        }
        CallerCommandKind::WorkflowStartBatch => {
            let items = decode_outbox_start_batch(payload).map_err(|_| malformed())?;
            let batch = resolve_start_batch(tx, log, codec, items, deadline).await?;
            Ok(ResolvedOutbox::StartBatch(batch))
        }
        CallerCommandKind::WorkflowRerun => {
            let command = decode_outbox_workflow_rerun(payload).map_err(|_| malformed())?;
            let resolved = resolve_workflow_rerun(tx, log, codec, &command, deadline).await?;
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
            let names =
                StartNames::read_in(tx, log, std::slice::from_ref(&decoded.start), deadline)
                    .await?;
            let start = resolve_start_item(codec, &names, decoded.start, 0)?;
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
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_model::core::value_codec::{CodecOperation, ValueCodecError};
    use perennial_core_store::broker::enqueue_task::SendTaskError;
    use perennial_core_store::broker::outbox::OutboxError;
    use perennial_core_store::workflow_engine::start_statement::StartWorkflowError;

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
            crash: perennial_core_model::core::value_codec::CodecCrash::Panicked,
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

    /// Exact-count test: `resolve_task_item` and `resolve_start_item`
    /// move `encoded_input` (exact pointer identity) and hash plain bytes in
    /// place with 0 heap allocations.
    #[test]
    fn resolve_task_and_start_item_move_payload_with_zero_allocs() {
        use std::collections::HashMap;

        use chrono::Utc;

        use super::super::registered_names::TaskDefaults;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
        use perennial_core_store::broker::outbox::call_names::OutboxRetention;
        use perennial_core_store::history::enqueue::TaskSendDue;
        use perennial_core_store::workflow_engine::start::{
            WorkflowStartDeadline, WorkflowStartDue,
        };

        let task_payload = vec![CODEC_HEADER_PLAIN; 64 * 1024 + 1];
        let task_ptr = task_payload.as_ptr();
        let task_item = OutboxTaskItem {
            task_run_id: Uuid::from_u128(1),
            task_name: "orders.charge".to_owned(),
            queue_override: Some("payments".to_owned()),
            priority: Some(50),
            retention: OutboxRetention::NotSet,
            encoded_input: task_payload,
            sent_at: Utc::now(),
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
        };
        let send_names = SendNames::for_test(
            HashMap::from([(
                "orders.charge".to_owned(),
                TaskDefaults {
                    queue_priority: 50,
                    max_attempts: 3,
                    retention_class_id: 1,
                },
            )]),
            HashMap::new(),
            HashMap::new(),
        );
        let start_payload = vec![CODEC_HEADER_PLAIN; 64 * 1024 + 1];
        let start_ptr = start_payload.as_ptr();
        let start_item = OutboxStartItem {
            workflow_run_id: Uuid::from_u128(2),
            workflow_name: "orders.flow".to_owned(),
            version: 1,
            priority_override: None,
            retention: OutboxRetention::NotSet,
            encoded_input: start_payload,
            started_at: Utc::now(),
            due: WorkflowStartDue::Immediate,
            deadline: WorkflowStartDeadline::OfVersion,
            once: None,
            declared_run_limit: None,
            trace: None,
        };
        let start_names = StartNames::for_test(
            HashMap::new(),
            HashMap::from([("orders.flow".to_owned(), vec![(1, 7)])]),
        );

        let before = alloc_count_of_this_thread();
        let prepared_task = resolve_task_item(None, &send_names, task_item, 0).expect("task");
        let prepared_start = resolve_start_item(None, &start_names, start_item, 0).expect("start");
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(prepared_task.encoded_input.as_ptr(), task_ptr);
        assert_eq!(prepared_start.encoded_input.as_ptr(), start_ptr);
        assert_eq!(allocs, 0, "expected 0 heap allocs, got {allocs}");
    }
}
