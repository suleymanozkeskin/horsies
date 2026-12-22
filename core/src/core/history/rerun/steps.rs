//! Pure 0.9.0 task rerun request validation, source eligibility checks,
//! `ValueCodec` re-framing, and pre-codec rerun digest preparation.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::enqueue_task::{ReplayedRunEnd, RerunLineage};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{retention_family_of_task_run_id, TaskReadError};
use crate::broker::registries::RetentionFamily;
use crate::catalog::{RunEndKind, TaskRunStateCode};
use crate::core::defaults::{
    KEY_TEXT_PLAIN_MAXIMUM, KEY_TEXT_STORED_MAXIMUM, MAX_ATTEMPTS_MAX, MAX_ATTEMPTS_MIN,
    OPERATOR_REASON_MAXIMUM, QUEUE_NAME_MAX_BYTES, STORED_VALUE_MAXIMUM, TRACE_CARRIER_MAXIMUM,
};
use crate::core::history::enqueue::{
    encode_send_options_fingerprint, DeclaredRunLimitBinding, OptionSource, PrepareSendConfig,
    PreparedOnceKey, PreparedTaskSend, RunLimitKeying, SendValidationError, TaskSendDeadline,
    TaskSendDue, TaskSendItem, TaskSendTrace,
};
use crate::core::history::identity::fingerprint::task_rerun_request_digest;
use crate::core::history::identity::key_horizon::{KeyKeepWindow, KeyKeepWindowError};
use crate::core::history::identity::keys::task_key_digest;
use crate::core::history::identity::uuid7::{is_client_uuid7, mint_task_id, uuid7_birth_at};
use crate::core::history::reads::{
    DecodedValue, TaskAbsenceReason, TaskRunEndRecord, TaskRunLifecycleState, TaskRunRecord,
};
use crate::core::task::SendOnce;
use crate::core::value_codec::{
    encode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, ValueErased,
};
use crate::db::StatementFailure;

/// Caller request to rerun an ended non-completed task run (`origin = 3`).
///
/// Eligible source runs include plain tasks (`origin = 1`), scheduled fires
/// (`origin = 2`), earlier reruns (`origin = 3`), workflow step tasks
/// (`origin = 4`), step/run hook tasks (`origin = 5, 6`), and durable-sent
/// tasks (`origin = 7`), provided the source has ended with `outcome IN (2, 3, 4)`
/// (`Failed`, `Cancelled`, or `DeadlinePassed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRerunRequest {
    /// Optional client-minted UUIDv7 command ID (`horsies_operator_commands.command_id`
    /// or `horsies_caller_commands.command_id`). When `None`, minted automatically.
    pub command_id: Option<Uuid>,
    /// Optional client-minted UUIDv7 for the new rerun task run. When `None`,
    /// uses `command_id`.
    pub new_task_run_id: Option<Uuid>,
    /// Source task run ID (client UUIDv7 for Family 1 or engine UUIDv8 for Family 2).
    pub source_task_run_id: Uuid,
    /// Optional hint naming the source's retention class for O(1) leaf lookup.
    pub source_retention_class_id: Option<i16>,
    /// Optional override for the [`crate::ValueCodec`] root used to decode
    /// the source's stored input when `input_override` is `None`.
    pub source_codec_root_override: Option<CodecRoot>,
    /// Family-1 (Task) retention class ID for the new rerun task run (`origin = 3`).
    pub retention_class_id: i16,
    /// Operator reason recorded on `horsies_operator_commands` (`1..=1,024` UTF-8 bytes).
    pub operator_reason: String,
    /// Optional plain canonical input bytes overriding the source's input.
    /// When `None`, the source's stored input is decoded and re-encoded under
    /// the new rerun's `task_run_id`.
    pub input_override: Option<Vec<u8>>,
    /// Optional queue override; defaults to the source's queue (or definition default).
    pub queue_override: Option<String>,
    /// Optional priority override (`1..=100`); defaults to the source's priority.
    pub priority: Option<i16>,
    /// Optional max_attempts override (`1..=32,767`); defaults to the source's max_attempts.
    pub max_attempts: Option<i16>,
    /// When the new rerun becomes due (defaults to [`TaskSendDue::Immediate`]).
    pub due: TaskSendDue,
    /// Optional deadline for the new rerun (never copied from source).
    pub deadline: Option<TaskSendDeadline>,
    /// Optional idempotency key (`Once(key, keep)` or `Once::forever(key)`).
    pub once: Option<SendOnce>,
    /// Optional declared run-limit binding verified against `horsies_task_names`.
    pub declared_run_limit: Option<DeclaredRunLimitBinding>,
    /// Producer trace context of the rerun caller span ONLY (never copied from source).
    pub trace: Option<TaskSendTrace>,
    /// Optional explicit send timestamp; defaults to the new UUIDv7 birth timestamp.
    pub sent_at: Option<DateTime<Utc>>,
}

impl TaskRerunRequest {
    /// Construct a minimal immediate, unkeyed rerun request reusing the source's
    /// input, queue, priority, and `max_attempts`.
    pub fn new(
        source_task_run_id: Uuid,
        retention_class_id: i16,
        operator_reason: impl Into<String>,
    ) -> Self {
        Self {
            command_id: None,
            new_task_run_id: None,
            source_task_run_id,
            source_retention_class_id: None,
            source_codec_root_override: None,
            retention_class_id,
            operator_reason: operator_reason.into(),
            input_override: None,
            queue_override: None,
            priority: None,
            max_attempts: None,
            due: TaskSendDue::Immediate,
            deadline: None,
            once: None,
            declared_run_limit: None,
            trace: None,
            sent_at: None,
        }
    }
}

/// Snapshot of a source task run read from its leaf partitions prior to rerun
/// eligibility evaluation and input re-framing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RerunSourceSnapshot {
    Live {
        source_task_run_id: Uuid,
        state_code: TaskRunStateCode,
    },
    Absent {
        source_task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
    Ended {
        run: Box<TaskRunRecord>,
        end: Box<TaskRunEndRecord>,
        /// Decoded input when `input_override` was not provided, or `None` if
        /// the caller supplied an explicit override.
        decoded_input: Option<DecodedValue>,
    },
}

/// Domain refusal returned when a task rerun cannot proceed without violating
/// lifecycle, retention, erasure, idempotency, or run-limit invariants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRerunRefusal {
    SourceNotEnded {
        source_task_run_id: Uuid,
        state_code: TaskRunStateCode,
    },
    SourceCompleted {
        source_task_run_id: Uuid,
    },
    SourceAbsent {
        source_task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
    SourceInputErased {
        source_task_run_id: Uuid,
        erased: ValueErased,
    },
    KeyConflict {
        key_digest: Uuid,
        existing_task_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    RunLimitFull {
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
        /// The most runs of one key that hold a place at once.
        max_open: u32,
    },
    IdRangeClosed {
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    TaskRunIdConflict {
        task_run_id: Uuid,
    },
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },
}

/// Validated, pre-digested, codec-encoded task rerun ready for direct execution,
/// inline caller-transaction execution, or held/outbox relay encoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTaskRerun {
    pub command_id: Uuid,
    pub source_retention_class_id: i16,
    pub lineage: RerunLineage,
    pub send: PreparedTaskSend,
    pub operator_reason: String,
}

/// Result of pure rerun preparation against a loaded [`RerunSourceSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrepareTaskRerunOutcome {
    Ready(Box<PreparedTaskRerun>),
    Refused(TaskRerunRefusal),
}

/// Errors produced by 0.9.0 task rerun operations.
#[derive(Debug, thiserror::Error)]
pub enum TaskRerunError {
    #[error(
        "operator_reason of {actual_bytes} bytes must be 1..={OPERATOR_REASON_MAXIMUM} UTF-8 bytes"
    )]
    InvalidOperatorReason { actual_bytes: usize },
    #[error("rerun command_id {command_id} must be a valid client UUIDv7")]
    InvalidCommandId { command_id: Uuid },
    #[error(transparent)]
    Validation(#[from] SendValidationError),
    #[error(transparent)]
    Read(#[from] TaskReadError),
    #[error(transparent)]
    Send(#[from] crate::broker::enqueue_task::SendTaskError),
    #[error(transparent)]
    Outbox(#[from] crate::broker::outbox::OutboxError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error("commit reply for `{statement}` was lost; repeat with the same command_id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error("corrupt rerun command record: {reason}")]
    CorruptCommandRecord { reason: String },
}

/// Validates `operator_reason` (`1..=OPERATOR_REASON_MAXIMUM = 1,024` UTF-8 bytes).
pub fn validate_operator_reason(reason: &str) -> Result<(), TaskRerunError> {
    if reason.is_empty() || reason.len() > OPERATOR_REASON_MAXIMUM {
        return Err(TaskRerunError::InvalidOperatorReason {
            actual_bytes: reason.len(),
        });
    }
    Ok(())
}

/// The prepare settings of a task rerun with `codec`. The transaction of the
/// rerun checks the size of the input against the registered
/// `stored_value_limit`, so the prepare step refuses only a value that no
/// deployment can register.
pub(crate) fn rerun_send_config(codec: &dyn ValueCodec) -> PrepareSendConfig<'_> {
    PrepareSendConfig::default()
        .with_codec(codec)
        .with_stored_value_limit(STORED_VALUE_MAXIMUM)
}

/// Where the retention class of the new run of a task rerun comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RerunRetention {
    /// The class of the source.
    OfSource(i16),
    /// The class that the task of the source registers.
    OfTask,
}

/// The end of a run in `state`, `None` for a run that has not ended. Pure.
pub(crate) fn end_kind_of(state: &TaskRunLifecycleState) -> Option<RunEndKind> {
    match state {
        TaskRunLifecycleState::Live(_) => None,
        TaskRunLifecycleState::Ended(end) => Some(end.outcome),
    }
}

/// Where the class of a rerun of `source` comes from. `outcome` is the end of
/// the source, `None` while it has not ended. Pure.
///
/// A step run and a hook run are in the class of their workflow run. The new
/// run of a rerun has no workflow run, so it takes the class of its task. A
/// source that its state refuses keeps its class: the rerun writes no run.
pub(crate) fn rerun_retention(
    source: &TaskRunRecord,
    outcome: Option<RunEndKind>,
) -> RerunRetention {
    let of_source = RerunRetention::OfSource(source.retention_class_id);
    match (retention_family_of_task_run_id(source.task_run_id), outcome) {
        (
            Some(RetentionFamily::Workflow),
            Some(RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed),
        ) => RerunRetention::OfTask,
        (Some(RetentionFamily::Workflow), Some(RunEndKind::Completed) | None)
        | (Some(RetentionFamily::Task) | None, _) => of_source,
    }
}

/// What the key of a rerun's run limit depends on besides the limit's scope.
#[derive(Debug, Clone, Copy)]
struct RerunLimitFacts {
    /// The key that the source run holds (none when the source has no limit).
    source_key: Option<Uuid>,
    /// The request replaces the input of the source, so the field that keys
    /// an input-field limit may differ from the source's.
    input_overridden: bool,
}

/// The run limit binding of a task rerun, with its key:
/// - a whole-limit binding keeps its one key;
/// - an input-field binding keeps the key of the source run, unless the
///   request replaces the input, and then the key that the request carries;
/// - a per-creating-run binding counts the issuer of the rerun, which is no
///   run: the rerun of an app or an operator is created by no run.
///
/// Pure.
///
/// Errors: [`TaskRerunError::CorruptCommandRecord`] when the binding is
/// keyed by an input field and the source holds no key.
fn rerun_run_limit(
    declared: Option<&DeclaredRunLimitBinding>,
    facts: RerunLimitFacts,
) -> Result<Option<DeclaredRunLimitBinding>, TaskRerunError> {
    let Some(declared) = declared else {
        return Ok(None);
    };
    let limit = match (&declared.keying, facts.input_overridden, facts.source_key) {
        (RunLimitKeying::WholeLimit, _, _) | (RunLimitKeying::InputField { .. }, true, _) => {
            declared.clone()
        }
        (RunLimitKeying::InputField { .. }, false, Some(limit_key_digest)) => {
            DeclaredRunLimitBinding {
                limit_key_digest,
                ..declared.clone()
            }
        }
        (RunLimitKeying::InputField { .. }, false, None) => {
            return Err(TaskRerunError::CorruptCommandRecord {
                reason: format!(
                    "the source of a rerun holds no key of the input-field run limit `{}`",
                    declared.limit_name
                ),
            });
        }
        (RunLimitKeying::CreatingRun, _, _) => {
            DeclaredRunLimitBinding::creating_run(declared.limit_name.clone(), None)
        }
    };
    Ok(Some(limit))
}

/// Pure eligibility evaluation, input re-framing, and pre-codec rerun digest
/// derivation from a loaded [`RerunSourceSnapshot`].
pub fn prepare_task_rerun_from_source(
    request: &TaskRerunRequest,
    source: RerunSourceSnapshot,
    config: &PrepareSendConfig<'_>,
) -> Result<PrepareTaskRerunOutcome, TaskRerunError> {
    if !config.sends_and_starts_enabled {
        return Err(SendValidationError::SendsAndStartsTurnedOff.into());
    }
    validate_operator_reason(&request.operator_reason)?;

    let command_id = match request.command_id {
        Some(id) => {
            if !is_client_uuid7(id) {
                return Err(TaskRerunError::InvalidCommandId { command_id: id });
            }
            id
        }
        None => mint_task_id().map_err(SendValidationError::from)?,
    };

    let new_task_run_id = match request.new_task_run_id {
        Some(id) => {
            if !is_client_uuid7(id) {
                return Err(SendValidationError::InvalidTaskRunId { id }.into());
            }
            id
        }
        None => command_id,
    };

    let (run, end, decoded_input) = match source {
        RerunSourceSnapshot::Live {
            source_task_run_id,
            state_code,
        } => {
            return Ok(PrepareTaskRerunOutcome::Refused(
                TaskRerunRefusal::SourceNotEnded {
                    source_task_run_id,
                    state_code,
                },
            ));
        }
        RerunSourceSnapshot::Absent {
            source_task_run_id,
            reason,
        } => {
            return Ok(PrepareTaskRerunOutcome::Refused(
                TaskRerunRefusal::SourceAbsent {
                    source_task_run_id,
                    reason,
                },
            ));
        }
        RerunSourceSnapshot::Ended {
            run,
            end,
            decoded_input,
        } => (run, end, decoded_input),
    };

    if end.outcome == RunEndKind::Completed {
        return Ok(PrepareTaskRerunOutcome::Refused(
            TaskRerunRefusal::SourceCompleted {
                source_task_run_id: run.task_run_id,
            },
        ));
    }

    let plain_input = match &request.input_override {
        Some(bytes) => bytes.clone(),
        None => match decoded_input {
            Some(DecodedValue::Decoded(bytes)) => bytes,
            Some(DecodedValue::Erased(erased)) => {
                return Ok(PrepareTaskRerunOutcome::Refused(
                    TaskRerunRefusal::SourceInputErased {
                        source_task_run_id: run.task_run_id,
                        erased,
                    },
                ));
            }
            None => {
                return Err(TaskRerunError::CorruptCommandRecord {
                    reason: "missing decoded source input when input_override is None".to_owned(),
                });
            }
        },
    };

    let queue_override = request
        .queue_override
        .clone()
        .or_else(|| run.queue.name().map(str::to_owned));
    if let Some(queue) = &queue_override {
        if queue.is_empty() || queue.len() > QUEUE_NAME_MAX_BYTES {
            return Err(SendValidationError::InvalidQueueName {
                name: queue.clone(),
            }
            .into());
        }
    }

    let priority = request.priority.unwrap_or(run.priority);
    if !(1..=100).contains(&priority) {
        return Err(SendValidationError::PriorityOutOfRange { priority }.into());
    }

    let max_attempts = request.max_attempts.unwrap_or(run.max_attempts);
    if !(i16::try_from(MAX_ATTEMPTS_MIN).unwrap_or(1)
        ..=i16::try_from(MAX_ATTEMPTS_MAX).unwrap_or(i16::MAX))
        .contains(&max_attempts)
    {
        return Err(SendValidationError::MaxAttemptsOutOfRange { max_attempts }.into());
    }

    let declared_run_limit = rerun_run_limit(
        request.declared_run_limit.as_ref(),
        RerunLimitFacts {
            source_key: run.limit_key_digest,
            input_overridden: request.input_override.is_some(),
        },
    )?;

    if request.retention_class_id <= 0 {
        return Err(SendValidationError::InvalidRetentionClassId {
            retention_class_id: request.retention_class_id,
        }
        .into());
    }

    if let TaskSendDue::AfterDelay(delay) = request.due {
        if chrono::Duration::from_std(delay).is_err() {
            return Err(SendValidationError::DueTimeOverMaximum {
                delay_secs: delay.as_secs(),
            }
            .into());
        }
    }

    if let Some(deadline) = request.deadline {
        match deadline {
            TaskSendDeadline::AfterDue { duration, .. } => {
                if duration.is_zero() {
                    return Err(SendValidationError::DeadlineNotAfterDueTime.into());
                }
            }
            TaskSendDeadline::At { instant, .. } => {
                if let TaskSendDue::At(due_at) = request.due {
                    if instant <= due_at {
                        return Err(SendValidationError::DeadlineNotAfterDueTime.into());
                    }
                }
            }
        }
    }

    // Trace comes ONLY from the caller's rerun span, never from source.
    if let Some(trace) = &request.trace {
        if trace.trace_carrier.len() > TRACE_CARRIER_MAXIMUM {
            return Err(SendValidationError::TraceCarrierTooLarge {
                actual_bytes: trace.trace_carrier.len(),
                limit_bytes: TRACE_CARRIER_MAXIMUM,
            }
            .into());
        }
    }

    let sent_at = request
        .sent_at
        .or_else(|| uuid7_birth_at(new_task_run_id))
        .unwrap_or_else(Utc::now);

    let lineage = RerunLineage {
        rerun_of_task_run_id: run.task_run_id,
        rerun_root_task_run_id: run.chain_root_id(),
    };

    // Build an ephemeral TaskSendItem only to derive the exact canonical options fingerprint.
    let fp_item = TaskSendItem {
        task_run_id: Some(new_task_run_id),
        task_name: run.task_name.clone(),
        queue_override: request.queue_override.clone(),
        priority,
        priority_source: OptionSource::of(request.priority.is_some()),
        max_attempts,
        retention_class_id: request.retention_class_id,
        retention_source: OptionSource::Definition,
        plain_input: Vec::new(),
        due: request.due,
        deadline: request.deadline,
        once: request.once.clone(),
        declared_run_limit: declared_run_limit.clone(),
        trace: None,
        sent_at: Some(sent_at),
    };
    let options_fp = encode_send_options_fingerprint(&fp_item);
    let request_digest = task_rerun_request_digest(
        &run.task_name,
        &plain_input,
        &options_fp,
        lineage.rerun_of_task_run_id,
        lineage.rerun_root_task_run_id,
    );

    // Every value of a rerun is encoded under the first task run of its chain: the
    // root of the rerun tree (the erasure of the chain destroys that one key).
    let codec_root = value_tree_root(None, Some(lineage.rerun_root_task_run_id), new_task_run_id);

    // Optional Once(key, keep) / Once.forever(key): digest plain key, then encode key_text.
    let once = match &request.once {
        None => None,
        Some(once) => {
            let plain_len = once.key.len();
            if plain_len == 0 || plain_len > KEY_TEXT_PLAIN_MAXIMUM {
                return Err(SendValidationError::InvalidKey {
                    actual_bytes: plain_len,
                }
                .into());
            }
            let keep = KeyKeepWindow::from_send_once(once).map_err(|err| match err {
                KeyKeepWindowError::MicrosOverflow
                | KeyKeepWindowError::NotWholeMicroseconds { .. } => {
                    SendValidationError::KeyWindowOutOfRange {
                        keep_micros: once.keep_micros.unwrap_or(u64::MAX),
                    }
                }
            })?;
            let key_digest = task_key_digest(&run.task_name, &once.key);
            let key_ctx = CodecContext::new(CodecRole::KeyText, codec_root);
            let encoded_key_text = encode_stored_bytes(
                config.codec,
                once.key.as_bytes(),
                &key_ctx,
                Some(KEY_TEXT_STORED_MAXIMUM),
            )
            .map_err(|err| match err {
                ValueCodecError::KeyTextTooLong { actual, .. }
                | ValueCodecError::StoredSizeExceeded { actual, .. } => {
                    SendValidationError::InvalidKey {
                        actual_bytes: actual,
                    }
                }
                other @ (ValueCodecError::RecordedValueTooLarge { .. }
                | ValueCodecError::CodecPanicked { .. }
                | ValueCodecError::CodecMissingForEncodedValue { .. }
                | ValueCodecError::MalformedHeader { .. }
                | ValueCodecError::Erased(_)) => SendValidationError::ValueCodecRefused {
                    item_index: 0,
                    source: other,
                },
            })?;
            Some(PreparedOnceKey {
                key_digest,
                encoded_key_text,
                keep_micros: keep.micros_as_i64(),
            })
        }
    };

    // Re-encode plain input under the codec root of the rerun tree.
    let effective_limit = config.stored_value_limit.min(STORED_VALUE_MAXIMUM);
    let input_ctx = CodecContext::new(CodecRole::Input, codec_root);
    let encoded_input = encode_stored_bytes(
        config.codec,
        &plain_input,
        &input_ctx,
        Some(effective_limit),
    )
    .map_err(|err| match err {
        ValueCodecError::StoredSizeExceeded { actual, limit, .. } => {
            SendValidationError::ValueOverRegisteredLimit {
                item_index: 0,
                actual_bytes: actual,
                limit_bytes: limit,
            }
        }
        other @ (ValueCodecError::KeyTextTooLong { .. }
        | ValueCodecError::RecordedValueTooLarge { .. }
        | ValueCodecError::CodecPanicked { .. }
        | ValueCodecError::CodecMissingForEncodedValue { .. }
        | ValueCodecError::MalformedHeader { .. }
        | ValueCodecError::Erased(_)) => SendValidationError::ValueCodecRefused {
            item_index: 0,
            source: other,
        },
    })?;

    let send = PreparedTaskSend {
        task_run_id: new_task_run_id,
        task_name: run.task_name,
        queue_override,
        priority,
        max_attempts,
        retention_class_id: request.retention_class_id,
        request_digest,
        encoded_input,
        sent_at,
        due: request.due,
        deadline: request.deadline,
        once,
        declared_run_limit,
        trace: request.trace.clone(),
    };

    Ok(PrepareTaskRerunOutcome::Ready(Box::new(
        PreparedTaskRerun {
            command_id,
            source_retention_class_id: run.retention_class_id,
            lineage,
            send,
            operator_reason: request.operator_reason.clone(),
        },
    )))
}

#[cfg(test)]
mod tests;
