//! Direct 0.9.0 task rerun execution against PostgreSQL (`origin = 3`,
//! `horsies_operator_commands` `kind = 10`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, execute_in, roll_back, StatementLog};
use crate::broker::enqueue_task::{
    apply_rerun_item_on_tx, ReplayedRunEnd, RerunLineage, SendItemOutcome, SendLimitDisposition,
    SendMode, SendTaskError,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{read_task_run_detail_in, read_task_run_input_in, TaskRunRead};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::repeat::{
    probe_operator_command_repeat, BinaryReader, OperatorCommandRepeatProbe, TextFormKind,
};
use crate::core::history::enqueue::PrepareSendConfig;
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::core::history::reads::{TaskReadOutcome, TaskRunLifecycleState};
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, RefusalCause,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};

use super::steps::{
    prepare_task_rerun_from_source, validate_operator_reason, PrepareTaskRerunOutcome,
    RerunSourceSnapshot, TaskRerunError, TaskRerunRefusal, TaskRerunRequest,
};

/// `horsies_operator_commands.kind` for a direct task rerun (`10`).
pub const OPERATOR_COMMAND_TASK_RERUN: i16 = 10;

/// `horsies_operator_commands.answer` for a created/replayed rerun (`3`).
pub const OPERATOR_ANSWER_RUN_CREATED: i16 = 3;

const RERUN_OPERATOR_DETAIL_VERSION: u8 = 1;

/// The statement that the checkout of a source read names.
static READ_RERUN_SOURCE_CHECKOUT: TypedStatement =
    TypedStatement::new("rerun_read_source_checkout", "SELECT 1", &[]);

static INSERT_RERUN_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "rerun_insert_operator_command",
    "INSERT INTO horsies.horsies_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, \
         subject_number, issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) \
     VALUES ($1, $2, NULL, horsies.horsies_now(), NULL, NULL, 10::smallint, 3::smallint, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

/// Outcome returned by [`rerun_task`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRerunAnswer {
    /// New rerun task run (`origin = 3`) committed.
    Enqueued {
        command_id: Uuid,
        new_task_run_id: Uuid,
        source_task_run_id: Uuid,
        rerun_root_task_run_id: Uuid,
        due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
        route_id: i32,
        limit: SendLimitDisposition,
    },
    /// Keyed rerun matched an existing open or kept task run with the same
    /// rerun `request_digest`.
    KeyReplayed {
        command_id: Uuid,
        existing_task_run_id: Uuid,
        source_task_run_id: Uuid,
        rerun_root_task_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// Repeated `command_id` found an existing committed `horsies_operator_commands`
    /// row (`kind = 10`).
    AlreadyApplied {
        command_id: Uuid,
        new_task_run_id: Uuid,
        source_task_run_id: Uuid,
        rerun_root_task_run_id: Uuid,
        replayed: bool,
    },
    /// Domain refusal (no new task run and no operator command row written).
    Refused(TaskRerunRefusal),
}

/// Reads the source of a rerun on a connection of `pool`, in one snapshot: see
/// [`read_rerun_source_in`].
pub(crate) async fn read_rerun_source_on_pool(
    pool: &CorePool,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
) -> Result<RerunSourceSnapshot, TaskRerunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_RERUN_SOURCE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let source = read_rerun_source_in(&mut tx, log, request, config, deadline).await;
    roll_back(tx, deadline).await?;
    source
}

/// Loads the source task run and (when `request.input_override` is `None`) its
/// decoded stored input in the open transaction `tx`, using leaf-named by-id
/// reads. The input is decoded under the context of the source's stored input
/// (a scheduled source under its schedule's synthetic root), with the root of
/// `request.source_codec_root_override` when the caller names one. Reads only,
/// and does not end `tx`.
///
/// Errors: a failed statement (`tx` is then aborted), a stored row outside its
/// contract, a value that the codec cannot read.
pub(crate) async fn read_rerun_source_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    deadline: WorkDeadline,
) -> Result<RerunSourceSnapshot, TaskRerunError> {
    let read = TaskRunRead {
        task_run_id: request.source_task_run_id,
        known_retention_class_id: request.source_retention_class_id,
        codec: config.codec,
        codec_root_override: request.source_codec_root_override,
    };
    let detail = match read_task_run_detail_in(tx, log, read, deadline).await? {
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => {
            return Ok(RerunSourceSnapshot::Absent {
                source_task_run_id: task_run_id,
                reason,
            });
        }
        TaskReadOutcome::Found(detail) => detail,
    };

    let end = match detail.state {
        TaskRunLifecycleState::Live(live) => {
            return Ok(RerunSourceSnapshot::Live {
                source_task_run_id: detail.run.task_run_id,
                state_code: live.state_code,
            });
        }
        TaskRunLifecycleState::Ended(end) => end,
    };

    let decoded_input = if request.input_override.is_some() {
        None
    } else {
        let in_its_class = TaskRunRead {
            known_retention_class_id: Some(detail.run.retention_class_id),
            ..read
        };
        match read_task_run_input_in(tx, log, in_its_class, deadline).await? {
            TaskReadOutcome::Found(read) => Some(read.input),
            TaskReadOutcome::Absent {
                task_run_id,
                reason,
            } => {
                return Ok(RerunSourceSnapshot::Absent {
                    source_task_run_id: task_run_id,
                    reason,
                });
            }
        }
    };

    Ok(RerunSourceSnapshot::Ended {
        run: Box::new(detail.run),
        end,
        decoded_input,
    })
}

/// Executes a direct task rerun (`origin = 3`) in a single synchronous
/// PostgreSQL transaction, recording `horsies_operator_commands` (`kind = 10`,
/// `answer = 3`) alongside the new `horsies_task_runs`, `horsies_feed_pending`,
/// and `horsies_attempt_queue` rows.
pub(crate) async fn rerun_task(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    mode: SendMode,
) -> Result<TaskRerunAnswer, TaskRerunError> {
    validate_operator_reason(&request.operator_reason)?;

    // On marked repeat, probe horsies_operator_commands + horsies_sweep_marks (record_kind = 2) first.
    if mode == SendMode::Repeat {
        if let Some(command_id) = request.command_id {
            if !is_client_uuid7(command_id) {
                return Err(TaskRerunError::InvalidCommandId { command_id });
            }
            match probe_operator_command_repeat(pool, log, command_id)
                .await
                .map_err(|err| {
                    match err {
                        crate::broker::run_limits::RunLimitError::Broker(b) => {
                            TaskRerunError::Broker(b)
                        }
                        other @ (crate::broker::run_limits::RunLimitError::MaxOpenOutOfRange {
                            ..
                        }
                        | crate::broker::run_limits::RunLimitError::InvalidLimitName { .. }
                        | crate::broker::run_limits::RunLimitError::InvalidOperatorReason {
                            ..
                        }
                        | crate::broker::run_limits::RunLimitError::InvalidCommandId { .. }
                        | crate::broker::run_limits::RunLimitError::NotRegistered { .. }
                        | crate::broker::run_limits::RunLimitError::RequestRecordLostToRetention {
                            ..
                        }
                        | crate::broker::run_limits::RunLimitError::CommandIdReused { .. }
                        | crate::broker::run_limits::RunLimitError::OutcomeUnknown { .. }) => {
                            TaskRerunError::CorruptCommandRecord {
                                reason: other.to_string(),
                            }
                        }
                    }
                })? {
                OperatorCommandRepeatProbe::AlreadyApplied {
                    command_id,
                    kind,
                    subject_id,
                    answer,
                    answer_detail,
                    ..
                } => {
                    return decode_already_applied_rerun(
                        command_id,
                        request.source_task_run_id,
                        kind,
                        subject_id,
                        answer,
                        answer_detail.as_deref(),
                    );
                }
                OperatorCommandRepeatProbe::LostToRetention {
                    command_id,
                    deleted_below,
                } => {
                    return Ok(TaskRerunAnswer::Refused(
                        TaskRerunRefusal::RequestRecordLostToRetention {
                            command_id,
                            deleted_below,
                        },
                    ));
                }
                OperatorCommandRepeatProbe::NotCommitted => {}
            }
        }
    }

    let source = read_rerun_source_on_pool(pool, log, request, config).await?;
    let prepared = match prepare_task_rerun_from_source(request, source, config)? {
        PrepareTaskRerunOutcome::Ready(prepared) => prepared,
        PrepareTaskRerunOutcome::Refused(refusal) => return Ok(TaskRerunAnswer::Refused(refusal)),
    };

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &INSERT_RERUN_OPERATOR_COMMAND, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let applied = match apply_rerun_item_on_tx(
        &mut tx,
        log,
        &prepared.send,
        prepared.lineage,
        crate::broker::outbox::HeldCallOrigin::Caller,
        mode,
        deadline,
    )
    .await
    {
        Ok(applied) => applied,
        Err(send_err) => {
            let _ = roll_back(tx, deadline).await;
            return map_rerun_send_error(send_err);
        }
    };

    let Some(first_outcome) = applied.answer.items.into_iter().next() else {
        let _ = roll_back(tx, deadline).await;
        return Err(TaskRerunError::CorruptCommandRecord {
            reason: "rerun apply returned zero outcomes".to_owned(),
        });
    };

    let (recorded_run_id, replayed) = match &first_outcome {
        SendItemOutcome::Sent { task_run_id, .. } => (*task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (*task_run_id, true),
    };
    let detail_bytes = encode_rerun_operator_detail(
        recorded_run_id,
        prepared.lineage.rerun_root_task_run_id,
        replayed,
    );

    if let Err(failure) = execute_in(
        &mut tx,
        log,
        &INSERT_RERUN_OPERATOR_COMMAND
            .bind()
            .value(&prepared.command_id)
            .value(&prepared.lineage.rerun_of_task_run_id)
            .value(&detail_bytes)
            .value(&prepared.operator_reason)
            .finish(),
        deadline,
    )
    .await
    {
        let _ = roll_back(tx, deadline).await;
        if is_unique_violation(&failure) {
            return Err(TaskRerunError::CorruptCommandRecord {
                reason: format!("operator command_id {} already exists", prepared.command_id),
            });
        }
        return Err(BrokerError::from(failure).into());
    }

    match tx.commit(deadline).await {
        Ok(()) => {}
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => {
                return Err(TaskRerunError::OutcomeUnknown {
                    statement: failure.statement(),
                    source: failure,
                });
            }
            FailedTransactionOutcome::NotCommitted => return Err(BrokerError::from(failure).into()),
        },
    }

    if !applied.notice_routes.is_empty() || applied.state7_drained > 0 {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    Ok(task_rerun_answer(
        prepared.command_id,
        &prepared.lineage,
        &first_outcome,
    ))
}

/// The answer of a committed task rerun for the outcome of its item. Pure.
fn task_rerun_answer(
    command_id: Uuid,
    lineage: &RerunLineage,
    outcome: &SendItemOutcome,
) -> TaskRerunAnswer {
    match *outcome {
        SendItemOutcome::Sent {
            task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        } => TaskRerunAnswer::Enqueued {
            command_id,
            new_task_run_id: task_run_id,
            source_task_run_id: lineage.rerun_of_task_run_id,
            rerun_root_task_run_id: lineage.rerun_root_task_run_id,
            due_at,
            deadline,
            route_id,
            limit,
        },
        SendItemOutcome::Replayed {
            task_run_id,
            end_kind,
            kept_until,
        } => TaskRerunAnswer::KeyReplayed {
            command_id,
            existing_task_run_id: task_run_id,
            source_task_run_id: lineage.rerun_of_task_run_id,
            rerun_root_task_run_id: lineage.rerun_root_task_run_id,
            end_kind,
            kept_until,
        },
    }
}

fn map_rerun_send_error(err: SendTaskError) -> Result<TaskRerunAnswer, TaskRerunError> {
    match err {
        SendTaskError::KeyConflict {
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
            ..
        } => Ok(TaskRerunAnswer::Refused(TaskRerunRefusal::KeyConflict {
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
        })),
        SendTaskError::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
            ..
        } => Ok(TaskRerunAnswer::Refused(TaskRerunRefusal::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        })),
        SendTaskError::IdRangeNotOpen {
            retention_class_id,
            range_id,
            ..
        } => Ok(TaskRerunAnswer::Refused(TaskRerunRefusal::IdRangeClosed {
            retention_class_id,
            range_id,
        })),
        SendTaskError::TaskRunIdConflict { task_run_id } => Ok(TaskRerunAnswer::Refused(
            TaskRerunRefusal::TaskRunIdConflict { task_run_id },
        )),
        other @ (SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ValueOverRegisteredLimit { .. }
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::QueueNotServedForTaskMode { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OutcomeUnknown { .. }
        | SendTaskError::Broker(_)) => Err(TaskRerunError::Send(other)),
    }
}

pub(crate) fn encode_rerun_operator_detail(
    new_task_run_id: Uuid,
    rerun_root_task_run_id: Uuid,
    replayed: bool,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(34);
    buf.push(RERUN_OPERATOR_DETAIL_VERSION);
    buf.extend_from_slice(new_task_run_id.as_bytes());
    buf.extend_from_slice(rerun_root_task_run_id.as_bytes());
    buf.push(u8::from(replayed));
    buf
}

fn decode_already_applied_rerun(
    command_id: Uuid,
    expected_source_id: Uuid,
    kind: i16,
    subject_id: Option<Uuid>,
    answer: i16,
    detail: Option<&[u8]>,
) -> Result<TaskRerunAnswer, TaskRerunError> {
    if kind != OPERATOR_COMMAND_TASK_RERUN || answer != OPERATOR_ANSWER_RUN_CREATED {
        return Err(TaskRerunError::CorruptCommandRecord {
            reason: format!(
                "operator command {command_id} has kind={kind} answer={answer}, expected kind=10 answer=3"
            ),
        });
    }
    if subject_id != Some(expected_source_id) {
        return Err(TaskRerunError::CorruptCommandRecord {
            reason: format!(
                "operator command {command_id} has subject_id={subject_id:?}, expected {expected_source_id}"
            ),
        });
    }
    let bytes = detail.ok_or_else(|| TaskRerunError::CorruptCommandRecord {
        reason: format!("operator command {command_id} missing answer_detail"),
    })?;
    let mut reader = BinaryReader::new(bytes, TextFormKind::DeferredCall);
    let version = reader
        .read_u8()
        .map_err(|_| TaskRerunError::CorruptCommandRecord {
            reason: "truncated rerun operator detail version".to_owned(),
        })?;
    if version != RERUN_OPERATOR_DETAIL_VERSION {
        return Err(TaskRerunError::CorruptCommandRecord {
            reason: format!("unsupported rerun operator detail version {version}"),
        });
    }
    let new_task_run_id = reader
        .read_uuid()
        .map_err(|_| TaskRerunError::CorruptCommandRecord {
            reason: "truncated new_task_run_id in rerun operator detail".to_owned(),
        })?;
    let rerun_root_task_run_id =
        reader
            .read_uuid()
            .map_err(|_| TaskRerunError::CorruptCommandRecord {
                reason: "truncated rerun_root_task_run_id in rerun operator detail".to_owned(),
            })?;
    let replayed = match reader
        .read_u8()
        .map_err(|_| TaskRerunError::CorruptCommandRecord {
            reason: "truncated replayed flag in rerun operator detail".to_owned(),
        })? {
        0 => false,
        1 => true,
        other => {
            return Err(TaskRerunError::CorruptCommandRecord {
                reason: format!("invalid replayed flag {other} in rerun operator detail"),
            });
        }
    };
    reader
        .finish()
        .map_err(|_| TaskRerunError::CorruptCommandRecord {
            reason: "trailing bytes in rerun operator detail".to_owned(),
        })?;

    Ok(TaskRerunAnswer::AlreadyApplied {
        command_id,
        new_task_run_id,
        source_task_run_id: expected_source_id,
        rerun_root_task_run_id,
        replayed,
    })
}

fn is_unique_violation(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "23505"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::RunEndKind;

    fn lineage() -> RerunLineage {
        RerunLineage {
            rerun_of_task_run_id: Uuid::from_u128(2),
            rerun_root_task_run_id: Uuid::from_u128(3),
        }
    }

    #[test]
    fn a_keyed_task_rerun_that_replayed_a_run_answers_the_closed_end_kind_of_that_run() {
        let mut ends = vec![ReplayedRunEnd::NotEnded];
        ends.extend(RunEndKind::ALL.map(ReplayedRunEnd::Ended));
        for end_kind in ends {
            let answer = task_rerun_answer(
                Uuid::from_u128(1),
                &lineage(),
                &SendItemOutcome::Replayed {
                    task_run_id: Uuid::from_u128(9),
                    end_kind,
                    kept_until: None,
                },
            );
            assert_eq!(
                answer,
                TaskRerunAnswer::KeyReplayed {
                    command_id: Uuid::from_u128(1),
                    existing_task_run_id: Uuid::from_u128(9),
                    source_task_run_id: Uuid::from_u128(2),
                    rerun_root_task_run_id: Uuid::from_u128(3),
                    end_kind,
                    kept_until: None,
                }
            );
        }
    }
}
