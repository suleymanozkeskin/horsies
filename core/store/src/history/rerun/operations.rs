//! Direct task rerun execution against PostgreSQL (`origin = 3`,
//! `perennial_operator_commands` `kind = 10`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, query_in, read_on, roll_back, StatementLog,
};
use crate::broker::enqueue_task::{
    apply_rerun_item_on_tx, CallLock, ReplayedRunEnd, RerunLineage, SendItemOutcome,
    SendLimitDisposition, SendMode, SendTaskError,
};
use crate::broker::error::BrokerError;
use crate::broker::history_reads::{
    read_task_run_detail_in, read_task_run_input_in, TaskReadError, TaskRunRead,
};
use crate::broker::outbox::HeldCallOrigin;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::repeat::{
    end_of_send, probe_operator_command_repeat, wait_and_probe_operator_command_repeat,
    EndOfRepeat, OperatorCommandLock, OperatorCommandRepeatProbe,
};
use crate::broker::run_limits::RunLimitError;
use crate::history::enqueue::PrepareSendConfig;
use crate::history::identity::uuid7::is_client_uuid7;
use crate::history::reads::{TaskReadOutcome, TaskRunLifecycleState, TaskRunRecord};
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, RefusalCause, Row,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::id_texts::{BinaryReader, TextFormKind};

use super::definition::read_rerun_definition_in;
use super::steps::{
    prepare_task_rerun_from_source, rerun_retention, validate_operator_reason,
    PrepareTaskRerunOutcome, PreparedTaskRerun, RerunRetention, RerunSourceSnapshot,
    TaskRerunError, TaskRerunRefusal, TaskRerunRequest,
};

/// `perennial_operator_commands.kind` for a direct task rerun (`10`).
pub const OPERATOR_COMMAND_TASK_RERUN: i16 = 10;

/// `perennial_operator_commands.answer` for a created/replayed rerun (`3`).
pub const OPERATOR_ANSWER_RUN_CREATED: i16 = 3;

const RERUN_OPERATOR_DETAIL_VERSION: u8 = 1;

/// The statement that the checkout of a source read names.
static READ_RERUN_SOURCE_CHECKOUT: TypedStatement =
    TypedStatement::new("rerun_read_source_checkout", "SELECT 1", &[]);

static INSERT_RERUN_OPERATOR_COMMAND: TypedStatement = TypedStatement::new(
    "rerun_insert_operator_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, \
         subject_number, issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) \
     VALUES ($1, $2, NULL, perennial.perennial_now(), NULL, NULL, 10::smallint, 3::smallint, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

/// The retention class of a registered task: none for a task with no queue.
static READ_CLASS_OF_TASK: TypedStatement = TypedStatement::new(
    "rerun_read_class_of_task",
    "SELECT retention_class_id FROM perennial.perennial_task_names WHERE name = $1",
    &[ParameterType::Text],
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
    /// Repeated `command_id` found an existing committed `perennial_operator_commands`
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

/// Reads the source of a rerun on a connection of `pool`: see [`read_rerun_source_in`].
///
/// The transaction is at `READ COMMITTED`, so an absent source is judged by the present
/// state of its id range. No single statement can read the source: the class names its
/// partitions. The reads stay right when another transaction commits between them,
/// because of their order:
///
/// 1. The row of the run. It is written once, and only retention removes it.
/// 2. The attempt queue. A run leaves it in the transaction that writes its end, so a run
///    that is not there any more shows its end to the next statement. A run that ends
///    after this look is answered as live, as it was at the look.
/// 3. The end. It is written once and never changes.
/// 4. The input, which is part of the row of the run. When retention removed the run
///    since the first read, the source is absent.
/// 5. What the task registers now. A newer registration is the right one.
pub(crate) async fn read_rerun_source_on_pool(
    pool: &CorePool,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
) -> Result<RerunSourceSnapshot, TaskRerunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_RERUN_SOURCE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let source = read_rerun_source_in(&mut tx, log, request, config, deadline).await;
    roll_back(tx, deadline).await?;
    source
}

/// Loads the source task run, its decoded stored input (when
/// `request.input_override` is `None`) and what its task registers now, in the
/// open transaction `tx`; the run and its input with leaf-named by-id reads. The
/// input is decoded under the context of the source's stored input (a scheduled
/// source under its schedule's synthetic root), with the root of
/// `request.source_codec_root_override` when the caller names one. Reads only,
/// and does not end `tx`.
///
/// Errors: a failed statement (`tx` is then aborted), a stored row outside its
/// contract, a value that the codec cannot read, and the refusals of
/// [`read_rerun_definition_in`] for a source that a rerun can be made of.
#[compiled_once]
pub async fn read_rerun_source_in(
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
        TaskRunLifecycleState::Ended(end) if end.outcome == RunEndKind::Completed => {
            return Ok(RerunSourceSnapshot::Completed {
                source_task_run_id: detail.run.task_run_id,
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

    let definition = read_rerun_definition_in(tx, log, &detail.run, request, deadline).await?;
    Ok(RerunSourceSnapshot::Ended {
        run: Box::new(detail.run),
        end,
        decoded_input,
        definition: Box::new(definition),
    })
}

/// The retention class of the new run of a rerun of `source`, which ended as
/// `outcome` (`None`: it has not ended): see [`rerun_retention`].
///
/// Errors: the refusals of a send of a task that is not registered or that has
/// no queue; a failed read.
pub async fn retention_class_of_rerun(
    pool: &CorePool,
    log: StatementLog,
    source: &TaskRunRecord,
    outcome: Option<RunEndKind>,
) -> Result<i16, TaskRerunError> {
    match rerun_retention(source, outcome) {
        RerunRetention::OfSource(class) => Ok(class),
        RerunRetention::OfTask => registered_class_of_task(pool, log, &source.task_name).await,
    }
}

/// As [`retention_class_of_rerun`], in the open transaction `tx`. Reads only,
/// and does not end `tx`.
///
/// Errors: as there. After a failed statement `tx` is aborted.
pub async fn retention_class_of_rerun_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    source: &TaskRunRecord,
    outcome: Option<RunEndKind>,
    deadline: WorkDeadline,
) -> Result<i16, TaskRerunError> {
    match rerun_retention(source, outcome) {
        RerunRetention::OfSource(class) => Ok(class),
        RerunRetention::OfTask => {
            let read = READ_CLASS_OF_TASK.bind().value(&source.task_name).finish();
            let rows = query_in(tx, log, &read, deadline)
                .await
                .map_err(BrokerError::from)?;
            class_of_registered_task(rows, &source.task_name)
        }
    }
}

async fn registered_class_of_task(
    pool: &CorePool,
    log: StatementLog,
    task_name: &str,
) -> Result<i16, TaskRerunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CLASS_OF_TASK, deadline).await?;
    let task_name = task_name.to_owned();
    let read = READ_CLASS_OF_TASK.bind().value(&task_name).finish();
    let rows = read_on(&mut conn, log, &read, deadline)
        .await
        .map_err(BrokerError::from)?;
    class_of_registered_task(rows, &task_name)
}

/// The class of the task `task_name` from the rows of [`READ_CLASS_OF_TASK`].
/// Pure.
fn class_of_registered_task(rows: Vec<Row>, task_name: &str) -> Result<i16, TaskRerunError> {
    let Some(row) = first_row(rows) else {
        return Err(TaskRerunError::Send(SendTaskError::TaskNotRegistered {
            item_index: 0,
            task_name: task_name.to_owned(),
        }));
    };
    let class: Option<i16> =
        column(&row, &READ_CLASS_OF_TASK, "retention_class_id").map_err(BrokerError::from)?;
    class.ok_or_else(|| {
        TaskRerunError::Send(SendTaskError::TaskNotQueued {
            item_index: 0,
            task_name: task_name.to_owned(),
        })
    })
}

/// Executes a direct task rerun (`origin = 3`) in a single synchronous
/// PostgreSQL transaction, recording `perennial_operator_commands` (`kind = 10`,
/// `answer = 3`) alongside the new `perennial_task_runs`, `perennial_feed_pending`,
/// and `perennial_attempt_queue` rows.
///
/// A marked repeat first looks for the recorded command of its first copy. A
/// first copy that still commits holds the call lock of `command_id` until its
/// commit ends: a refusal before the write, or at the write
/// ([`after_ended_rerun`]), waits for that lock and looks again, so both
/// answer `AlreadyApplied`.
pub async fn rerun_task(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
    mode: SendMode,
) -> Result<TaskRerunAnswer, TaskRerunError> {
    validate_operator_reason(&request.operator_reason)?;
    let repeat_command_id = match (mode, request.command_id) {
        (SendMode::Repeat, Some(command_id)) => {
            if let Some(answer) =
                recorded_rerun(pool, log, command_id, request.source_task_run_id).await?
            {
                return Ok(answer);
            }
            Some(command_id)
        }
        (SendMode::Repeat, None) | (SendMode::Fresh, _) => None,
    };

    let prepared = match prepare_rerun_on_pool(pool, log, request, config).await {
        Ok(PrepareTaskRerunOutcome::Ready(prepared)) => prepared,
        Ok(PrepareTaskRerunOutcome::Refused(refusal)) => {
            return after_pre_commit_refusal(
                pool,
                log,
                repeat_command_id,
                request.source_task_run_id,
                Ok(TaskRerunAnswer::Refused(refusal)),
            )
            .await;
        }
        Err(error) if is_final_pre_commit_error(&error) => {
            return after_pre_commit_refusal(
                pool,
                log,
                repeat_command_id,
                request.source_task_run_id,
                Err(error),
            )
            .await;
        }
        Err(error) => return Err(error),
    };
    match commit_rerun(pool, log, &prepared, mode).await {
        Ok(written) => {
            if let (true, Some(open_pools)) = (written.owes_notices, notice_pump) {
                NoticePump::poke(open_pools);
            }
            Ok(written.answer)
        }
        Err(ended) => after_ended_rerun(pool, log, &prepared, mode, ended).await,
    }
}

async fn prepare_rerun_on_pool(
    pool: &CorePool,
    log: StatementLog,
    request: &TaskRerunRequest,
    config: &PrepareSendConfig<'_>,
) -> Result<PrepareTaskRerunOutcome, TaskRerunError> {
    let source = read_rerun_source_on_pool(pool, log, request, config).await?;
    prepare_task_rerun_from_source(request, source, config)
}

/// Whether `error`, returned before `commit_rerun`, is a final refusal rather
/// than a fault of the database: a repeat must wait for any open first copy
/// before it answers with such a refusal. Pure.
fn is_final_pre_commit_error(error: &TaskRerunError) -> bool {
    match error {
        TaskRerunError::Send(send) => end_of_send(send) != EndOfRepeat::SaysNothing,
        TaskRerunError::Read(read) => match read {
            TaskReadError::Broker(_) => false,
            TaskReadError::Page(_)
            | TaskReadError::InvalidTaskName { .. }
            | TaskReadError::InvalidKey { .. }
            | TaskReadError::Codec(_)
            | TaskReadError::OutputChunk(_)
            | TaskReadError::PublishedValue(_) => true,
        },
        TaskRerunError::Validation(_) => true,
        TaskRerunError::InvalidOperatorReason { .. }
        | TaskRerunError::InvalidCommandId { .. }
        | TaskRerunError::Outbox(_)
        | TaskRerunError::Broker(_)
        | TaskRerunError::OutcomeUnknown { .. }
        | TaskRerunError::CorruptCommandRecord { .. } => false,
    }
}

/// When `repeat_command_id` is `Some`, waits for any open copy of that command
/// and probes its operator command row before returning `refusal`.
async fn after_pre_commit_refusal(
    pool: &CorePool,
    log: StatementLog,
    repeat_command_id: Option<Uuid>,
    source_task_run_id: Uuid,
    refusal: Result<TaskRerunAnswer, TaskRerunError>,
) -> Result<TaskRerunAnswer, TaskRerunError> {
    if let Some(command_id) = repeat_command_id {
        if let Some(answer) =
            recorded_rerun_after_wait(pool, log, command_id, source_task_run_id).await?
        {
            return Ok(answer);
        }
    }
    refusal
}

/// The answer of the recorded operator command `command_id` for a rerun of
/// `source_task_run_id`. `None`: no copy of the rerun is recorded.
///
/// Errors: a command of another kind or source, or a failed read.
async fn recorded_rerun(
    pool: &CorePool,
    log: StatementLog,
    command_id: Uuid,
    source_task_run_id: Uuid,
) -> Result<Option<TaskRerunAnswer>, TaskRerunError> {
    if !is_client_uuid7(command_id) {
        return Err(TaskRerunError::InvalidCommandId { command_id });
    }
    let probe = probe_operator_command_repeat(pool, log, command_id)
        .await
        .map_err(probe_failure)?;
    decode_probe_result(probe, source_task_run_id)
}

/// Waits until no copy of `command_id` holds its call lock, then reads the
/// recorded operator command for a rerun of `source_task_run_id`.
async fn recorded_rerun_after_wait(
    pool: &CorePool,
    log: StatementLog,
    command_id: Uuid,
    source_task_run_id: Uuid,
) -> Result<Option<TaskRerunAnswer>, TaskRerunError> {
    if !is_client_uuid7(command_id) {
        return Err(TaskRerunError::InvalidCommandId { command_id });
    }
    let probe =
        wait_and_probe_operator_command_repeat(pool, log, command_id, OperatorCommandLock::Call)
            .await
            .map_err(probe_failure)?;
    decode_probe_result(probe, source_task_run_id)
}

fn decode_probe_result(
    probe: OperatorCommandRepeatProbe,
    source_task_run_id: Uuid,
) -> Result<Option<TaskRerunAnswer>, TaskRerunError> {
    match probe {
        OperatorCommandRepeatProbe::NotCommitted => Ok(None),
        OperatorCommandRepeatProbe::AlreadyApplied {
            command_id,
            kind,
            subject_id,
            answer,
            answer_detail,
            ..
        } => decode_already_applied_rerun(
            command_id,
            source_task_run_id,
            kind,
            subject_id,
            answer,
            answer_detail.as_deref(),
        )
        .map(Some),
        OperatorCommandRepeatProbe::LostToRetention {
            command_id,
            deleted_below,
        } => Ok(Some(TaskRerunAnswer::Refused(
            TaskRerunRefusal::RequestRecordLostToRetention {
                command_id,
                deleted_below,
            },
        ))),
    }
}

/// The failure of the read of a recorded command. Pure.
fn probe_failure(error: RunLimitError) -> TaskRerunError {
    match error {
        RunLimitError::Broker(broker) => TaskRerunError::Broker(broker),
        other @ (RunLimitError::MaxOpenOutOfRange { .. }
        | RunLimitError::InvalidLimitName { .. }
        | RunLimitError::InvalidOperatorReason { .. }
        | RunLimitError::InvalidCommandId { .. }
        | RunLimitError::NotRegistered { .. }
        | RunLimitError::RequestRecordLostToRetention { .. }
        | RunLimitError::CommandIdReused { .. }
        | RunLimitError::OutcomeUnknown { .. }) => TaskRerunError::CorruptCommandRecord {
            reason: other.to_string(),
        },
    }
}

/// What the transaction of a rerun wrote.
#[derive(Debug)]
struct WrittenRerun {
    answer: TaskRerunAnswer,
    /// The commit owes a notice to a claim route.
    owes_notices: bool,
}

/// Why the transaction of a rerun wrote nothing, or lost its reply.
#[derive(Debug)]
enum EndedRerun {
    /// The send of the new run ended with this error.
    Send(SendTaskError),
    /// The operator command of the rerun is recorded already.
    CommandRecorded,
    /// The transaction failed in another way.
    Failed(Box<TaskRerunError>),
}

impl EndedRerun {
    fn failed(error: impl Into<TaskRerunError>) -> Self {
        Self::Failed(Box::new(error.into()))
    }
}

/// Writes the new run and the operator command of a rerun in the open
/// transaction `tx`. The caller owns the commit.
///
/// Errors: [`EndedRerun`]; the caller rolls back.
async fn write_rerun_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    prepared: &PreparedTaskRerun,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<WrittenRerun, EndedRerun> {
    let applied = apply_rerun_item_on_tx(
        tx,
        log,
        &prepared.send,
        HeldCallOrigin::Caller.rerun_send_lineage(prepared.lineage),
        mode,
        CallLock::Asked(prepared.command_id),
        deadline,
    )
    .await
    .map_err(EndedRerun::Send)?;
    let owes_notices = applied.owes_notices();
    let Some(outcome) = applied.answer.items.into_iter().next() else {
        return Err(EndedRerun::failed(TaskRerunError::CorruptCommandRecord {
            reason: "rerun apply returned zero outcomes".to_owned(),
        }));
    };
    let (recorded_run_id, replayed) = match &outcome {
        SendItemOutcome::Sent { task_run_id, .. } => (*task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (*task_run_id, true),
    };
    let detail_bytes = encode_rerun_operator_detail(
        recorded_run_id,
        prepared.lineage.rerun_root_task_run_id,
        replayed,
    );
    let insert = INSERT_RERUN_OPERATOR_COMMAND
        .bind()
        .value(&prepared.command_id)
        .value(&prepared.lineage.rerun_of_task_run_id)
        .value(&detail_bytes)
        .value(&prepared.operator_reason)
        .finish();
    match execute_in(tx, log, &insert, deadline).await {
        Ok(_one_row) => Ok(WrittenRerun {
            answer: task_rerun_answer(prepared.command_id, &prepared.lineage, &outcome),
            owes_notices,
        }),
        Err(failure) if is_unique_violation(&failure) => Err(EndedRerun::CommandRecorded),
        Err(failure) => Err(EndedRerun::failed(BrokerError::from(failure))),
    }
}

/// Runs the transaction of a rerun: [`write_rerun_in_tx`], then the commit.
async fn commit_rerun(
    pool: &CorePool,
    log: StatementLog,
    prepared: &PreparedTaskRerun,
    mode: SendMode,
) -> Result<WrittenRerun, EndedRerun> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &INSERT_RERUN_OPERATOR_COMMAND, deadline)
        .await
        .map_err(EndedRerun::failed)?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(|failure| EndedRerun::failed(BrokerError::from(failure)))?;
    let written = match write_rerun_in_tx(&mut tx, log, prepared, mode, deadline).await {
        Ok(written) => written,
        Err(ended) => {
            let _ = roll_back(tx, deadline).await;
            return Err(ended);
        }
    };
    match tx.commit(deadline).await {
        Ok(()) => Ok(written),
        Err(failure) => Err(match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => {
                EndedRerun::failed(TaskRerunError::OutcomeUnknown {
                    statement: failure.statement(),
                    source: failure,
                })
            }
            FailedTransactionOutcome::NotCommitted => {
                EndedRerun::failed(BrokerError::from(failure))
            }
        }),
    }
}

/// The answer of a rerun whose transaction ended with `ended`.
///
/// Another copy of the rerun that committed while the transaction waited for
/// it can be the cause: its run has the run id, the key or the place of the
/// run limit, and its command is recorded. So every copy that meets the run
/// id or the command, and every refused repeat, looks for the recorded
/// command, which answers the call.
async fn after_ended_rerun(
    pool: &CorePool,
    log: StatementLog,
    prepared: &PreparedTaskRerun,
    mode: SendMode,
    ended: EndedRerun,
) -> Result<TaskRerunAnswer, TaskRerunError> {
    let looks_for_a_copy = match (&ended, mode) {
        (EndedRerun::CommandRecorded, _)
        | (EndedRerun::Send(SendTaskError::TaskRunIdConflict { .. }), _) => true,
        (EndedRerun::Send(error), SendMode::Repeat) => {
            end_of_send(error) != EndOfRepeat::SaysNothing
        }
        (EndedRerun::Send(_), SendMode::Fresh) | (EndedRerun::Failed(_), _) => false,
    };
    if looks_for_a_copy {
        let source = prepared.lineage.rerun_of_task_run_id;
        if let Some(answer) =
            recorded_rerun_after_wait(pool, log, prepared.command_id, source).await?
        {
            return Ok(answer);
        }
    }
    match ended {
        EndedRerun::Send(error) => map_rerun_send_error(error),
        EndedRerun::CommandRecorded => Err(TaskRerunError::CorruptCommandRecord {
            reason: format!("operator command_id {} already exists", prepared.command_id),
        }),
        EndedRerun::Failed(error) => Err(*error),
    }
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
        | SendTaskError::DeadlineOverMaximum { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::QueueNotServedForTaskMode { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }
        | SendTaskError::OutcomeUnknown { .. }
        | SendTaskError::Broker(_)) => Err(TaskRerunError::Send(other)),
    }
}

pub fn encode_rerun_operator_detail(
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
    let mut reader = BinaryReader::new(bytes, TextFormKind::HeldCall);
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
    use perennial_core_model::catalog::RunEndKind;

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
