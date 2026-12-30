//! Recorded calls of a durable function to other runs: a send (step kind 18),
//! a start (kind 19), a signal (kind 16), signal or start (kind 12), a read of
//! another run (kind 11), the commands to another workflow run (kind 7: the end
//! request, pause, resume, unblock, fail and cancel), and the reply to a
//! received signal (kind 10).
//!
//! Each call records one step, written ended, in the frontier transaction that
//! writes its effect: completed with its answer, or failed with its recorded
//! refusal. The record and its effect commit together, synchronously (another
//! caller can read and act on the effect), so a replay reads the record and
//! never calls again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::context_database::ContextTransaction;
use crate::durable::invalid_call::{reply_value_not_encoded, InvalidDurableCall};
use std::cmp::Ordering;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::durable::frontier::DurableContext;
use crate::durable::observed_definitions::{watched_workflow_in, WatchedWorkflow};
use crate::durable::replay::{
    compute_durable_input_digest, RecordedStepOutcomeRow, RecordedStepRow, ReplayDecision,
};
use crate::durable::waits::ReceivedSignal;
use crate::durable::{lookup_engine_error_code_id_in, DurableBodyError, DurableReplayOp};
use crate::host::call_name::ContextCallName;
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::{
    IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::CodeEnum;
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot,
    CODEC_HEADER_PLAIN,
};
use perennial_core_model::refusal::RefusalCode;
use perennial_core_operations::operations::sends::signals::SignalWorkflowError;
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    first_row, query_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::process_listener::RUN_REPLY_CHANNEL;
use perennial_core_store::broker::workflow_reads::{
    locate_workflow_run_in, WorkflowAbsenceReason, WorkflowReadOutcome, WorkflowRunLocation,
};
use perennial_core_store::history::identity::uuid7::{mint_engine_v8_id, uuid7_birth_at};
use perennial_core_store::history::reads::TaskAbsenceReason;
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_step_error_envelope,
};
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::expected_run::{
    DefinitionFit, ExpectedWorkflowRun, RefDefinition,
};
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::quarantine::{
    CodePlace, QuarantineDetail, StepCallKind, UnreadableRecord,
};
use perennial_core_store::workflow_engine::signals::target_run::{
    arm_run_wake_in_tx, read_target_run_facts_in, workflow_run_leaves_in, RunRowLock,
};
use perennial_core_store::workflow_engine::signals::{
    apply_signal_locked_in_tx, check_end_request_arguments, classify_found_signal, prepare_signal,
    request_end_locked_in_tx, EndRequestAnswer, EndRequestCommand, EndRequestError,
    EndRequestOutcome, EndRequestRefusal, RunLockMode, SentSignalRef, SignalApplyOutcome,
    SignalArguments, SignalRefusal, SignalSendAnswer, SignalSendError, SignalSendRequest,
    SignalSender,
};
use perennial_core_store::workflow_engine::stored_run::{
    DurableStepKind, DurableStepMetadata, DurableStepState,
};

mod command;
mod read;
mod send_start;
mod signal_or_start;

use send_start::{deployment_cause_end, deployment_code_of};

pub use command::{RecordedTaskRunCancel, RecordedWorkflowCommand};
pub use read::{
    RecordedRead, RecordedReadRefusal, RecordedReadTarget, RecordedReadTargetRequest,
    RecordedReadWhat,
};
pub use send_start::{
    KeptUntil, RecordedLimit, RecordedRunRefusal, RecordedSend, RecordedStart, ReplayedRunState,
};
pub use signal_or_start::{
    DurableSignalOrStartRequest, RecordedSignalOrStart, RecordedSignalOrStartRefusal,
    RecordedStartWithSignalRefusal,
};

const DOMAIN_RECORDED_COMMAND_ID: &[u8] = b"perennial:0.9:recorded_command_id";

static RECORDED_CALL_CHECKOUT: TypedStatement =
    TypedStatement::new("durable_recorded_call_checkout", "SELECT 1", &[]);

/// A workflow run target whose retention class may be known or not yet located.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowRunTarget {
    Known(WorkflowRunLocation),
    /// Id-only reference; located inside the transaction after checking replay.
    NotKnown(Uuid),
}

impl WorkflowRunTarget {
    pub const fn workflow_run_id(self) -> Uuid {
        match self {
            Self::Known(loc) => loc.workflow_run_id,
            Self::NotKnown(id) => id,
        }
    }
}

impl From<WorkflowRunLocation> for WorkflowRunTarget {
    fn from(loc: WorkflowRunLocation) -> Self {
        Self::Known(loc)
    }
}

/// A task run target whose retention class may be known or not yet located.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskRunTarget {
    Known(TaskRunLocation),
    /// Id-only reference; located inside the transaction after checking replay.
    NotKnown(Uuid),
}

impl TaskRunTarget {
    pub const fn task_run_id(self) -> Uuid {
        match self {
            Self::Known(loc) => loc.task_run_id,
            Self::NotKnown(id) => id,
        }
    }
}

impl From<TaskRunLocation> for TaskRunTarget {
    fn from(loc: TaskRunLocation) -> Self {
        Self::Known(loc)
    }
}

/// The workflow run that the ref of a command names: its place and what the
/// ref says of its definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunOfRef {
    pub run: WorkflowRunTarget,
    pub expected: ExpectedWorkflowRun,
}

impl From<WorkflowRunLocation> for WorkflowRunOfRef {
    /// A command that names its run by the place only.
    fn from(at: WorkflowRunLocation) -> Self {
        Self {
            run: at.into(),
            expected: ExpectedWorkflowRun::any(),
        }
    }
}

/// The task run that the ref of a cancel names: its place and what the ref says
/// of its definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunOfRef {
    pub run: TaskRunTarget,
    pub expected: RefDefinition,
}

impl From<TaskRunLocation> for TaskRunOfRef {
    /// A cancel that names its run by the place only.
    fn from(at: TaskRunLocation) -> Self {
        TaskRunTarget::from(at).into()
    }
}

impl From<TaskRunTarget> for TaskRunOfRef {
    /// A cancel that names its run by the place only.
    fn from(run: TaskRunTarget) -> Self {
        Self {
            run,
            expected: RefDefinition::NotKnown,
        }
    }
}

/// Result of locating a workflow run target inside an open transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocatedWorkflowTarget {
    Located(WorkflowRunLocation),
    NotFoundAnywhere(WorkflowAbsenceReason),
}

/// Result of locating a task run target inside an open transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocatedTaskTarget {
    Located(TaskRunLocation),
    NotFoundAnywhere(TaskAbsenceReason),
}

pub(crate) async fn locate_workflow_target_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    target: WorkflowRunTarget,
    deadline: WorkDeadline,
) -> Result<LocatedWorkflowTarget, DurableBodyError> {
    match target {
        WorkflowRunTarget::Known(loc) => Ok(LocatedWorkflowTarget::Located(loc)),
        WorkflowRunTarget::NotKnown(id) => match locate_workflow_run_in(tx, log, id, deadline)
            .await
            .map_err(|err| DurableBodyError::Broker(err.into_broker()))?
        {
            WorkflowReadOutcome::Found(loc) => Ok(LocatedWorkflowTarget::Located(loc)),
            WorkflowReadOutcome::Absent(reason) => {
                Ok(LocatedWorkflowTarget::NotFoundAnywhere(reason))
            }
        },
    }
}

pub(crate) async fn locate_task_target_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    target: TaskRunTarget,
    deadline: WorkDeadline,
) -> Result<LocatedTaskTarget, DurableBodyError> {
    match target {
        TaskRunTarget::Known(loc) => Ok(LocatedTaskTarget::Located(loc)),
        TaskRunTarget::NotKnown(id) => {
            match perennial_core_store::broker::history_reads::locate_task_run_in(
                tx, log, id, deadline,
            )
            .await?
            {
                perennial_core_store::broker::history_reads::TaskLocateOutcome::Found(loc) => {
                    Ok(LocatedTaskTarget::Located(loc))
                }
                perennial_core_store::broker::history_reads::TaskLocateOutcome::Absent(reason) => {
                    Ok(LocatedTaskTarget::NotFoundAnywhere(reason))
                }
            }
        }
    }
}

/// A signal send request whose target retention class may be `not_known`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalTargetRequest {
    pub target: WorkflowRunTarget,
    pub expected: ExpectedWorkflowRun,
    pub signal_name: String,
    pub payload: Vec<u8>,
    pub match_key: perennial_core_store::workflow_engine::signals::SignalMatchKey,
    pub dedup: perennial_core_store::workflow_engine::signals::SignalDedup,
    pub request_id: Uuid,
}

impl From<SignalSendRequest> for SignalTargetRequest {
    fn from(request: SignalSendRequest) -> Self {
        Self {
            target: WorkflowRunTarget::Known(request.target),
            expected: request.expected,
            signal_name: request.signal_name,
            payload: request.payload,
            match_key: request.match_key,
            dedup: request.dedup,
            request_id: request.request_id,
        }
    }
}

/// The recorded answer of a recorded signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedSignal {
    /// The target took the signal (or an earlier request of the same dedup key);
    /// `sent` names it for a reply wait.
    Accepted {
        answer: SignalSendAnswer,
        sent: SentSignalRef,
    },
    /// The target refused the signal.
    Refused(RecordedSignalRefusal),
}

/// A recorded signal refusal: a refusal that does not depend on the deployment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedSignalRefusal {
    Signal(SignalRefusal),
    Absent(WorkflowAbsenceReason),
}

/// The recorded answer of an end request command from this run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedEndRequest {
    Answered(EndRequestAnswer),
    Refused(EndRequestRefusal),
    Absent(WorkflowAbsenceReason),
}

/// The closed codes of recorded refusals (`perennial_error_codes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedRefusalCode {
    SignalRefused,
    SignalTargetAbsent,
    EndRequestRefused,
    EndRequestTargetAbsent,
    CommandRefused,
    CommandTargetAbsent,
    KeyConflict,
    RunLimitFull,
    InputRefused,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunOfAnotherDefinition,
    ValueNotPublished,
    ValueNotDeclared,
}

impl RecordedRefusalCode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::SignalRefused => "RECORDED_SIGNAL_REFUSED",
            Self::SignalTargetAbsent => "RECORDED_SIGNAL_TARGET_ABSENT",
            Self::EndRequestRefused => "RECORDED_END_REQUEST_REFUSED",
            Self::EndRequestTargetAbsent => "RECORDED_END_REQUEST_TARGET_ABSENT",
            Self::CommandRefused => "RECORDED_COMMAND_REFUSED",
            Self::CommandTargetAbsent => "RECORDED_COMMAND_TARGET_ABSENT",
            Self::KeyConflict => "KEY_CONFLICT",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::InputRefused => "STEP_INPUT_REFUSED",
            Self::KeyRunEnding => "KEY_RUN_ENDING",
            Self::KeyRunEndedInsideWindow => "KEY_RUN_ENDED_INSIDE_WINDOW",
            Self::RunNotFound => "RUN_NOT_FOUND",
            Self::RunNotFoundMayStillCommit => "RUN_NOT_FOUND_MAY_STILL_COMMIT",
            Self::RunDroppedByRetention => "RUN_DROPPED_BY_RETENTION",
            Self::RunDroppedOutsideRetention => "RUN_DROPPED_OUTSIDE_RETENTION",
            Self::RunOfAnotherDefinition => "RUN_OF_ANOTHER_DEFINITION",
            Self::ValueNotPublished => "VALUE_NOT_PUBLISHED",
            Self::ValueNotDeclared => "PUBLISHED_VALUE_NOT_DECLARED",
        }
    }
}

/// How a recorded step ended: its answer, or its refusal with its code.
enum RecordedOutcome {
    Completed(Vec<u8>),
    Refused {
        code: RecordedRefusalCode,
        detail: Vec<u8>,
    },
}

/// Whether the transaction of a recorded call can owe a notice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NoticesOfCall {
    /// It wrote to another run, or sent, started or stopped work.
    CanBeOwed,
    /// It wrote rows of its own run only.
    NoneOwed,
}

/// One recorded step row to write.
struct RecordedStepWrite {
    step_seq: i32,
    kind: DurableStepKind,
    /// Kind 18: the task run that the send made or replayed.
    task_run_id: Option<Uuid>,
    target_workflow_run_id: Option<Uuid>,
    input_digest: Uuid,
    target_text: String,
    now: DateTime<Utc>,
    outcome: RecordedOutcome,
}

/// The stored envelope of the outcome row of a recorded step. Pure.
///
/// Errors: a quarantine for an outcome row with no envelope: the row is
/// unreadable and its answer is not made up as empty bytes.
fn recorded_envelope(step_seq: i32, envelope: Option<&[u8]>) -> Result<Vec<u8>, DurableBodyError> {
    envelope.map(<[u8]>::to_vec).ok_or_else(|| {
        DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
            UnreadableRecord::RecordedCall,
            &format!("recorded call step {step_seq} has an outcome row with no envelope"),
        ))
    })
}

fn encode_record<T: Serialize>(value: &T) -> Result<Vec<u8>, DurableBodyError> {
    serde_json::to_vec(value)
        .map_err(|cause| ContractBreach::does_not_encode("the record of a call", cause).into())
}

/// The stored detail of a recorded refusal: the plain value codec header and
/// the refusal record's JSON text. It is the error data of the failed step's
/// outcome row, so the step read decodes it as a stored value like any other
/// error data. Pure.
fn stored_recorded_refusal_detail(detail: &[u8]) -> Vec<u8> {
    let mut stored = Vec::with_capacity(1 + detail.len());
    stored.push(CODEC_HEADER_PLAIN);
    stored.extend_from_slice(detail);
    stored
}

fn decode_record<T: for<'de> Deserialize<'de>>(
    step_seq: i32,
    bytes: &[u8],
) -> Result<T, DurableBodyError> {
    serde_json::from_slice(bytes).map_err(|err| {
        DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
            UnreadableRecord::RecordedCall,
            &format!("recorded call step {step_seq} did not decode: {err}"),
        ))
    })
}

impl DurableContext {
    /// The recorded step of a call: replayed, or a new step number.
    async fn recorded_call(
        &mut self,
        kind: DurableStepKind,
        target_text: &str,
        input_digest: Uuid,
    ) -> Result<ReplayDecision, DurableBodyError> {
        self.advance_cursor(&DurableReplayOp::RecordedCall {
            kind,
            target: target_text,
            input_digest: Some(input_digest),
        })
        .await
    }

    /// The stored record of an ended recorded step: its answer bytes, or its refusal detail.
    fn replayed_record(&self, row: &RecordedStepRow) -> Result<Vec<u8>, DurableBodyError> {
        let raw = self.cursor.raw_outcome(row.step_seq).ok_or_else(|| {
            DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
                UnreadableRecord::RecordedCall,
                &format!("recorded call step {} has no outcome row", row.step_seq),
            ))
        })?;
        let envelope = recorded_envelope(row.step_seq, raw.envelope.as_deref())?;
        match row.state {
            DurableStepState::Failed => {
                let decoded = decode_step_error_envelope(&envelope).map_err(|err| {
                    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedCall,
                        &format!("recorded refusal of step {}: {err}", row.step_seq),
                    ))
                })?;
                let stored = decoded.data_stored.ok_or_else(|| {
                    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedCall,
                        &format!(
                            "recorded refusal of step {} holds no stored detail",
                            row.step_seq
                        ),
                    ))
                })?;
                let ctx = CodecContext::new(
                    CodecRole::ErrorData,
                    CodecRoot::workflow_run(self.root_workflow_run_id),
                );
                decode_stored_bytes(None, &stored, &ctx).map_err(|err| {
                    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedCall,
                        &format!("recorded refusal of step {}: {err}", row.step_seq),
                    ))
                })
            }
            DurableStepState::Succeeded
            | DurableStepState::Pending
            | DurableStepState::Ready
            | DurableStepState::Started
            | DurableStepState::Skipped
            | DurableStepState::Cancelled
            | DurableStepState::KeptRunning => Ok(envelope),
        }
    }

    /// Inserts one recorded step, ended, with its outcome row.
    async fn insert_recorded_step_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        write: &RecordedStepWrite,
        rank: i32,
        deadline: WorkDeadline,
    ) -> Result<(RecordedStepRow, RecordedStepOutcomeRow), DurableBodyError> {
        let (state, outcome_kind, error_code_id, envelope) = match &write.outcome {
            RecordedOutcome::Completed(bytes) => {
                (DurableStepState::Succeeded, 1_i16, None, bytes.clone())
            }
            RecordedOutcome::Refused { code, detail } => {
                let id =
                    lookup_engine_error_code_id_in(tx, self.log, code.as_str(), deadline).await?;
                let stored_detail = stored_recorded_refusal_detail(detail);
                let envelope =
                    encode_step_error_envelope(code.as_str(), None, Some(&stored_detail));
                (DurableStepState::Failed, 2_i16, Some(id), envelope)
            }
        };
        let meta = DurableStepMetadata::for_target(write.target_text.clone());
        self.insert_recorded_step_row(tx, write, state, rank, &meta, deadline)
            .await?;
        self.record_step_change_in(tx, write.kind, write.step_seq, state, write.now, deadline)
            .await?;
        self.insert_recorded_outcome_in_tx(
            tx,
            write,
            outcome_kind,
            error_code_id,
            &envelope,
            deadline,
        )
        .await?;
        let (mut row, outcome) = recorded_rows(
            write,
            state,
            rank,
            meta,
            outcome_kind,
            error_code_id,
            envelope,
        );
        row.segment = self.cursor.segment();
        Ok((row, outcome))
    }

    async fn insert_recorded_step_row(
        &self,
        tx: &mut Transaction<'_>,
        write: &RecordedStepWrite,
        state: DurableStepState,
        rank: i32,
        meta: &DurableStepMetadata,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let step_sql = format!(
            "INSERT INTO perennial.{} ( \
                 workflow_run_id, step_seq, retention_class_id, span_id, kind, state, segment, input_digest, \
                 target_workflow_run_id, started_at, ended_at, recorded_at, ended_rank, static_input, task_run_id, \
                 wake_up_span_id \
             ) VALUES ($1, $2, $3, perennial.perennial_step_span_id($1, $2), $4, $5, $6, $7, $8, $9, $9, $9, $10, $11, $12, $13)",
            self.leaves.steps_leaf
        );
        query_unnamed_in(
            tx,
            self.log,
            "durable_recorded_call_insert_step",
            &step_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Uuid,
                ParameterType::Uuid,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Bytea,
                ParameterType::Uuid,
                ParameterType::Int8,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &write.step_seq,
                &self.wake_up.retention_class_id(),
                &write.kind.to_db_code(),
                &state.to_db_code(),
                &self.cursor.segment(),
                &write.input_digest,
                &write.target_workflow_run_id,
                &write.now,
                &rank,
                &meta.encode(),
                &write.task_run_id,
                &self.wake_up.claimed_span_id("record a call"),
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        Ok(())
    }

    async fn insert_recorded_outcome_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        write: &RecordedStepWrite,
        outcome_kind: i16,
        error_code_id: Option<i32>,
        envelope: &[u8],
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let sql = format!(
            "INSERT INTO perennial.{} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, error_code_id, outcome_kind, \
                 retention_class_id, envelope \
             ) VALUES ($1, $2, NULL, $3, $4, $5, $6, $7)",
            self.leaves.outcomes_leaf
        );
        query_unnamed_in(
            tx,
            self.log,
            "durable_recorded_call_insert_outcome",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Bytea,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &write.now,
                &write.step_seq,
                &error_code_id,
                &outcome_kind,
                &self.wake_up.retention_class_id(),
                &envelope,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        Ok(())
    }

    /// Writes the step, the run counters, and commits; then the cursor and the
    /// counters of the context take the step, and a drain sends the notices when
    /// the transaction can owe one (`notices`).
    async fn finish_recorded_call(
        &mut self,
        mut tx: ContextTransaction<'_>,
        write: RecordedStepWrite,
        notices: NoticesOfCall,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let rank = self.next_ended_rank;
        let failed = matches!(write.outcome, RecordedOutcome::Refused { .. });
        let (row, outcome) = self
            .insert_recorded_step_in_tx(&mut tx, &write, rank, deadline)
            .await?;
        let failed_steps = self.failed_steps + i32::from(failed);
        let sql = format!(
            "UPDATE perennial.{} SET next_ended_rank = $3, failed_steps = $4 WHERE id = $1 AND retention_class_id = $2",
            self.leaves.run_leaf
        );
        perennial_core_store::broker::core_rows::execute_unnamed_in(
            &mut tx,
            self.log,
            "durable_recorded_call_update_run",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Int4,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &self.wake_up.retention_class_id(),
                &(rank + 1),
                &failed_steps,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        crash_site(CrashPoint::AfterRecordedCallCommit);
        self.next_ended_rank = rank + 1;
        self.failed_steps = failed_steps;
        match notices {
            NoticesOfCall::CanBeOwed => self.note_owed_notices(),
            NoticesOfCall::NoneOwed => {}
        }
        self.cursor.register_persisted_step(row, Some(outcome));
        Ok(())
    }
}

fn recorded_rows(
    write: &RecordedStepWrite,
    state: DurableStepState,
    rank: i32,
    meta: DurableStepMetadata,
    outcome_kind: i16,
    error_code_id: Option<i32>,
    envelope: Vec<u8>,
) -> (RecordedStepRow, RecordedStepOutcomeRow) {
    let error_code = match &write.outcome {
        RecordedOutcome::Completed(_) => None,
        RecordedOutcome::Refused { code, .. } => Some(code.as_str().to_owned()),
    };
    (
        RecordedStepRow {
            step_seq: write.step_seq,
            kind: write.kind,
            state,
            segment: 0,
            task_run_id: write.task_run_id,
            child_workflow_run_id: None,
            input_digest: Some(write.input_digest),
            due_at: None,
            started_at: Some(write.now),
            ended_at: Some(write.now),
            ended_rank: Some(rank),
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: Some(meta),
        },
        RecordedStepOutcomeRow {
            step_seq: write.step_seq,
            outcome_kind,
            error_code_id,
            error_code,
            envelope: Some(envelope.into()),
            signal: None,
        },
    )
}

// ---------------------------------------------------------------------------
// Recorded signal (kind 16)
// ---------------------------------------------------------------------------

/// The canonical form of a recorded signal for its input digest.
#[derive(Serialize)]
struct SignalDigestForm<'a> {
    target: Uuid,
    name: &'a str,
    payload_digest: Uuid,
    match_key: Option<&'a str>,
    dedup_key: Option<&'a str>,
}

impl DurableContext {
    /// Sends a signal to another run as a recorded call (step kind 16).
    pub async fn signal(
        &mut self,
        request: SignalSendRequest,
    ) -> Result<RecordedSignal, DurableBodyError> {
        self.signal_at_target(request.into()).await
    }

    /// Sends a signal to a target whose retention class may be `not_known`.
    /// Checks replay before locating the target.
    ///
    /// Errors: [`InvalidDurableCall::SignalRefused`] for an argument that the
    /// signal rules refuse; the call takes no step number then, so each replay
    /// gives the same answer.
    pub async fn signal_at_target(
        &mut self,
        request: SignalTargetRequest,
    ) -> Result<RecordedSignal, DurableBodyError> {
        SignalArguments {
            name: &request.signal_name,
            match_key: &request.match_key,
            dedup: &request.dedup,
            request_id: request.request_id,
        }
        .check()
        .map_err(|err| DurableBodyError::InvalidCall(InvalidDurableCall::SignalRefused(err)))?;
        let target = request.target;
        let target_id = target.workflow_run_id();
        let target_text = target_id.to_string();
        let digest = signal_target_digest(&request)?;
        let step_seq = match self
            .recorded_call(DurableStepKind::Signal, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let _run = self
            .fence_resolving_with_run_locks(
                &mut tx,
                &[(target_id, RunLockMode::Exclusive)],
                deadline,
            )
            .await?;
        let (db_now, _) =
            perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in(
                &mut tx, self.log, deadline,
            )
            .await?;
        let recorded = locate_and_apply_signal(
            &mut tx,
            self.log,
            self.codec.as_ref(),
            self.wake_up.workflow_run_id(),
            step_seq,
            request,
            deadline,
        )
        .await?;
        let outcome = recorded_signal_outcome(&recorded)?;
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::Signal,
            task_run_id: None,
            target_workflow_run_id: Some(target_id),
            input_digest: digest,
            target_text,
            now: db_now,
            outcome,
        };
        self.finish_recorded_call(tx, write, NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }
}

async fn locate_and_apply_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
    workflow_run_id: Uuid,
    step_seq: i32,
    request: SignalTargetRequest,
    deadline: WorkDeadline,
) -> Result<RecordedSignal, DurableBodyError> {
    match locate_workflow_target_in(tx, log, request.target, deadline).await? {
        LocatedWorkflowTarget::NotFoundAnywhere(reason) => Ok(RecordedSignal::Refused(
            RecordedSignalRefusal::Absent(reason),
        )),
        LocatedWorkflowTarget::Located(loc) => {
            let concrete = SignalSendRequest {
                target: loc,
                expected: request.expected,
                signal_name: request.signal_name,
                payload: request.payload,
                match_key: request.match_key,
                dedup: request.dedup,
                request_id: request.request_id,
            };
            let sender = SignalSender::DurableRun {
                workflow_run_id,
                step_seq,
            };
            let prepared = prepare_signal(concrete, sender).map_err(|err| {
                DurableBodyError::InvalidCall(InvalidDurableCall::SignalRefused(err))
            })?;
            let outcome = apply_signal_locked_in_tx(tx, log, Some(codec), &prepared, deadline)
                .await
                .map_err(|error| signal_send_failure(step_seq, StepCallKind::Signal, error))?;
            Ok(recorded_signal_of(outcome, &prepared, loc))
        }
    }
}

/// The recorded answer of a signal from the send path's outcome. Pure.
fn recorded_signal_of(
    outcome: SignalApplyOutcome,
    prepared: &perennial_core_store::workflow_engine::signals::PreparedSignal,
    target: WorkflowRunLocation,
) -> RecordedSignal {
    let sent = SentSignalRef {
        receiver: target,
        dedup_digest: prepared.dedup_digest(),
    };
    match outcome {
        SignalApplyOutcome::Written(written) => RecordedSignal::Accepted {
            answer: SignalSendAnswer::Accepted {
                signal_seq: written.signal_seq,
                delivery: written.delivery,
                buffered: written.buffered,
                sent,
            },
            sent,
        },
        SignalApplyOutcome::DedupRowFound {
            stored,
            signal_name_id,
        } => match classify_found_signal(prepared, &stored, signal_name_id) {
            Ok(answer) => RecordedSignal::Accepted { answer, sent },
            Err(refusal) => RecordedSignal::Refused(RecordedSignalRefusal::Signal(refusal)),
        },
        SignalApplyOutcome::Refused(refusal) => {
            RecordedSignal::Refused(RecordedSignalRefusal::Signal(refusal))
        }
        SignalApplyOutcome::Absent(reason) => {
            RecordedSignal::Refused(RecordedSignalRefusal::Absent(reason))
        }
    }
}

/// How a recorded signal's step ends: completed, or failed with its refusal.
fn recorded_signal_outcome(recorded: &RecordedSignal) -> Result<RecordedOutcome, DurableBodyError> {
    Ok(match recorded {
        RecordedSignal::Accepted { .. } => RecordedOutcome::Completed(encode_record(recorded)?),
        RecordedSignal::Refused(RecordedSignalRefusal::Signal(_)) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::SignalRefused,
            detail: encode_record(recorded)?,
        },
        RecordedSignal::Refused(RecordedSignalRefusal::Absent(_)) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::SignalTargetAbsent,
            detail: encode_record(recorded)?,
        },
    })
}

fn signal_digest(request: &SignalSendRequest) -> Result<Uuid, DurableBodyError> {
    signal_digest_parts(
        request.target.workflow_run_id,
        &request.signal_name,
        &request.payload,
        &request.match_key,
        &request.dedup,
    )
}

fn signal_target_digest(request: &SignalTargetRequest) -> Result<Uuid, DurableBodyError> {
    signal_digest_parts(
        request.target.workflow_run_id(),
        &request.signal_name,
        &request.payload,
        &request.match_key,
        &request.dedup,
    )
}

fn signal_digest_parts(
    target: Uuid,
    signal_name: &str,
    payload: &[u8],
    match_key: &perennial_core_store::workflow_engine::signals::SignalMatchKey,
    dedup: &perennial_core_store::workflow_engine::signals::SignalDedup,
) -> Result<Uuid, DurableBodyError> {
    use perennial_core_store::workflow_engine::signals::{
        signal_payload_digest, SignalDedup, SignalMatchKey,
    };
    let form = SignalDigestForm {
        target,
        name: signal_name,
        payload_digest: signal_payload_digest(payload),
        match_key: match match_key {
            SignalMatchKey::NoKey => None,
            SignalMatchKey::Key(text) => Some(text.as_str()),
        },
        dedup_key: match dedup {
            SignalDedup::ByRequestId => None,
            SignalDedup::ByKey(text) => Some(text.as_str()),
        },
    };
    let canonical = encode_record(&form)?;
    Ok(compute_durable_input_digest(
        DurableStepKind::Signal,
        "signal",
        &canonical,
    ))
}

/// The end of a recorded call of the kind `call` whose signal the send path
/// did not answer: nothing of the call is recorded. A deployment cause (a
/// value that the codec does not encode, settings that are not registered)
/// ends as [`deployment_cause_end`] says, as for a recorded send or start; a
/// failure of the database or a defect ends the wake-up.
fn signal_send_failure(
    step_seq: i32,
    call: StepCallKind,
    error: SignalSendError,
) -> DurableBodyError {
    match error {
        SignalSendError::Broker(broker) => DurableBodyError::Broker(broker),
        SignalSendError::OutcomeUnknown { source, .. } => BrokerError::from(source).into(),
        deployment @ (SignalSendError::NotEncodable(_)
        | SignalSendError::ClusterSettingsNotRegistered) => deployment_cause_end(
            step_seq,
            call,
            deployment_code_of(
                step_seq,
                CallName::Signal,
                SignalWorkflowError::Send(deployment),
            ),
        ),
        other @ (SignalSendError::Refused(_) | SignalSendError::Absent(_)) => {
            ContractBreach::impossible(
                format!("the recorded signal of step {step_seq}"),
                format!("its refusal was not recorded: {other}"),
            )
            .into()
        }
    }
}

// ---------------------------------------------------------------------------
// Reply (kind 10)
// ---------------------------------------------------------------------------

static SIGNAL_SENDER: &str = "durable_reply_read_signal_sender";

/// What the insert of a reply row met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplyRow {
    /// The signal had no reply: the row is written.
    Written,
    /// The signal has the reply of `replied_at`: no row is written.
    OfAnEarlierReply { replied_at: DateTime<Utc> },
}

/// The refusal of a second reply to a signal that has the reply of
/// `replied_at`. The type of the call has no outcome for it, so the run is
/// quarantined as for each refused call of its kind. Pure.
fn second_reply_refused(replied_at: DateTime<Utc>) -> DurableBodyError {
    let cause = format!(
        "the signal has a reply since {replied_at} ({})",
        RefusalCode::SignalAlreadyReplied.wire_value()
    );
    DurableBodyError::Quarantine(QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        &ContextCallName::Reply.refused_text(&cause),
    ))
}

impl DurableContext {
    /// Replies to a received signal (step kind 10).
    ///
    /// Errors: a second reply to the same signal quarantines the run
    /// (`SIGNAL_ALREADY_REPLIED`). It writes nothing: the first reply stays,
    /// and code that does not reply twice goes on after an unblock.
    pub async fn reply(
        &mut self,
        received: &ReceivedSignal,
        plain_value: &[u8],
    ) -> Result<(), DurableBodyError> {
        let target_text = received.dedup_digest.to_string();
        let digest =
            compute_durable_input_digest(DurableStepKind::SignalReply, &target_text, plain_value);
        let step_seq = match self
            .recorded_call(DurableStepKind::SignalReply, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => return self.replayed_reply(&row),
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let stored_value = self.stored_reply_value(step_seq, plain_value)?;
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let requester = self
            .signal_sender_in_tx(&mut tx, received.signal_seq, deadline)
            .await?;
        let locks: Vec<(Uuid, RunLockMode)> = requester
            .iter()
            .map(|run| (run.workflow_run_id, RunLockMode::Shared))
            .collect();
        let _run = self
            .fence_resolving_with_run_locks(&mut tx, &locks, deadline)
            .await?;
        let (db_now, _) =
            perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in(
                &mut tx, self.log, deadline,
            )
            .await?;
        match self
            .insert_reply_row(&mut tx, received, step_seq, db_now, deadline)
            .await?
        {
            ReplyRow::Written => {}
            ReplyRow::OfAnEarlierReply { replied_at } => {
                let _rolled_back = tx.roll_back(deadline).await;
                return Err(second_reply_refused(replied_at));
            }
        }
        if let Some(requester) = requester {
            self.notify_requester(&mut tx, requester, received.signal_seq, deadline)
                .await?;
        }
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::SignalReply,
            task_run_id: None,
            target_workflow_run_id: None,
            input_digest: digest,
            target_text,
            now: db_now,
            outcome: RecordedOutcome::Completed(stored_value),
        };
        self.finish_recorded_call(tx, write, NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(())
    }

    /// The reply value `plain_value` of the step `step_seq` as the record stores it.
    ///
    /// Errors: the call is refused when the value does not encode or is above the
    /// stored value limit.
    fn stored_reply_value(
        &self,
        step_seq: i32,
        plain_value: &[u8],
    ) -> Result<Vec<u8>, DurableBodyError> {
        encode_stored_bytes(
            Some(self.codec.as_ref()),
            plain_value,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Reply,
            },
            Some(self.stored_value_limit),
        )
        .map_err(|err| reply_value_not_encoded(step_seq, &err))
    }

    /// Checks a replayed reply step. A reply step is written completed: its
    /// outcome holds the reply value, not a record. Any other state is an
    /// unreadable record.
    fn replayed_reply(&self, row: &RecordedStepRow) -> Result<(), DurableBodyError> {
        match row.state {
            DurableStepState::Succeeded => Ok(()),
            other @ (DurableStepState::Failed
            | DurableStepState::Pending
            | DurableStepState::Ready
            | DurableStepState::Started
            | DurableStepState::Skipped
            | DurableStepState::Cancelled
            | DurableStepState::KeptRunning) => Err(DurableBodyError::Quarantine(
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::RecordedCall,
                    &format!("reply step {} is in state {other:?}", row.step_seq),
                ),
            )),
        }
    }

    /// The run that sent a signal by a recorded call, located; `None` for a caller's signal.
    async fn signal_sender_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        signal_seq: i64,
        deadline: WorkDeadline,
    ) -> Result<Option<WorkflowRunLocation>, DurableBodyError> {
        let sql = format!(
            "SELECT sent_by_workflow_run_id FROM perennial.{} \
             WHERE workflow_run_id = $1 AND signal_seq = $2 AND retention_class_id = $3",
            self.leaves.signals_leaf
        );
        let rows = query_unnamed_in(
            tx,
            self.log,
            SIGNAL_SENDER,
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int8,
                ParameterType::Int2,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &signal_seq,
                &self.wake_up.retention_class_id(),
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let sender: Option<Uuid> = match first_row(rows) {
            Some(row) => row.try_get("sent_by_workflow_run_id").map_err(|cause| {
                BrokerError::from(perennial_core_db::db::row_decode::RowDecodeError::Column {
                    statement: SIGNAL_SENDER,
                    column: "sent_by_workflow_run_id",
                    cause,
                })
            })?,
            None => None,
        };
        match sender {
            Some(run) => Ok(
                perennial_core_store::workflow_engine::signals::target_run::locate_run_in_tx(
                    tx, self.log, run, deadline,
                )
                .await?,
            ),
            None => Ok(None),
        }
    }

    /// Writes the reply row, and in the same statement owes the notice that wakes the
    /// waits for the reply. An earlier reply stays: then it writes and owes nothing.
    async fn insert_reply_row(
        &self,
        tx: &mut Transaction<'_>,
        received: &ReceivedSignal,
        step_seq: i32,
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<ReplyRow, DurableBodyError> {
        let sql = format!(
            "WITH ins AS ( \
                 INSERT INTO perennial.{replies} (workflow_run_id, dedup_digest, signal_seq, replied_at, step_seq, \
                                        retention_class_id) \
                 VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING RETURNING step_seq \
             ) \
             SELECT (SELECT step_seq FROM ins) AS inserted_step, \
                    (SELECT count(perennial.perennial_owe_notice($7, $1::text)) FROM ins) AS owed, \
                    (SELECT replied_at FROM perennial.{replies} \
                     WHERE workflow_run_id = $1 AND dedup_digest = $2 AND retention_class_id = $6) AS earlier_at",
            replies = self.leaves.replies_leaf
        );
        let rows = query_unnamed_in(
            tx,
            self.log,
            "durable_reply_insert_reply",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Uuid,
                ParameterType::Int8,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::Text,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &received.dedup_digest,
                &received.signal_seq,
                &now,
                &step_seq,
                &self.wake_up.retention_class_id(),
                &RUN_REPLY_CHANNEL,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let reply = format!("the reply of step {step_seq}");
        let row = first_row(rows)
            .ok_or_else(|| ContractBreach::impossible(&reply, "its insert answered no row"))?;
        let inserted: Option<i32> = row.try_get("inserted_step").map_err(|cause| {
            BrokerError::from(perennial_core_db::db::row_decode::RowDecodeError::Column {
                statement: "durable_reply_insert_reply",
                column: "inserted_step",
                cause,
            })
        })?;
        let earlier: Option<DateTime<Utc>> = row.try_get("earlier_at").map_err(|cause| {
            BrokerError::from(perennial_core_db::db::row_decode::RowDecodeError::Column {
                statement: "durable_reply_insert_reply",
                column: "earlier_at",
                cause,
            })
        })?;
        Ok(match (inserted, earlier) {
            (Some(_), _) => ReplyRow::Written,
            (None, Some(replied_at)) => ReplyRow::OfAnEarlierReply { replied_at },
            (None, None) => {
                let what = "its insert met an earlier reply and its read met none";
                return Err(ContractBreach::impossible(reply, what).into());
            }
        })
    }

    /// The requester's inbox item of kind 6 and its wake (nothing for a requester that ended).
    async fn notify_requester(
        &self,
        tx: &mut Transaction<'_>,
        requester: WorkflowRunLocation,
        signal_seq: i64,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let Some(leaves) = workflow_run_leaves_in(tx, self.log, requester, deadline).await? else {
            return Ok(());
        };
        let Some(facts) = read_target_run_facts_in(
            tx,
            self.log,
            &leaves,
            requester,
            RunRowLock::NoRowLock,
            deadline,
        )
        .await?
        else {
            return Ok(());
        };
        let ended = matches!(
            facts.state,
            perennial_core_model::catalog::WorkflowRunState::Completed
                | perennial_core_model::catalog::WorkflowRunState::Failed
                | perennial_core_model::catalog::WorkflowRunState::Cancelled
                | perennial_core_model::catalog::WorkflowRunState::Expired
        );
        if ended {
            return Ok(());
        }
        let workflow_run_id = self.wake_up.workflow_run_id();
        let item = REPLY_ITEM
            .bind()
            .value(&requester.workflow_run_id)
            .value(&workflow_run_id)
            .value(&signal_seq)
            .finish();
        let _inserted = query_in(tx, self.log, &item, deadline)
            .await
            .map_err(BrokerError::from)?;
        let _wake = arm_run_wake_in_tx(tx, self.log, requester, &facts, deadline).await?;
        Ok(())
    }
}

static REPLY_ITEM: TypedStatement = TypedStatement::new(
    "durable_reply_insert_requester_item",
    "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), $2, $3, NULL, \
               6::smallint, NULL, NULL, NULL, NULL)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int8,
    ],
);

// ---------------------------------------------------------------------------
// Recorded end request (kind 7)
// ---------------------------------------------------------------------------

impl DurableContext {
    /// Requests the end of another durable function run, as a recorded command
    /// (step kind 7). The command id is made from this run's id and the step
    /// number, so a frontier made again has no second effect.
    pub async fn request_end(
        &mut self,
        target: WorkflowRunLocation,
        window: Duration,
        reason: &str,
    ) -> Result<RecordedEndRequest, DurableBodyError> {
        self.request_end_at_target(target.into(), window, reason)
            .await
    }

    /// Requests the end of a workflow run whose retention class may be `not_known`.
    /// Checks replay before locating the target. A run of another definition
    /// than the ref names is a recorded refusal, and that run is not changed.
    ///
    /// Errors: [`InvalidDurableCall::EndRequestRefused`] for a window or a
    /// reason outside its bounds; the call takes no step number then, so each
    /// replay gives the same answer.
    pub async fn request_end_at_target(
        &mut self,
        target: WorkflowRunOfRef,
        window: Duration,
        reason: &str,
    ) -> Result<RecordedEndRequest, DurableBodyError> {
        check_end_request_arguments(window, reason).map_err(|err| {
            DurableBodyError::InvalidCall(InvalidDurableCall::EndRequestRefused(err))
        })?;
        let target_id = target.run.workflow_run_id();
        let target_text = target_id.to_string();
        let mut digest_input = encode_record(&target.expected)?;
        digest_input.extend_from_slice(&window.as_micros().to_be_bytes());
        digest_input.extend_from_slice(reason.as_bytes());
        let digest = compute_durable_input_digest(
            DurableStepKind::RecordedCommand,
            &target_text,
            &digest_input,
        );
        let step_seq = match self
            .recorded_call(DurableStepKind::RecordedCommand, &target_text, digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let (db_now, recorded) = self
            .apply_end_request_target_in_tx(&mut tx, target, (step_seq, window, reason), deadline)
            .await?;
        let outcome = end_request_outcome(&recorded)?;
        let write = RecordedStepWrite {
            step_seq,
            kind: DurableStepKind::RecordedCommand,
            task_run_id: None,
            target_workflow_run_id: Some(target_id),
            input_digest: digest,
            target_text,
            now: db_now,
            outcome,
        };
        self.finish_recorded_call(tx, write, NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }

    async fn apply_end_request_target_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        target: WorkflowRunOfRef,
        (step_seq, window, reason): (i32, Duration, &str),
        deadline: WorkDeadline,
    ) -> Result<(DateTime<Utc>, RecordedEndRequest), DurableBodyError> {
        let located = locate_workflow_target_in(tx, self.log, target.run, deadline).await?;
        let fit = self
            .lock_for_recorded_command(tx, located, &target.expected, deadline)
            .await?;
        let (db_now, _) =
            perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in(
                tx, self.log, deadline,
            )
            .await?;
        let recorded = match located {
            LocatedWorkflowTarget::NotFoundAnywhere(reason) => RecordedEndRequest::Absent(reason),
            LocatedWorkflowTarget::Located(loc) => {
                if let DefinitionFit::AnotherDefinition { found } = fit {
                    let refusal = EndRequestRefusal::RunOfAnotherDefinition { found };
                    return Ok((db_now, RecordedEndRequest::Refused(refusal)));
                }
                let command = EndRequestCommand {
                    target: loc,
                    window,
                    command_id: self.recorded_command_id(step_seq),
                    operator_reason: reason.to_owned(),
                    issuer: EndRequestIssuer::DurableRun {
                        workflow_run_id: self.wake_up.workflow_run_id(),
                        step_seq,
                    },
                };
                let outcome = request_end_locked_in_tx(
                    tx,
                    self.log,
                    Some(self.codec.as_ref()),
                    &command,
                    deadline,
                )
                .await;
                recorded_end_request(step_seq, outcome)?
            }
        };
        Ok((db_now, recorded))
    }

    fn recorded_command_id(&self, step_seq: i32) -> Uuid {
        let birth_ms =
            uuid7_birth_at(self.wake_up.workflow_run_id()).map_or(0, |at| at.timestamp_millis());
        mint_engine_v8_id(
            birth_ms,
            DOMAIN_RECORDED_COMMAND_ID,
            &[
                self.wake_up.workflow_run_id().as_bytes(),
                &step_seq.to_be_bytes(),
            ],
        )
    }

    /// The locks of a command from this run to `target`: the run rows of both
    /// in ascending id order, as the first rows of the transaction; then lock
    /// X of both in ascending key, with this run's fence. A frontier holds the
    /// row of its run while it waits for a run lock of another run, so a
    /// command holds both rows before it takes a run lock. A command that
    /// names this run itself locks its row once. The answer is the definition
    /// of the target.
    async fn lock_runs_of_command(
        &self,
        tx: &mut Transaction<'_>,
        target: WorkflowRunLocation,
        deadline: WorkDeadline,
    ) -> Result<WatchedWorkflow, DurableBodyError> {
        let own = self.wake_up.workflow_run_id();
        let definition = match own.cmp(&target.workflow_run_id) {
            Ordering::Less => {
                self.lock_own_run_row(tx, deadline).await?;
                self.lock_target_run_row(tx, target, deadline).await?
            }
            Ordering::Greater => self.lock_target_run_row(tx, target, deadline).await?,
            Ordering::Equal => watched_workflow_in(tx, self.log, target, deadline).await?,
        };
        let of_target = [(target.workflow_run_id, RunLockMode::Exclusive)];
        let _run = self
            .fence_resolving_with_run_locks(tx, &of_target, deadline)
            .await?;
        Ok(definition)
    }

    /// Locks the row of this run; the fence reads it later.
    async fn lock_own_run_row(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<(), DurableBodyError> {
        let sql = format!(
            "SELECT 1 AS locked FROM perennial.{} WHERE id = $1 AND retention_class_id = $2 FOR UPDATE",
            self.leaves.run_leaf
        );
        let _locked = query_unnamed_in(
            tx,
            self.log,
            "durable_recorded_command_lock_own_run",
            &sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[
                &self.wake_up.workflow_run_id(),
                &self.wake_up.retention_class_id(),
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        Ok(())
    }

    /// Locks the row of a command's target, when it has one, and reads its
    /// definition; the command's body reads the row again and answers its
    /// absence.
    async fn lock_target_run_row(
        &self,
        tx: &mut Transaction<'_>,
        target: WorkflowRunLocation,
        deadline: WorkDeadline,
    ) -> Result<WatchedWorkflow, DurableBodyError> {
        let Some(leaves) = workflow_run_leaves_in(tx, self.log, target, deadline).await? else {
            return Ok(WatchedWorkflow::NoRow);
        };
        let facts = read_target_run_facts_in(
            tx,
            self.log,
            &leaves,
            target,
            RunRowLock::ForUpdate,
            deadline,
        )
        .await?;
        Ok(match facts {
            Some(facts) => WatchedWorkflow::Found {
                name: facts.workflow_name,
                form: facts.form,
            },
            None => WatchedWorkflow::NoRow,
        })
    }
}

/// How a recorded end request's step ends: completed, or failed with its refusal.
fn end_request_outcome(recorded: &RecordedEndRequest) -> Result<RecordedOutcome, DurableBodyError> {
    Ok(match recorded {
        RecordedEndRequest::Answered(_) => RecordedOutcome::Completed(encode_record(recorded)?),
        RecordedEndRequest::Refused(_) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::EndRequestRefused,
            detail: encode_record(recorded)?,
        },
        RecordedEndRequest::Absent(_) => RecordedOutcome::Refused {
            code: RecordedRefusalCode::EndRequestTargetAbsent,
            detail: encode_record(recorded)?,
        },
    })
}

/// The recorded form of an end request's outcome; a cause of the deployment
/// quarantines the run, and a transient or defect error stays an error.
fn recorded_end_request(
    step_seq: i32,
    outcome: Result<EndRequestOutcome, EndRequestError>,
) -> Result<RecordedEndRequest, DurableBodyError> {
    let answer = match outcome {
        Ok(EndRequestOutcome::Recorded { window_ends_at }) => {
            Ok(EndRequestAnswer::Recorded { window_ends_at })
        }
        Ok(EndRequestOutcome::NothingWritten(answer)) => answer,
        Err(error) => Err(error),
    };
    match answer {
        Ok(answer) => Ok(RecordedEndRequest::Answered(answer)),
        Err(EndRequestError::Refused(refusal)) => Ok(RecordedEndRequest::Refused(refusal)),
        Err(EndRequestError::Absent(reason)) => Ok(RecordedEndRequest::Absent(reason)),
        Err(EndRequestError::Broker(broker)) => Err(DurableBodyError::Broker(broker)),
        Err(EndRequestError::OutcomeUnknown { source, .. }) => {
            Err(BrokerError::from(source).into())
        }
        Err(EndRequestError::Signal(error)) => Err(signal_send_failure(
            step_seq,
            StepCallKind::RequestEnd,
            error,
        )),
        Err(
            other @ (EndRequestError::Invalid(_)
            | EndRequestError::CommandIdReused { .. }
            | EndRequestError::ReservedSignalNotRegistered { .. }
            | EndRequestError::SignalRefused(_)),
        ) => Err(ContractBreach::impossible(
            format!("the recorded end request of step {step_seq}"),
            format!("its refusal was not recorded: {other}"),
        )
        .into()),
    }
}

#[cfg(test)]
mod broken_row_tests;

#[cfg(test)]
mod stored_refusal_tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// An outcome row with no envelope is an unreadable record; an empty
    /// envelope is a stored value.
    #[test]
    fn an_outcome_row_with_no_envelope_is_an_unreadable_record_and_not_empty_bytes() {
        assert_eq!(
            recorded_envelope(4, Some(b"")).expect("empty bytes"),
            Vec::<u8>::new()
        );
        assert_eq!(
            recorded_envelope(4, Some(b"x")).expect("bytes"),
            b"x".to_vec()
        );
        assert!(matches!(
            recorded_envelope(4, None),
            Err(DurableBodyError::Quarantine(
                QuarantineDetail::RecordUnreadable {
                    record: UnreadableRecord::RecordedCall,
                    ..
                }
            ))
        ));
    }

    /// The golden stored-form vector of a recorded refusal: the refusal
    /// record's JSON text, framed with the plain value codec header in the
    /// error data of the failed step's error envelope.
    #[test]
    fn a_recorded_refusal_stores_its_detail_with_the_plain_codec_header() {
        let recorded = RecordedSend::Refused(RecordedRunRefusal::InputRefused {
            cause: "deadline must be strictly after due time".to_owned(),
        });
        let detail = encode_record(&recorded).expect("the refusal record encodes");
        assert_eq!(
            detail,
            br#"{"Refused":{"InputRefused":{"cause":"deadline must be strictly after due time"}}}"#
        );
        let stored = stored_recorded_refusal_detail(&detail);
        assert_eq!(
            hex(&stored),
            "007b2252656675736564223a7b22496e70757452656675736564223a7b226361757365223a\
             22646561646c696e65206d757374206265207374726963746c792061667465722064756520\
             74696d65227d7d7d"
        );
        let envelope = encode_step_error_envelope(
            RecordedRefusalCode::InputRefused.as_str(),
            None,
            Some(&stored),
        );
        assert_eq!(
            hex(&envelope),
            "485354450100000012535445505f494e5055545f52454655534544000100000052007b2252\
             656675736564223a7b22496e70757452656675736564223a7b226361757365223a226465\
             61646c696e65206d757374206265207374726963746c7920616674657220647565207469\
             6d65227d7d7d"
        );
        let decoded = decode_step_error_envelope(&envelope).expect("the envelope decodes");
        assert_eq!(decoded.data_stored.as_deref(), Some(stored.as_slice()));
        let ctx = CodecContext::new(CodecRole::ErrorData, CodecRoot::workflow_run(Uuid::nil()));
        assert_eq!(
            decode_stored_bytes(None, &stored, &ctx).expect("the stored detail decodes"),
            detail
        );
    }
}
