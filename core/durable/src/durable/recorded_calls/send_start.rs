//! The recorded send (step kind 18) and the recorded start (step kind 19).
//!
//! - A send makes a task run of origin 7 (`sent_by_workflow_run_id`,
//!   `sent_by_step_seq`) with its entry, by the send path; a start makes a root
//!   workflow run of origin 5 (`started_by_workflow_run_id`,
//!   `started_by_step_seq`), by the root start path. A limited run arrives at
//!   its key as any send or start does.
//! - The run id is a UUIDv7 that the wake-up mints at its frontier. The record
//!   and its effect commit in one synchronous transaction, so a frontier that
//!   did not commit leaves neither, and a replay reads the record and never
//!   calls again.
//! - Recorded refusals (the step ended failed): a key conflict, a full key of a
//!   REFUSE run limit, an argument that the call refuses. The record of a
//!   refused argument keeps the `InvalidCallCode` and the `CallField` that the
//!   conversion of the refusal gives, so the first call and its replay give the
//!   same `InvalidCall`. A target that is not registered writes no step and
//!   quarantines the run (SENT_RUN_NOT_IN_DEFINITIONS: the registry is the
//!   check of a sent run, which makes no wait edge); another deployment cause
//!   writes no step and quarantines the run (STEP_START_DEPLOYMENT_PROBLEM). A
//!   range of the new id that is not open, and a new id that the engine cannot
//!   make (ID_GENERATION_FAILED), defer the call to the next wake-up.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    decode_record, encode_record, RecordedOutcome, RecordedRefusalCode, RecordedStepWrite,
    RECORDED_CALL_CHECKOUT,
};
use crate::durable::frontier::{DurableContext, StopCheck};
use crate::durable::replay::ReplayDecision;
use crate::durable::{DeferredCallCause, DurableBodyError};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::{IsolationLevel, SqlScript, Transaction, WorkDeadline};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, RunEndKind};
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::{
    CallField, DefectCause, DefectSubject, Failure, PerennialDefect,
};
use perennial_core_operations::client_calls::refusal_of::stored_code::{
    stored_refusal_code_of, StoredRefusalCode,
};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_with_lineage_on_tx, CallLock, DurableSendLineage, ReplayedRunEnd,
    SendItemOutcome, SendLimitDisposition, SendMode, SendTaskError, SendTaskLineage,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::quarantine::{
    DetailTarget, QuarantineDetail, SentCall, StepCallKind,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    apply_start_items_with_lineage_on_tx, StartLimitDisposition, StartLineage, StartMode,
    StartWorkflowError, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// Opens the savepoint of a call's apply: a refused apply rolls back to it.
static SAVEPOINT_CALL: SqlScript = SqlScript::new(
    "durable_recorded_call_savepoint",
    "SAVEPOINT perennial_recorded_call",
);
/// Closes the savepoint of an applied call: the apply's rows stay, and the
/// step, its outcome and the run counters that follow are written by the top
/// transaction, which holds the run row lock. A write of the run row inside
/// the savepoint would give the row a MultiXact (the lock of the top
/// transaction and the update of the subtransaction).
static RELEASE_CALL: SqlScript = SqlScript::new(
    "durable_recorded_call_release_savepoint",
    "RELEASE SAVEPOINT perennial_recorded_call",
);
/// Undoes a refused apply and closes its savepoint, for the same reason.
static ROLLBACK_AND_RELEASE_CALL: SqlScript = SqlScript::new(
    "durable_recorded_call_rollback_and_release_savepoint",
    "ROLLBACK TO SAVEPOINT perennial_recorded_call; RELEASE SAVEPOINT perennial_recorded_call",
);

/// The limit place of the run that a recorded send or start made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedLimit {
    Unlimited,
    HoldsPlace {
        run_limit_id: i32,
    },
    WaitingForPlace {
        run_limit_id: i32,
        wait_seq: i64,
    },
    ArrivesWhenDue {
        run_limit_id: i32,
        arrives_at_micros: i64,
    },
}

impl RecordedLimit {
    fn of_send(limit: SendLimitDisposition) -> Self {
        match limit {
            SendLimitDisposition::Unlimited => Self::Unlimited,
            SendLimitDisposition::HoldsPlace { run_limit_id, .. } => {
                Self::HoldsPlace { run_limit_id }
            }
            SendLimitDisposition::WaitingForPlace {
                run_limit_id,
                wait_seq,
            } => Self::WaitingForPlace {
                run_limit_id,
                wait_seq,
            },
            SendLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at,
            } => Self::ArrivesWhenDue {
                run_limit_id,
                arrives_at_micros: arrives_at.timestamp_micros(),
            },
        }
    }

    pub(super) fn of_start(limit: StartLimitDisposition) -> Self {
        match limit {
            StartLimitDisposition::Unlimited => Self::Unlimited,
            StartLimitDisposition::HoldsPlace { run_limit_id, .. } => {
                Self::HoldsPlace { run_limit_id }
            }
            StartLimitDisposition::WaitingForPlace {
                run_limit_id,
                wait_seq,
            } => Self::WaitingForPlace {
                run_limit_id,
                wait_seq,
            },
            StartLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at,
            } => Self::ArrivesWhenDue {
                run_limit_id,
                arrives_at_micros: arrives_at.timestamp_micros(),
            },
        }
    }
}

/// How long an ended run keeps its business key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeptUntil {
    Forever,
    Until { at_micros: i64 },
}

/// The run of a business key, as a recorded call found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplayedRunState {
    Open,
    Ended {
        end_kind: RunEndKind,
        kept: KeptUntil,
    },
}

impl ReplayedRunState {
    /// From the end and keep time of a replayed item; an open run has neither.
    fn of_replayed(end: ReplayedRunEnd, kept_until: Option<DateTime<Utc>>) -> Self {
        let kept = match kept_until {
            Some(at) => KeptUntil::Until {
                at_micros: at.timestamp_micros(),
            },
            None => KeptUntil::Forever,
        };
        match end {
            ReplayedRunEnd::NotEnded => Self::Open,
            ReplayedRunEnd::Ended(end_kind) => Self::Ended { end_kind, kept },
        }
    }
}

/// A recorded refusal of a send or a start: a cause that does not depend on
/// the deployment, so a replay gives the same answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedRunRefusal {
    /// Another request holds the business key.
    KeyConflict {
        key_digest: Uuid,
        existing_run_id: Uuid,
        existing: ReplayedRunState,
    },
    /// The key of a REFUSE run limit is full.
    RunLimitFull {
        run_limit_id: i32,
        /// The name of the limit, as it was when the call was refused.
        limit_name: String,
        limit_key_digest: Uuid,
        /// The most runs of one key that held a place at once when the
        /// refusal was recorded. A replay answers it, not the maximum of
        /// the limit now.
        max_open: i32,
    },
    /// The argument `field` of the call failed its check for `code`; `cause`
    /// is the text of the refusal. The code and the field are the ones that
    /// the conversion of the refusal gives on every other call path.
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
        cause: String,
    },
}

impl RecordedRunRefusal {
    const fn code(&self) -> RecordedRefusalCode {
        match self {
            Self::KeyConflict { .. } => RecordedRefusalCode::KeyConflict,
            Self::RunLimitFull { .. } => RecordedRefusalCode::RunLimitFull,
            Self::InvalidCall { .. } => RecordedRefusalCode::InputRefused,
        }
    }
}

/// The recorded answer of a recorded send.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedSend {
    Sent {
        task_run_id: Uuid,
        limit: RecordedLimit,
    },
    KeyReplayed {
        task_run_id: Uuid,
        run: ReplayedRunState,
    },
    Refused(RecordedRunRefusal),
}

/// The recorded answer of a recorded start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedStart {
    Started {
        workflow_run_id: Uuid,
        limit: RecordedLimit,
    },
    KeyReplayed {
        workflow_run_id: Uuid,
        run: ReplayedRunState,
    },
    Refused(RecordedRunRefusal),
}

/// The step of a recorded call: its number, kind, input digest and target text.
pub(super) struct NewRecordedStep {
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub input_digest: Uuid,
    pub target_text: String,
}

/// The step input digest of a send: the task, the plain input and the key
/// text. The options are not in it, as in the digest of a step: a deploy that
/// changes a retry policy, a priority or a retention is no other call.
fn send_digest(item: &TaskSendItem) -> Uuid {
    keyed_digest(
        DurableStepKind::Send,
        &item.task_name,
        &item.plain_input,
        item.once.as_ref(),
    )
}

/// The step input digest of a start: the workflow, the plain input and the key
/// text. Its version and its options are not in it, as in [`send_digest`].
pub(super) fn start_digest(item: &WorkflowStartItem) -> Uuid {
    keyed_digest(
        DurableStepKind::Start,
        &item.workflow_name,
        &item.plain_input,
        item.once.as_ref(),
    )
}

/// The digest of a recorded call to `name`. A call with no key has its own
/// mark, and the length of a key stands before its text, so no key and input
/// read as another key and input. Streams directly into SHA-256 without
/// copying `plain_input` into a temporary buffer.
fn keyed_digest(
    kind: DurableStepKind,
    name: &str,
    plain_input: &[u8],
    once: Option<&SendOnce>,
) -> Uuid {
    use sha2::{Digest, Sha256};

    let payload_len = match once {
        Some(once) => 1usize
            .saturating_add(8)
            .saturating_add(once.key.len())
            .saturating_add(plain_input.len()),
        None => 1usize.saturating_add(plain_input.len()),
    };
    let mut hasher = Sha256::new();
    hasher.update(crate::durable::replay::DURABLE_INPUT_DIGEST_DOMAIN);
    hasher.update(kind.to_db_code().to_be_bytes());
    let id_len = u32::try_from(name.len()).unwrap_or(u32::MAX);
    hasher.update(id_len.to_be_bytes());
    hasher.update(name.as_bytes());
    let val_len = u64::try_from(payload_len).unwrap_or(u64::MAX);
    hasher.update(val_len.to_be_bytes());
    match once {
        Some(once) => {
            hasher.update([1_u8]);
            let key_length = u64::try_from(once.key.len()).unwrap_or(u64::MAX);
            hasher.update(key_length.to_be_bytes());
            hasher.update(once.key.as_bytes());
        }
        None => hasher.update([0_u8]),
    }
    hasher.update(plain_input);
    let hash = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    Uuid::from_bytes(bytes)
}

/// The end of a call that meets a deployment cause: no step is written. A
/// value codec that failed can work at the next try, so the call is deferred.
/// Each other cause needs a deploy or an operator, so it quarantines the run.
/// Pure.
pub(super) fn deployment_cause_end(
    step_seq: i32,
    call: StepCallKind,
    deploy_code: DeployCode,
) -> DurableBodyError {
    if deploy_code == DeployCode::ValueCodecRefused {
        return DurableBodyError::CallDeferred {
            step_seq,
            cause: DeferredCallCause::ValueCodecRefused,
        };
    }
    DurableBodyError::Quarantine(QuarantineDetail::StepStartDeploymentProblem {
        step_seq,
        call,
        deploy_code,
    })
}

/// What a refused input of a recorded call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordedCallRefusal {
    /// The deployment is not ready: [`deployment_cause_end`] ends the call.
    DeploymentCause(DeployCode),
    /// The engine could not make the id of the new run (`ID_GENERATION_FAILED`:
    /// the clock of this worker is outside the range of an id). The call did
    /// nothing wrong, so it is deferred ([`id_generation_failed`]) and records
    /// nothing.
    IdGenerationFailed,
    /// The argument `field` failed its check for `code`: the step records the
    /// refusal.
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
    },
}

/// The kind of a refused input of the call `call`, by the conversion of the
/// error. Pure.
///
/// Panics (a defect, with the call and the cause): the conversion gives a
/// failure that is neither a deployment cause nor an invalid call. An error
/// that the core refuses before any statement has only those two.
pub(super) fn recorded_call_refusal_of<E: RefusalOf>(
    error: E,
    call: CallName,
) -> RecordedCallRefusal {
    match stored_refusal_code_of(error, call) {
        Ok(StoredRefusalCode::Deploy(code)) => RecordedCallRefusal::DeploymentCause(code),
        Ok(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::IdGenerationFailed,
            field: _,
        }) => RecordedCallRefusal::IdGenerationFailed,
        Ok(StoredRefusalCode::InvalidCall { code, field }) => {
            RecordedCallRefusal::InvalidCall { code, field }
        }
        Err(Failure::Defect(defect)) => defect.raise(),
        Err(Failure::Refused { kind, .. }) => PerennialDefect {
            subject: DefectSubject::Call(call),
            cause: DefectCause::RefusalOutsideCallContract { code: kind.code() },
        }
        .raise(),
    }
}

/// The deploy code of a refusal that a call names as a deployment cause.
///
/// Panics (a defect, with the step and the refusal): a deployment cause with
/// no deploy code.
pub(super) fn deployment_code_of<E: RefusalOf + std::fmt::Display>(
    step_seq: i32,
    call: CallName,
    refusal: E,
) -> DeployCode {
    let text = refusal.to_string();
    match recorded_call_refusal_of(refusal, call) {
        RecordedCallRefusal::DeploymentCause(code) => code,
        RecordedCallRefusal::IdGenerationFailed | RecordedCallRefusal::InvalidCall { .. } => {
            panic!("step {step_seq}: the deployment cause {text} has no deploy code")
        }
    }
}

/// The quarantine of a recorded send or start whose target is not registered:
/// no step is written, so an unblock after a deploy that registers the target
/// makes the call again.
pub(super) fn sent_run_not_in_definitions(
    step_seq: i32,
    call: SentCall,
    target: DetailTarget,
) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::SentRunNotInDefinitions {
        step_seq,
        call,
        target,
    })
}

// ---------------------------------------------------------------------------
// The calls
// ---------------------------------------------------------------------------

impl DurableContext {
    /// Sends a task run as a recorded call (step kind 18). The run is outside
    /// this run: its ending and stop steps never stop it.
    pub async fn send(&mut self, item: TaskSendItem) -> Result<RecordedSend, DurableBodyError> {
        let step = NewRecordedStep {
            step_seq: 0,
            kind: DurableStepKind::Send,
            input_digest: send_digest(&item),
            target_text: item.task_name.clone(),
        };
        let step_seq = match self
            .recorded_call(step.kind, &step.target_text, step.input_digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let step = NewRecordedStep { step_seq, ..step };
        let mut fresh = item;
        fresh.task_run_id = None;
        fresh.sent_at = None;
        let config = PrepareSendConfig {
            codec: Some(self.codec.as_ref()),
            stored_value_limit: self.stored_value_limit,
            sends_and_starts_enabled: true,
        };
        let recorded = match prepare_task_send(&fresh, &config) {
            Ok(prepared) => self.apply_recorded_send(&step, &prepared).await?,
            Err(refused) => {
                let refusal =
                    validation_refusal(step_seq, StepCallKind::Send, CallName::Send, refused);
                let recorded = RecordedSend::Refused(self.refused_before_the_call(refusal).await?);
                self.record_without_effect(&step, &recorded).await?;
                recorded
            }
        };
        Ok(recorded)
    }

    /// Starts a root workflow run as a recorded call (step kind 19). The run is
    /// a root of its own tree: this run's end does not reach it.
    pub async fn start(
        &mut self,
        item: WorkflowStartItem,
    ) -> Result<RecordedStart, DurableBodyError> {
        let step = NewRecordedStep {
            step_seq: 0,
            kind: DurableStepKind::Start,
            input_digest: start_digest(&item),
            target_text: item.workflow_name.clone(),
        };
        let step_seq = match self
            .recorded_call(step.kind, &step.target_text, step.input_digest)
            .await?
        {
            ReplayDecision::Replayed(row) => {
                return decode_record(row.step_seq, &self.replayed_record(&row)?)
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let step = NewRecordedStep { step_seq, ..step };
        match self.prepare_frontier_start(item) {
            Ok(prepared) => self.apply_recorded_start(&step, &prepared).await,
            Err(refused) => {
                let refusal =
                    validation_refusal(step_seq, StepCallKind::Start, CallName::Start, refused);
                let recorded = RecordedStart::Refused(self.refused_before_the_call(refusal).await?);
                self.record_without_effect(&step, &recorded).await?;
                Ok(recorded)
            }
        }
    }

    /// The refusal that a call records for an input that the core refused
    /// before any statement, or the error that ends the call unrecorded. The
    /// error is the refusal of the run instead when the run is not active, so
    /// such a run gives the same answer for a good and for a bad call.
    pub(super) async fn refused_before_the_call(
        &self,
        refusal: Result<RecordedRunRefusal, DurableBodyError>,
    ) -> Result<RecordedRunRefusal, DurableBodyError> {
        match refusal {
            Ok(recorded) => Ok(recorded),
            Err(unrecorded) => Err(self
                .refusal_on_an_active_run(unrecorded, StopCheck::BeforeTheCall)
                .await),
        }
    }

    /// Prepares a start with a run id that this frontier mints now.
    pub(super) fn prepare_frontier_start(
        &self,
        item: WorkflowStartItem,
    ) -> Result<
        PreparedWorkflowStart,
        perennial_core_store::workflow_engine::start::WorkflowStartValidationError,
    > {
        let mut fresh = item;
        fresh.workflow_run_id = None;
        fresh.started_at = None;
        let config = PrepareWorkflowStartConfig {
            codec: Some(self.codec.as_ref()),
            stored_value_limit: self.stored_value_limit,
            sends_and_starts_enabled: true,
        };
        prepare_workflow_start(&fresh, &config)
    }

    /// Records a refused call that has no effect: the step ended failed.
    pub(super) async fn record_without_effect<T: Serialize>(
        &mut self,
        step: &NewRecordedStep,
        recorded: &T,
    ) -> Result<(), DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        let _run = self.fence_with_run_locks(&mut tx, &[], deadline).await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        let write = RecordedStepWrite {
            step_seq: step.step_seq,
            kind: step.kind,
            task_run_id: None,
            target_workflow_run_id: None,
            input_digest: step.input_digest,
            target_text: step.target_text.clone(),
            now: db_now,
            outcome: RecordedOutcome::Refused {
                code: RecordedRefusalCode::InputRefused,
                detail: encode_record(recorded)?,
            },
        };
        self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
            .await
    }

    async fn apply_recorded_send(
        &mut self,
        step: &NewRecordedStep,
        prepared: &perennial_core_store::history::enqueue::PreparedTaskSend,
    ) -> Result<RecordedSend, DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        let _run = self.fence_with_run_locks(&mut tx, &[], deadline).await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        let lineage = [Some(SendTaskLineage::SentByDurableRun(
            DurableSendLineage {
                sent_by_workflow_run_id: self.wake_up.workflow_run_id(),
                sent_by_step_seq: step.step_seq,
            },
        ))];
        open_call_savepoint(&mut tx, self, deadline).await?;
        let applied = apply_send_items_with_lineage_on_tx(
            &mut tx,
            self.log,
            std::slice::from_ref(prepared),
            Some(&lineage),
            SendMode::Repeat,
            CallLock::NotAsked,
            deadline,
        )
        .await;
        let recorded = match applied {
            Ok(applied) => {
                let answer = send_answer(applied.answer.items.first())?;
                release_call(&mut tx, self, deadline).await?;
                answer
            }
            Err(error) => {
                let refusal = send_refusal(step.step_seq, error)?;
                roll_back_call(&mut tx, self, deadline).await?;
                RecordedSend::Refused(refusal)
            }
        };
        let (task_run_id, outcome) = match &recorded {
            RecordedSend::Sent { task_run_id, .. }
            | RecordedSend::KeyReplayed { task_run_id, .. } => (
                Some(*task_run_id),
                RecordedOutcome::Completed(encode_record(&recorded)?),
            ),
            RecordedSend::Refused(refusal) => (
                None,
                RecordedOutcome::Refused {
                    code: refusal.code(),
                    detail: encode_record(&recorded)?,
                },
            ),
        };
        let write = RecordedStepWrite {
            step_seq: step.step_seq,
            kind: step.kind,
            task_run_id,
            target_workflow_run_id: None,
            input_digest: step.input_digest,
            target_text: step.target_text.clone(),
            now: db_now,
            outcome,
        };
        self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }

    async fn apply_recorded_start(
        &mut self,
        step: &NewRecordedStep,
        prepared: &PreparedWorkflowStart,
    ) -> Result<RecordedStart, DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        let mut conn = self
            .database
            .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
            .await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        let _run = self.fence_with_run_locks(&mut tx, &[], deadline).await?;
        let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
        let lineage = StartLineage::StartedByDurableRun {
            started_by_workflow_run_id: self.wake_up.workflow_run_id(),
            started_by_step_seq: step.step_seq,
        };
        open_call_savepoint(&mut tx, self, deadline).await?;
        let applied = apply_start_items_with_lineage_on_tx(
            &mut tx,
            self.log,
            std::slice::from_ref(prepared),
            lineage,
            StartMode::Repeat,
            deadline,
        )
        .await;
        let recorded = match applied {
            Ok(applied) => {
                let answer = start_answer(applied.answer.items.first())?;
                release_call(&mut tx, self, deadline).await?;
                answer
            }
            Err(error) => {
                let refusal = start_refusal(step.step_seq, SentCall::Start, error)?;
                roll_back_call(&mut tx, self, deadline).await?;
                RecordedStart::Refused(refusal)
            }
        };
        let write = start_step_write(step, &recorded, db_now)?;
        self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
            .await?;
        Ok(recorded)
    }
}

fn start_step_write(
    step: &NewRecordedStep,
    recorded: &RecordedStart,
    now: DateTime<Utc>,
) -> Result<RecordedStepWrite, DurableBodyError> {
    let (target, outcome) = match recorded {
        RecordedStart::Started {
            workflow_run_id, ..
        }
        | RecordedStart::KeyReplayed {
            workflow_run_id, ..
        } => (
            Some(*workflow_run_id),
            RecordedOutcome::Completed(encode_record(recorded)?),
        ),
        RecordedStart::Refused(refusal) => (
            None,
            RecordedOutcome::Refused {
                code: refusal.code(),
                detail: encode_record(recorded)?,
            },
        ),
    };
    Ok(RecordedStepWrite {
        step_seq: step.step_seq,
        kind: step.kind,
        task_run_id: None,
        target_workflow_run_id: target,
        input_digest: step.input_digest,
        target_text: step.target_text.clone(),
        now,
        outcome,
    })
}

/// Opens the savepoint of a call's apply.
pub(super) async fn open_call_savepoint(
    tx: &mut Transaction<'_>,
    ctx: &DurableContext,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    ctx.log.log_script(&SAVEPOINT_CALL);
    tx.run_script(&SAVEPOINT_CALL, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// An applied call keeps its rows and closes its savepoint, so the writes
/// after it run in the top transaction.
pub(super) async fn release_call(
    tx: &mut Transaction<'_>,
    ctx: &DurableContext,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    ctx.log.log_script(&RELEASE_CALL);
    tx.run_script(&RELEASE_CALL, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// A refused call wrote nothing that stays: its partial rows roll back to the
/// savepoint, which then closes, so the writes after it run in the top
/// transaction.
pub(super) async fn roll_back_call(
    tx: &mut Transaction<'_>,
    ctx: &DurableContext,
    deadline: WorkDeadline,
) -> Result<(), DurableBodyError> {
    ctx.log.log_script(&ROLLBACK_AND_RELEASE_CALL);
    tx.rollback_to_savepoint(&ROLLBACK_AND_RELEASE_CALL, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

fn send_answer(item: Option<&SendItemOutcome>) -> Result<RecordedSend, DurableBodyError> {
    match item {
        Some(SendItemOutcome::Sent {
            task_run_id, limit, ..
        }) => Ok(RecordedSend::Sent {
            task_run_id: *task_run_id,
            limit: RecordedLimit::of_send(*limit),
        }),
        Some(SendItemOutcome::Replayed {
            task_run_id,
            end_kind,
            kept_until,
        }) => Ok(RecordedSend::KeyReplayed {
            task_run_id: *task_run_id,
            run: ReplayedRunState::of_replayed(*end_kind, *kept_until),
        }),
        None => Err(
            ContractBreach::impossible("the answer of a recorded send", "it has no item").into(),
        ),
    }
}

fn start_answer(
    item: Option<&StartWorkflowItemOutcome>,
) -> Result<RecordedStart, DurableBodyError> {
    match item {
        Some(StartWorkflowItemOutcome::Started {
            workflow_run_id,
            limit,
            ..
        }) => Ok(RecordedStart::Started {
            workflow_run_id: *workflow_run_id,
            limit: RecordedLimit::of_start(*limit),
        }),
        Some(StartWorkflowItemOutcome::Replayed {
            workflow_run_id,
            end_kind,
            kept_until,
        }) => Ok(RecordedStart::KeyReplayed {
            workflow_run_id: *workflow_run_id,
            run: ReplayedRunState::of_replayed(*end_kind, *kept_until),
        }),
        None => Err(
            ContractBreach::impossible("the answer of a recorded start", "it has no item").into(),
        ),
    }
}

/// The recorded refusal of an argument that the core refused, with the code
/// and the field of its conversion at the call `call`, or the error that ends
/// the call unrecorded: a deployment cause ([`deployment_cause_end`]) and a new
/// id that the engine could not make ([`id_generation_failed`]). Pure.
///
/// Panics: as [`recorded_call_refusal_of`].
pub(super) fn validation_refusal<E: RefusalOf + std::fmt::Display>(
    step_seq: i32,
    step_call: StepCallKind,
    call: CallName,
    refused: E,
) -> Result<RecordedRunRefusal, DurableBodyError> {
    let cause = refused.to_string();
    match recorded_call_refusal_of(refused, call) {
        RecordedCallRefusal::DeploymentCause(code) => {
            Err(deployment_cause_end(step_seq, step_call, code))
        }
        RecordedCallRefusal::IdGenerationFailed => Err(id_generation_failed(step_seq)),
        RecordedCallRefusal::InvalidCall { code, field } => {
            Ok(RecordedRunRefusal::InvalidCall { code, field, cause })
        }
    }
}

/// The end of a call whose new run id the engine could not make: the call is
/// deferred, and a later wake-up makes it again. Pure.
fn id_generation_failed(step_seq: i32) -> DurableBodyError {
    DurableBodyError::CallDeferred {
        step_seq,
        cause: DeferredCallCause::IdGenerationFailed,
    }
}

/// The end of a call whose id range is not open: the call is deferred, and the
/// wake-up makes it again when the range opens.
fn id_range_not_open(
    step_seq: i32,
    retention_class_id: i16,
    range_id: Option<i32>,
) -> DurableBodyError {
    DurableBodyError::CallDeferred {
        step_seq,
        cause: DeferredCallCause::IdRangeNotOpen {
            retention_class_id,
            range_id,
        },
    }
}

/// The recorded refusal of a full run limit: the id, the name and the key of
/// the limit, and the maximum in force when the call was refused.
///
/// Panics (a defect, with the limit): a `max_open` above `i32::MAX`. The
/// broker reads it from the `i32` column of the limit row, so it always fits.
fn recorded_run_limit_full(
    run_limit_id: i32,
    limit_name: String,
    limit_key_digest: Uuid,
    max_open: u32,
) -> RecordedRunRefusal {
    let Ok(max_open) = i32::try_from(max_open) else {
        panic!("run limit {run_limit_id} ({limit_name}): max_open {max_open} does not fit the i32 that the broker read it from")
    };
    RecordedRunRefusal::RunLimitFull {
        run_limit_id,
        limit_name,
        limit_key_digest,
        max_open,
    }
}

/// The recorded refusal of a send, or the error that ends the call unrecorded:
/// a deployment cause quarantines the run, a range that is not open defers the
/// call, and a failure of the database or a defect ends the wake-up.
fn send_refusal(
    step_seq: i32,
    error: SendTaskError,
) -> Result<RecordedRunRefusal, DurableBodyError> {
    match error {
        SendTaskError::KeyConflict {
            key_digest,
            existing_task_run_id,
            existing_end_kind,
            kept_until,
            ..
        } => Ok(RecordedRunRefusal::KeyConflict {
            key_digest,
            existing_run_id: existing_task_run_id,
            existing: ReplayedRunState::of_replayed(existing_end_kind, kept_until),
        }),
        SendTaskError::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
            ..
        } => Ok(recorded_run_limit_full(
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        )),
        SendTaskError::IdRangeNotOpen {
            retention_class_id,
            range_id,
            ..
        } => Err(id_range_not_open(step_seq, retention_class_id, range_id)),
        SendTaskError::Validation(refused) => {
            validation_refusal(step_seq, StepCallKind::Send, CallName::Send, refused)
        }
        refused @ (SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::DeadlineOverMaximum { .. }) => {
            validation_refusal(step_seq, StepCallKind::Send, CallName::Send, refused)
        }
        SendTaskError::TaskNotRegistered { task_name, .. } => Err(sent_run_not_in_definitions(
            step_seq,
            SentCall::Send,
            DetailTarget::task(&task_name),
        )),
        deployment @ (SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ValueOverRegisteredLimit { .. }
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::QueueNotServedForTaskMode { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }) => Err(deployment_cause_end(
            step_seq,
            StepCallKind::Send,
            deployment_code_of(step_seq, CallName::Send, deployment),
        )),
        SendTaskError::OutcomeUnknown { source, .. } => Err(BrokerError::from(source).into()),
        SendTaskError::Broker(broker) => Err(broker.into()),
        SendTaskError::TaskRunIdConflict { task_run_id } => {
            let run = format!("task run {task_run_id}, which step {step_seq} sends,");
            Err(ContractBreach::impossible(run, "it exists before its send").into())
        }
    }
}

/// The quarantine of a recorded start (or the start of a signal-or-start) of a
/// workflow version that is not registered. Pure.
fn start_target_not_registered(
    step_seq: i32,
    call: SentCall,
    workflow_name: &str,
    version: Option<i16>,
) -> DurableBodyError {
    let target = match version {
        Some(version) => DetailTarget::workflow_version(workflow_name, version),
        None => DetailTarget::workflow(workflow_name),
    };
    sent_run_not_in_definitions(step_seq, call, target)
}

/// The step call of a sent call. Pure.
pub(super) const fn step_call_of(call: SentCall) -> StepCallKind {
    match call {
        SentCall::Send => StepCallKind::Send,
        SentCall::Start => StepCallKind::Start,
        SentCall::SignalOrStart => StepCallKind::SignalOrStart,
    }
}

/// The end of a recorded start that met another deployment cause. Pure.
fn start_deployment_end(
    step_seq: i32,
    call: SentCall,
    deployment: StartWorkflowError,
) -> DurableBodyError {
    deployment_cause_end(
        step_seq,
        step_call_of(call),
        deployment_code_of(step_seq, CallName::Start, deployment),
    )
}

/// The recorded refusal of a start, or the error that ends the call unrecorded
/// (as [`send_refusal`]).
pub(super) fn start_refusal(
    step_seq: i32,
    call: SentCall,
    error: StartWorkflowError,
) -> Result<RecordedRunRefusal, DurableBodyError> {
    match error {
        StartWorkflowError::KeyConflict {
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
            ..
        } => Ok(RecordedRunRefusal::KeyConflict {
            key_digest,
            existing_run_id: existing_workflow_run_id,
            existing: ReplayedRunState::of_replayed(existing_end_kind, kept_until),
        }),
        StartWorkflowError::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
            ..
        } => Ok(recorded_run_limit_full(
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        )),
        StartWorkflowError::IdRangeNotOpen {
            retention_class_id,
            range_id,
            ..
        } => Err(id_range_not_open(step_seq, retention_class_id, range_id)),
        StartWorkflowError::Validation(refused) => {
            validation_refusal(step_seq, step_call_of(call), CallName::Start, refused)
        }
        refused @ (StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::DueTimeOverMaximum { .. }
        | StartWorkflowError::DeadlineOverMaximum { .. }) => {
            validation_refusal(step_seq, step_call_of(call), CallName::Start, refused)
        }
        StartWorkflowError::WorkflowVersionNotRegistered {
            workflow_name,
            version,
            ..
        } => Err(start_target_not_registered(
            step_seq,
            call,
            &workflow_name,
            version,
        )),
        deployment @ (StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::ValueOverRegisteredLimit { .. }
        | StartWorkflowError::BatchTooLarge { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::RetentionClassNotRegistered { .. }
        | StartWorkflowError::WakeUpRouteNotRegistered { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }) => {
            Err(start_deployment_end(step_seq, call, deployment))
        }
        StartWorkflowError::OutcomeUnknown { source, .. } => Err(BrokerError::from(source).into()),
        StartWorkflowError::Broker(broker) => Err(broker.into()),
        StartWorkflowError::WorkflowRunIdConflict { workflow_run_id } => {
            let run = format!("workflow run {workflow_run_id}, which step {step_seq} starts,");
            Err(ContractBreach::impossible(run, "it exists before its start").into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::refusal::RefusalCode;
    use perennial_core_store::history::enqueue::SendValidationError;
    use perennial_core_store::history::identity::uuid7::Uuid7Error;
    use perennial_core_store::workflow_engine::signals::SignalOrStartError;
    use perennial_core_store::workflow_engine::start::WorkflowStartValidationError;

    /// The clock of a test process cannot leave the range of an id, so this
    /// test gives the refusal of the id to the function that every recorded
    /// send, start and signal-or-start calls with the refusal of its input.
    #[test]
    fn a_new_run_id_that_the_engine_cannot_make_defers_the_call_and_records_nothing() {
        let sent = validation_refusal(
            4,
            StepCallKind::Send,
            CallName::Send,
            SendValidationError::IdGenerationFailed(Uuid7Error::ClockOutOfRange),
        );
        assert!(
            matches!(
                sent,
                Err(DurableBodyError::CallDeferred {
                    step_seq: 4,
                    cause: DeferredCallCause::IdGenerationFailed,
                })
            ),
            "{sent:?}"
        );
        let started = validation_refusal(
            5,
            StepCallKind::Start,
            CallName::Start,
            WorkflowStartValidationError::IdGenerationFailed(Uuid7Error::ClockOutOfRange),
        );
        assert!(
            matches!(
                started,
                Err(DurableBodyError::CallDeferred {
                    step_seq: 5,
                    cause: DeferredCallCause::IdGenerationFailed,
                })
            ),
            "{started:?}"
        );
    }

    #[test]
    fn a_refused_argument_is_recorded_with_the_code_and_the_field_of_its_conversion() {
        let refused = SendValidationError::InvalidQueueName {
            name: String::new(),
        };
        let cause = refused.to_string();
        let recorded = validation_refusal(2, StepCallKind::Send, CallName::Send, refused);
        assert!(
            matches!(
                &recorded,
                Ok(RecordedRunRefusal::InvalidCall {
                    code: InvalidCallCode::QueueNameInvalid,
                    field: CallField::Queue,
                    cause: text,
                }) if *text == cause
            ),
            "{recorded:?}"
        );
    }

    /// A refusal that the core gives before any statement is a deployment
    /// cause or an invalid call. Any other failure is a defect of the call: it
    /// is raised with the call and the code, and nothing is recorded.
    #[test]
    fn a_refusal_that_is_no_deployment_cause_and_no_invalid_call_is_a_defect_of_the_call() {
        let raised = std::panic::catch_unwind(|| {
            recorded_call_refusal_of(
                SignalOrStartError::KeyMovedDuringCall { tries: 3 },
                CallName::SignalOrStart,
            )
        });
        let payload = raised.expect_err("the refusal is a defect");
        let defect = payload
            .downcast::<PerennialDefect>()
            .expect("the panic carries a PerennialDefect");
        assert_eq!(
            *defect,
            PerennialDefect {
                subject: DefectSubject::Call(CallName::SignalOrStart),
                cause: DefectCause::RefusalOutsideCallContract {
                    code: RefusalCode::KeyMovedDuringCall,
                },
            }
        );
    }

    fn keyed(key: &str, input: &[u8]) -> WorkflowStartItem {
        let mut item = WorkflowStartItem::new("orders.flow", Some(1), 1, input.to_vec());
        item.once = Some(SendOnce::new(key, 60).expect("a key"));
        item
    }

    #[test]
    fn the_digest_of_a_recorded_send_is_its_stored_value() {
        // The value is computed outside this crate, from the form that the function documents. A stored digest must not change.
        let digest = |once: Option<&SendOnce>| {
            keyed_digest(
                DurableStepKind::Send,
                "orders.charge",
                b"{\"order\":7}",
                once,
            )
            .to_string()
        };
        let once = SendOnce::new("order-7", 60).expect("a key");
        assert_eq!(digest(Some(&once)), "87c6e050-92f5-b260-bb7b-3751c971e18c");
        assert_eq!(digest(None), "02479600-785e-046f-8e06-52faef327134");
    }

    #[test]
    fn the_digest_of_a_start_holds_its_name_its_input_and_its_key_and_no_option() {
        let base = keyed("k", b"1");
        let after_a_deploy = WorkflowStartItem {
            version: Some(2),
            priority_override: Some(7),
            retention_class_id: 9,
            ..base.clone()
        };
        assert_eq!(start_digest(&base), start_digest(&after_a_deploy));
        let without_key = WorkflowStartItem::new("orders.flow", Some(1), 1, b"1".to_vec());
        for other in [
            without_key,
            keyed("l", b"1"),
            keyed("k", b"2"),
            WorkflowStartItem {
                workflow_name: "refunds.flow".to_owned(),
                ..base.clone()
            },
        ] {
            assert_ne!(start_digest(&base), start_digest(&other), "{other:?}");
        }
        assert_ne!(
            start_digest(&keyed("a", b"b1")),
            start_digest(&keyed("ab", b"1")),
            "the key and the input do not run together"
        );
    }

    #[test]
    fn keyed_digest_streams_with_zero_heap_allocs_and_matches_buffered_digest() {
        use crate::durable::replay::compute_durable_input_digest;
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let plain_input = vec![b'z'; 131_072];
        let once = SendOnce::new("idempotency-key-42", 60).expect("key");

        let mut expected_buf = Vec::with_capacity(1 + 8 + once.key.len() + plain_input.len());
        expected_buf.push(1);
        expected_buf.extend_from_slice(&(once.key.len() as u64).to_be_bytes());
        expected_buf.extend_from_slice(once.key.as_bytes());
        expected_buf.extend_from_slice(&plain_input);
        let expected_keyed =
            compute_durable_input_digest(DurableStepKind::Send, "orders.task", &expected_buf);

        let mut expected_unkeyed_buf = Vec::with_capacity(1 + plain_input.len());
        expected_unkeyed_buf.push(0);
        expected_unkeyed_buf.extend_from_slice(&plain_input);
        let expected_unkeyed = compute_durable_input_digest(
            DurableStepKind::Start,
            "orders.flow",
            &expected_unkeyed_buf,
        );

        let before = alloc_count_of_this_thread();
        let actual_keyed = keyed_digest(
            DurableStepKind::Send,
            "orders.task",
            &plain_input,
            Some(&once),
        );
        let actual_unkeyed =
            keyed_digest(DurableStepKind::Start, "orders.flow", &plain_input, None);
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(actual_keyed, expected_keyed);
        assert_eq!(actual_unkeyed, expected_unkeyed);
        assert_eq!(
            allocs, 0,
            "streaming keyed_digest on 128 KiB input must make 0 heap allocs, got {allocs}"
        );
    }
}
