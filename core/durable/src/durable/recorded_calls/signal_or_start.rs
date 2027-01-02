//! The recorded signal-or-start (step kind 12): signal the open run of a key,
//! or start a root run with the key and the signal, as one recorded call.
//!
//! The key's run is a lock target that the frontier knows only from the key
//! row. So each try reads the key row with no lock, takes the run row lock and
//! lock X of this run with lock X of the key's run in ascending key, then the
//! signal-or-start path takes the locks of a start and locks the key row. A
//! key that moved since the read rolls the whole try back; after
//! `SIGNAL_OR_START_TRIES` tries the call is deferred unrecorded to the next
//! wake-up.
//!
//! The call applies under a savepoint after the run locks: a refusal can come
//! after the start wrote its key row or its run, so a refused call rolls back
//! to the savepoint, and only the step with its refusal commits.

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

use super::send_start::{
    open_call_savepoint, release_call, roll_back_call, start_digest, start_refusal,
    validation_refusal, NewRecordedStep, RecordedLimit, RecordedRunRefusal,
};
use super::{
    decode_record, encode_record, signal_digest, signal_send_failure, RecordedOutcome,
    RecordedRefusalCode, RecordedStepWrite, RECORDED_CALL_CHECKOUT,
};
use crate::durable::frontier::DurableContext;
use crate::durable::replay::{compute_durable_input_digest, ReplayDecision};
use crate::durable::{DeferredCallCause, DurableBodyError};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use perennial_core_db::db::{IsolationLevel, Transaction, WorkDeadline};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::defaults::SIGNAL_OR_START_TRIES;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::CallField;
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::quarantine::{SentCall, StepCallKind};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal_or_start, read_key_unlocked_in, signal_or_start_by_read_in_tx, RunLockMode,
    SentSignalRef, SignalDedup, SignalDelivery, SignalMatchKey, SignalOrStartAnswer,
    SignalOrStartError, SignalOrStartRefusal, SignalOrStartRequest, SignalOrStartTry,
    SignalRefusal, SignalSendAnswer, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{PreparedWorkflowStart, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::StartWorkflowError;
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// One recorded signal-or-start call, as the durable function gives it. The
/// start must carry its key (`once`); the frontier mints the new run's id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableSignalOrStartRequest {
    pub start: WorkflowStartItem,
    pub signal_name: String,
    /// The plain canonical signal payload.
    pub payload: Vec<u8>,
    pub match_key: SignalMatchKey,
    pub dedup: SignalDedup,
}

/// A recorded refusal of the start half of a signal-or-start. It names no key
/// conflict: a start that meets a taken key looks at the key again, and the
/// open run of the key gets the signal. An argument of the signal that the
/// core refuses before the call (its name, its match key, its dedup key, a
/// start with no key) is recorded here too.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedStartWithSignalRefusal {
    /// The key of a REFUSE run limit is full. The facts are those of
    /// [`RecordedRunRefusal::RunLimitFull`].
    RunLimitFull {
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
        max_open: i32,
    },
    /// An argument of the call failed its check. The facts are those of
    /// [`RecordedRunRefusal::InvalidCall`].
    InvalidCall {
        code: InvalidCallCode,
        field: CallField,
        cause: String,
    },
}

/// A recorded refusal of a signal-or-start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedSignalOrStartRefusal {
    /// The key's run is ending.
    KeyRunEnding { workflow_run_id: Uuid },
    /// The key's run ended and its key window has not passed.
    KeyRunEndedInsideWindow {
        workflow_run_id: Uuid,
        window_ends_at: Option<DateTime<Utc>>,
    },
    /// The open run of the key refused the signal.
    Signal(SignalRefusal),
    /// The start refused: a full key of a REFUSE limit, or a refused input.
    Start(RecordedStartWithSignalRefusal),
}

/// The recorded answer of a signal-or-start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordedSignalOrStart {
    /// A new run started with the key, and the signal waits in its inbox.
    StartedWithSignal {
        workflow_run_id: Uuid,
        signal_seq: i64,
        /// Whether an open wait took the signal or it waits in the buffer.
        delivery: SignalDelivery,
        /// The signals of this name that the matching leaves without a wait
        /// after this one, this one counted.
        buffered: u32,
        limit: RecordedLimit,
        sent: SentSignalRef,
    },
    /// The key's open run took the signal.
    SignaledOpenRun {
        workflow_run_id: Uuid,
        answer: SignalSendAnswer,
        sent: SentSignalRef,
    },
    Refused(RecordedSignalOrStartRefusal),
}

impl RecordedSignalOrStart {
    /// The run that the step names: the started or signalled run; none for a refusal.
    const fn target(&self) -> Option<Uuid> {
        match self {
            Self::StartedWithSignal {
                workflow_run_id, ..
            }
            | Self::SignaledOpenRun {
                workflow_run_id, ..
            } => Some(*workflow_run_id),
            Self::Refused(_) => None,
        }
    }
}

const fn refusal_code(refusal: &RecordedSignalOrStartRefusal) -> RecordedRefusalCode {
    match refusal {
        RecordedSignalOrStartRefusal::KeyRunEnding { .. } => RecordedRefusalCode::KeyRunEnding,
        RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow { .. } => {
            RecordedRefusalCode::KeyRunEndedInsideWindow
        }
        RecordedSignalOrStartRefusal::Signal(_) => RecordedRefusalCode::SignalRefused,
        RecordedSignalOrStartRefusal::Start(RecordedStartWithSignalRefusal::RunLimitFull {
            ..
        }) => RecordedRefusalCode::RunLimitFull,
        RecordedSignalOrStartRefusal::Start(RecordedStartWithSignalRefusal::InvalidCall {
            ..
        }) => RecordedRefusalCode::InputRefused,
    }
}

/// The step input digest: the start's digest and the signal's digest form.
fn signal_or_start_digest(request: &DurableSignalOrStartRequest) -> Result<Uuid, DurableBodyError> {
    let signal = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: Uuid::nil(),
            retention_class_id: request.start.retention_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            request.start.workflow_name.clone(),
        ),
        signal_name: request.signal_name.clone(),
        payload: request.payload.clone(),
        match_key: request.match_key.clone(),
        dedup: request.dedup.clone(),
        request_id: Uuid::nil(),
    };
    let mut bytes = start_digest(&request.start).as_bytes().to_vec();
    bytes.extend_from_slice(signal_digest(&signal)?.as_bytes());
    Ok(compute_durable_input_digest(
        DurableStepKind::SignalOrStart,
        &request.start.workflow_name,
        &bytes,
    ))
}

impl DurableContext {
    /// Signals the open run of the start's key, or starts a root run with the
    /// key and the signal, as a recorded call (step kind 12).
    pub async fn signal_or_start(
        &mut self,
        request: DurableSignalOrStartRequest,
    ) -> Result<RecordedSignalOrStart, DurableBodyError> {
        let step = NewRecordedStep {
            step_seq: 0,
            kind: DurableStepKind::SignalOrStart,
            input_digest: signal_or_start_digest(&request)?,
            target_text: request.start.workflow_name.clone(),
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
        let start = match self.prepare_frontier_start(request.start) {
            Ok(start) => start,
            Err(refused) => {
                let refusal = validation_refusal(
                    step_seq,
                    StepCallKind::SignalOrStart,
                    CallName::Start,
                    refused,
                );
                return self.refuse_input(&step, refusal).await;
            }
        };
        let call = SignalOrStartRequest {
            start,
            signal_name: request.signal_name,
            payload: request.payload,
            match_key: request.match_key,
            dedup: request.dedup,
        };
        let sender = SignalSender::DurableRun {
            workflow_run_id: self.wake_up.workflow_run_id(),
            step_seq,
        };
        let prepared = match prepare_signal_or_start(call, sender) {
            Ok(prepared) => prepared,
            Err(refused) => {
                let refusal = validation_refusal(
                    step_seq,
                    StepCallKind::SignalOrStart,
                    CallName::SignalOrStart,
                    refused,
                );
                return self.refuse_input(&step, refusal).await;
            }
        };
        self.apply_signal_or_start_tries(&step, &prepared).await
    }

    /// A refused input: the error that ends the call unrecorded
    /// ([`validation_refusal`]), or the invalid call that the step records
    /// failed.
    async fn refuse_input(
        &mut self,
        step: &NewRecordedStep,
        refusal: Result<RecordedRunRefusal, DurableBodyError>,
    ) -> Result<RecordedSignalOrStart, DurableBodyError> {
        let refusal = start_half_refusal(self.refused_before_the_call(refusal).await?)?;
        let recorded = RecordedSignalOrStart::Refused(RecordedSignalOrStartRefusal::Start(refusal));
        self.record_without_effect(step, &recorded).await?;
        Ok(recorded)
    }

    async fn apply_signal_or_start_tries(
        &mut self,
        step: &NewRecordedStep,
        prepared: &perennial_core_store::workflow_engine::signals::PreparedSignalOrStart,
    ) -> Result<RecordedSignalOrStart, DurableBodyError> {
        let _phase = self.phase.enter(WakeUpPhase::PerennialDbCall);
        let deadline = self.database.work_deadline();
        for _try in 0..SIGNAL_OR_START_TRIES {
            let mut conn = self
                .database
                .for_a_transaction(&RECORDED_CALL_CHECKOUT, deadline)
                .await?;
            let mut tx = conn
                .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
                .await?;
            let attempt = self
                .signal_or_start_try(&mut tx, step, prepared, deadline)
                .await?;
            match attempt {
                Some(recorded) => {
                    let now = attempt_now(&mut tx, self, deadline).await?;
                    let write = signal_or_start_write(step, &recorded, now)?;
                    self.finish_recorded_call(tx, write, super::NoticesOfCall::CanBeOwed, deadline)
                        .await?;
                    return Ok(recorded);
                }
                None => tx.roll_back(deadline).await?,
            }
        }
        Err(DurableBodyError::CallDeferred {
            step_seq: step.step_seq,
            cause: DeferredCallCause::KeyMovedDuringCall {
                tries: SIGNAL_OR_START_TRIES,
            },
        })
    }

    /// One try under the locks: the recorded answer, or `None` when the key
    /// moved. A refused call leaves no row of its apply.
    async fn signal_or_start_try(
        &self,
        tx: &mut Transaction<'_>,
        step: &NewRecordedStep,
        prepared: &perennial_core_store::workflow_engine::signals::PreparedSignalOrStart,
        deadline: WorkDeadline,
    ) -> Result<Option<RecordedSignalOrStart>, DurableBodyError> {
        let read = read_key_unlocked_in(tx, self.log, prepared.key_digest, deadline)
            .await
            .map_err(|error| signal_or_start_failure(step.step_seq, error))?;
        let others: Vec<(Uuid, RunLockMode)> = read
            .run()
            .into_iter()
            .map(|run| (run, RunLockMode::Exclusive))
            .collect();
        let _run = self.fence_with_run_locks(tx, &others, deadline).await?;
        open_call_savepoint(tx, self, deadline).await?;
        let codec: &dyn ValueCodec = self.codec.as_ref();
        let tried =
            signal_or_start_by_read_in_tx(tx, self.log, Some(codec), prepared, read, deadline)
                .await;
        let refused = match tried {
            Ok(SignalOrStartTry::KeyMoved) => return Ok(None),
            Ok(
                SignalOrStartTry::Written(answer) | SignalOrStartTry::NothingWritten(Ok(answer)),
            ) => {
                release_call(tx, self, deadline).await?;
                let dedup_digest = prepared.signal.dedup_digest();
                return recorded_answer(answer, &prepared.start, dedup_digest).map(Some);
            }
            Ok(SignalOrStartTry::NothingWritten(Err(refusal))) => {
                RecordedSignalOrStart::Refused(recorded_refusal(refusal))
            }
            Err(error) => signal_or_start_failure_recorded(step.step_seq, error)?,
        };
        roll_back_call(tx, self, deadline).await?;
        Ok(Some(refused))
    }
}

async fn attempt_now(
    tx: &mut Transaction<'_>,
    ctx: &DurableContext,
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, DurableBodyError> {
    let (db_now, _) = read_clock_and_stored_value_limit_in(tx, ctx.log, deadline).await?;
    Ok(db_now)
}

/// The recorded answer; `sent` names the signal for a reply wait.
///
/// Errors: [`ContractBreach`] for the answer of an earlier copy. The record and
/// the write of the call commit together, so a call with no record has no copy.
fn recorded_answer(
    answer: SignalOrStartAnswer,
    start: &PreparedWorkflowStart,
    dedup_digest: Uuid,
) -> Result<RecordedSignalOrStart, DurableBodyError> {
    let sent = |workflow_run_id: Uuid, retention_class_id: i16| SentSignalRef {
        receiver: WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        },
        dedup_digest,
    };
    let recorded = match answer {
        SignalOrStartAnswer::StartedWithSignal {
            workflow_run_id,
            signal_seq,
            delivery,
            buffered,
            limit,
            ..
        } => RecordedSignalOrStart::StartedWithSignal {
            workflow_run_id,
            signal_seq,
            delivery,
            buffered,
            limit: RecordedLimit::of_start(limit),
            sent: sent(workflow_run_id, start.retention_class_id),
        },
        SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id,
            retention_class_id,
            signal,
        } => RecordedSignalOrStart::SignaledOpenRun {
            workflow_run_id,
            answer: signal,
            sent: sent(workflow_run_id, retention_class_id),
        },
        SignalOrStartAnswer::StartedByEarlierCopy {
            workflow_run_id, ..
        } => {
            return Err(ContractBreach::impossible(
                format!("workflow run {workflow_run_id}"),
                "an earlier copy of a recorded call started it, and the call has no record",
            )
            .into());
        }
    };
    Ok(recorded)
}

fn recorded_refusal(refusal: SignalOrStartRefusal) -> RecordedSignalOrStartRefusal {
    match refusal {
        SignalOrStartRefusal::KeyRunEnding { workflow_run_id } => {
            RecordedSignalOrStartRefusal::KeyRunEnding { workflow_run_id }
        }
        SignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        } => RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        },
        SignalOrStartRefusal::Signal { refusal, .. } => {
            RecordedSignalOrStartRefusal::Signal(refusal)
        }
    }
}

/// The refusal of the start half that the step records.
///
/// Errors: a key conflict is a breach of the contract of the call, which looks at
/// a taken key again.
fn start_half_refusal(
    refusal: RecordedRunRefusal,
) -> Result<RecordedStartWithSignalRefusal, DurableBodyError> {
    match refusal {
        RecordedRunRefusal::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        } => Ok(RecordedStartWithSignalRefusal::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        }),
        RecordedRunRefusal::InvalidCall { code, field, cause } => {
            Ok(RecordedStartWithSignalRefusal::InvalidCall { code, field, cause })
        }
        RecordedRunRefusal::KeyConflict {
            existing_run_id, ..
        } => Err(ContractBreach::impossible(
            format!("the signal-or-start that met workflow run {existing_run_id}"),
            "its start answered a key conflict",
        )
        .into()),
    }
}

/// A failure of the call that the step records (a start refusal), or the error
/// that ends the call unrecorded.
fn signal_or_start_failure_recorded(
    step_seq: i32,
    error: SignalOrStartError,
) -> Result<RecordedSignalOrStart, DurableBodyError> {
    match error {
        SignalOrStartError::Start(start) => {
            let refusal =
                start_half_refusal(start_refusal(step_seq, SentCall::SignalOrStart, start)?)?;
            Ok(RecordedSignalOrStart::Refused(
                RecordedSignalOrStartRefusal::Start(refusal),
            ))
        }
        other @ (SignalOrStartError::Refused(_)
        | SignalOrStartError::KeyRequired
        | SignalOrStartError::Validation(_)
        | SignalOrStartError::KeyMovedDuringCall { .. }
        | SignalOrStartError::Signal(_)
        | SignalOrStartError::KeyRunHasNoRow { .. }
        | SignalOrStartError::Broker(_)) => Err(signal_or_start_failure(step_seq, other)),
    }
}

/// The error that ends a signal-or-start call unrecorded.
fn signal_or_start_failure(step_seq: i32, error: SignalOrStartError) -> DurableBodyError {
    match error {
        SignalOrStartError::Broker(broker)
        | SignalOrStartError::Start(StartWorkflowError::Broker(broker)) => {
            DurableBodyError::Broker(broker)
        }
        SignalOrStartError::Start(StartWorkflowError::OutcomeUnknown { source, .. }) => {
            BrokerError::from(source).into()
        }
        SignalOrStartError::Signal(signal) => {
            signal_send_failure(step_seq, StepCallKind::SignalOrStart, signal)
        }
        SignalOrStartError::KeyMovedDuringCall { tries } => DurableBodyError::CallDeferred {
            step_seq,
            cause: DeferredCallCause::KeyMovedDuringCall { tries },
        },
        other @ (SignalOrStartError::Refused(_)
        | SignalOrStartError::KeyRequired
        | SignalOrStartError::Validation(_)
        | SignalOrStartError::Start(_)
        | SignalOrStartError::KeyRunHasNoRow { .. }) => ContractBreach::impossible(
            format!("the recorded signal or start of step {step_seq}"),
            format!("its refusal was not recorded: {other}"),
        )
        .into(),
    }
}

fn signal_or_start_write(
    step: &NewRecordedStep,
    recorded: &RecordedSignalOrStart,
    now: DateTime<Utc>,
) -> Result<RecordedStepWrite, DurableBodyError> {
    let outcome = match recorded {
        RecordedSignalOrStart::StartedWithSignal { .. }
        | RecordedSignalOrStart::SignaledOpenRun { .. } => {
            RecordedOutcome::Completed(encode_record(recorded)?)
        }
        RecordedSignalOrStart::Refused(refusal) => RecordedOutcome::Refused {
            code: refusal_code(refusal),
            detail: encode_record(recorded)?,
        },
    };
    Ok(RecordedStepWrite {
        step_seq: step.step_seq,
        kind: step.kind,
        task_run_id: None,
        target_workflow_run_id: recorded.target(),
        input_digest: step.input_digest,
        target_text: step.target_text.clone(),
        now,
        outcome,
    })
}
