//! The relay's apply of a held signal (caller command kind 2) and a held
//! signal-or-start (kind 5), inside the relay's engine transaction that holds
//! the caller command row.
//!
//! 1. The stored values come back from the call's synthetic codec root (the
//!    call id): a destroyed key answers the call `ValueErased`; a codec that
//!    fails leaves the command queued (the `value_failure` module).
//! 2. Under a savepoint, the signal path (kind 2: lock X of the receiving run
//!    first) or the signal-or-start path (kind 5, its start in repeat mode)
//!    runs with the plain values and encodes them again for the receiving
//!    run's tree. A refusal rolls back to the savepoint and the row stores it.
//! 3. A key move during a signal-or-start rolls back to the savepoint, which
//!    also releases the advisory locks taken after it, and tries again, at
//!    most `SIGNAL_OR_START_TRIES` times; then the command stays queued.
//! 4. A signal whose run does not exist stays queued while a queued command
//!    can still make that run (the `start_of_run` module); the pass goes on
//!    with the next command. With no such command the signal is refused.
//! 5. The new run of a signal-or-start whose id range is not open: the
//!    `run_ranges` module gets the range back.
//!
//! A failure of the database layer returns to the relay pass, which applies
//! one rule to every caller command kind: a retryable failure leaves the
//! command queued and stops the pass; any other failure leaves it queued and
//! is reported while the pass goes on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::call_time::fix_signal_command;
use super::run_ranges::{run_of_start, RangeNotOpen};
use super::start_of_run::{StartOfRun, StartQueues};
use super::value_failure::{value_failure, ValueFailure};
use super::workflow_apply::{classify_start_failure, StartApplyFailure};
use super::{
    take_back_apply, InnerTxApplyResult, RelayError, RELEASE_SAVEPOINT_RELAY_APPLY,
    ROLLBACK_SAVEPOINT_RELAY_APPLY, SAVEPOINT_RELAY_APPLY,
};
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::defaults::SIGNAL_OR_START_TRIES;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::{
    decode_held_signal_payload, encode_run_started_with_signal_answer, encode_signal_sent_answer,
    encode_signaled_open_run_answer, CallRefusedAtApply, CallerCommandAnswerCode, HeldCallOrigin,
    HeldMatchKey, HeldSignalCommand, HeldSignalKind, HeldSignalValues, SignalRefusedAtApply,
};
use perennial_core_store::broker::workflow_reads::{
    locate_workflow_run_in, WorkflowAbsenceReason, WorkflowReadOutcome, WorkflowRunLocation,
};
use perennial_core_store::history::partitions::call_ranges::RunOfCall;
use perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun;
use perennial_core_store::workflow_engine::signals::{
    apply_signal_locked_in_tx, classify_found_signal, lock_run_exclusive_in,
    prepare_held_signal_or_start, prepare_match_key, signal_or_start_in_tx, HeldSignalParts,
    PreparedMatchKey, PreparedSignal, PreparedSignalOrStart, SignalApplyOutcome, SignalMatchKey,
    SignalOrStartAnswer, SignalOrStartError, SignalOrStartRefusal, SignalOrStartTry, SignalRefusal,
    SignalSendAnswer, SignalSendError, SignalTargetKnowledge,
};

/// The inputs of one held signal apply.
pub(super) struct HeldSignalApply<'a> {
    pub log: StatementLog,
    /// The app's value codec: decodes from the call id, encodes for the receiving tree.
    pub codec: Option<&'a dyn ValueCodec>,
    /// The call id: the synthetic codec root of the stored values.
    pub command_id: Uuid,
    pub kind: HeldSignalKind,
    /// Where the command that starts the receiving run can be queued.
    pub start_queues: StartQueues<'a>,
    pub deadline: WorkDeadline,
}

/// A held call with its values plain again.
enum PlainCall {
    Signal(Box<PreparedSignal>),
    SignalOrStart(Box<PreparedSignalOrStart>),
}

/// What the apply under the savepoint gave.
enum ApplyDisposition {
    /// The call answered: rows written, or a repeat or a duplicate that wrote nothing.
    Answered {
        answer_code: CallerCommandAnswerCode,
        answer_detail: Vec<u8>,
        poke_notices: bool,
    },
    /// The run refused the call: roll back to the savepoint and store the refusal.
    Refused(CallRefusedAtApply),
    /// The id range of the new run does not take it: roll back to the savepoint;
    /// the `run_ranges` module gets the range back.
    RangeNotOpen {
        new_run: RunOfCall,
        refused: RangeNotOpen,
    },
    /// The command stays queued for a later pass with no failure: a key that
    /// moved in every try.
    StaysQueued,
    /// The receiving run does not exist, and a queued command can still make
    /// it: the signal stays queued behind that command.
    WaitsForStart { workflow_run_id: Uuid },
}

/// Applies one held signal command with its payload.
pub(super) async fn apply_held_signal_command(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    payload: &[u8],
) -> Result<InnerTxApplyResult, RelayError> {
    let Ok((command, origin)) = decode_held_signal_payload(apply.kind, payload) else {
        return Ok(InnerTxApplyResult::Refused(
            CallRefusedAtApply::PayloadMalformed,
        ));
    };
    apply_signal_command(tx, apply, command, origin).await
}

/// Applies one decoded held signal command (the payload of the held row, or
/// the command that the relay resolved from an outbox row's names).
pub(super) async fn apply_signal_command(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    mut command: HeldSignalCommand,
    origin: HeldCallOrigin,
) -> Result<InnerTxApplyResult, RelayError> {
    fix_signal_command(&mut command);
    let call = match plain_call(apply.codec, apply.command_id, command, origin) {
        Ok(call) => call,
        Err(ValueFailure::Refused(refusal)) => return Ok(InnerTxApplyResult::Refused(refusal)),
        Err(ValueFailure::StaysQueued(failure)) => return Err(failure),
    };
    run_script(tx, apply, &SAVEPOINT_RELAY_APPLY).await?;
    let disposition = match call {
        PlainCall::Signal(mut prepared) => apply_signal(tx, apply, &mut prepared).await?,
        PlainCall::SignalOrStart(prepared) => apply_signal_or_start(tx, apply, &prepared).await?,
    };
    match disposition {
        ApplyDisposition::Answered {
            answer_code,
            answer_detail,
            poke_notices,
        } => {
            run_script(tx, apply, &RELEASE_SAVEPOINT_RELAY_APPLY).await?;
            Ok(InnerTxApplyResult::Applied {
                answer_code,
                answer_detail,
                poke_notices,
            })
        }
        ApplyDisposition::Refused(refusal) => {
            roll_back_to_savepoint(tx, apply).await?;
            run_script(tx, apply, &RELEASE_SAVEPOINT_RELAY_APPLY).await?;
            Ok(InnerTxApplyResult::Refused(refusal))
        }
        ApplyDisposition::RangeNotOpen {
            new_run,
            refused: not_open,
        } => {
            take_back_apply(tx, apply.log, apply.deadline).await?;
            Ok(not_open.into_result(vec![new_run]))
        }
        ApplyDisposition::StaysQueued => Ok(InnerTxApplyResult::Transient),
        ApplyDisposition::WaitsForStart { workflow_run_id } => {
            Ok(InnerTxApplyResult::WaitsForStart { workflow_run_id })
        }
    }
}

async fn run_script(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    script: &perennial_core_db::db::SqlScript,
) -> Result<(), RelayError> {
    apply.log.log_script(script);
    tx.run_script(script, apply.deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

async fn roll_back_to_savepoint(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
) -> Result<(), RelayError> {
    apply.log.log_script(&ROLLBACK_SAVEPOINT_RELAY_APPLY);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_RELAY_APPLY, apply.deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

fn answered(encoded: (CallerCommandAnswerCode, Vec<u8>), poke_notices: bool) -> ApplyDisposition {
    let (answer_code, answer_detail) = encoded;
    ApplyDisposition::Answered {
        answer_code,
        answer_detail,
        poke_notices,
    }
}

// ---------------------------------------------------------------------------
// The values, back from the call's synthetic root
// ---------------------------------------------------------------------------

/// The answer of a call whose match key text decoded to a text that is no
/// match key.
const fn match_key_refused() -> ValueFailure {
    ValueFailure::Refused(CallRefusedAtApply::DeployRefused {
        item_index: 0,
        code: DeployCode::ValueCodecRefused,
    })
}

/// Decodes one stored value of the call.
fn decode_value(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    context: CodecContext,
) -> Result<Vec<u8>, ValueFailure> {
    decode_stored_bytes(codec, stored, &context).map_err(|error| value_failure(error, 0))
}

/// The payload and the match key of a held signal, plain again.
fn plain_values(
    codec: Option<&dyn ValueCodec>,
    command_id: Uuid,
    values: &HeldSignalValues,
) -> Result<(Vec<u8>, PreparedMatchKey), ValueFailure> {
    let payload_context =
        CodecContext::new(CodecRole::SignalPayload, CodecRoot::HeldCall(command_id));
    let payload = decode_value(codec, &values.stored_payload, payload_context)?;
    let match_key = match &values.match_key {
        HeldMatchKey::NoKey => PreparedMatchKey::NoKey,
        HeldMatchKey::Key { stored_text } => {
            let context =
                CodecContext::new(CodecRole::MatchKeyText, CodecRoot::HeldCall(command_id));
            let plain = decode_value(codec, stored_text, context)?;
            let text = String::from_utf8(plain).map_err(|_| match_key_refused())?;
            prepare_match_key(SignalMatchKey::Key(text)).map_err(|_| match_key_refused())?
        }
    };
    Ok((payload, match_key))
}

/// The held signal for `target`, with its values plain again.
fn plain_signal(
    codec: Option<&dyn ValueCodec>,
    command_id: Uuid,
    (target, target_knowledge): (WorkflowRunLocation, SignalTargetKnowledge),
    expected: ExpectedWorkflowRun,
    values: HeldSignalValues,
    origin: perennial_core_store::broker::outbox::HeldCallOrigin,
) -> Result<PreparedSignal, ValueFailure> {
    let (payload_plain, match_key) = plain_values(codec, command_id, &values)?;
    Ok(PreparedSignal::from_held(
        HeldSignalParts {
            target,
            target_knowledge,
            expected,
            signal_name: values.signal_name,
            payload_plain,
            match_key,
            dedup_digest: values.dedup_digest,
            request_id: command_id,
        },
        origin.signal_sender(),
    ))
}

/// The call with its values plain again. A signal-or-start whose start is not
/// the call's run, or has no key, is a malformed payload.
fn plain_call(
    codec: Option<&dyn ValueCodec>,
    command_id: Uuid,
    command: HeldSignalCommand,
    origin: perennial_core_store::broker::outbox::HeldCallOrigin,
) -> Result<PlainCall, ValueFailure> {
    match command {
        HeldSignalCommand::Signal {
            target,
            target_knowledge,
            expected,
            values,
        } => plain_signal(
            codec,
            command_id,
            (target, target_knowledge),
            expected,
            values,
            origin,
        )
        .map(|signal| PlainCall::Signal(Box::new(signal))),
        HeldSignalCommand::SignalOrStart { start, values } => {
            if start.workflow_run_id != command_id {
                return Err(ValueFailure::Refused(CallRefusedAtApply::PayloadMalformed));
            }
            let new_run = WorkflowRunLocation {
                workflow_run_id: start.workflow_run_id,
                retention_class_id: start.retention_class_id,
            };
            let expected = ExpectedWorkflowRun::named(start.workflow_name.clone());
            let signal = plain_signal(
                codec,
                command_id,
                (new_run, SignalTargetKnowledge::Located),
                expected,
                values,
                origin,
            )?;
            prepare_held_signal_or_start(*start, signal)
                .map(|prepared| PlainCall::SignalOrStart(Box::new(prepared)))
                .map_err(|_| ValueFailure::Refused(CallRefusedAtApply::PayloadMalformed))
        }
    }
}

// ---------------------------------------------------------------------------
// Kind 2: the signal
// ---------------------------------------------------------------------------

/// The receiving run of a held signal at its apply.
enum ReceivingRun {
    /// The run exists; its location is now recorded on `PreparedSignal`.
    Found,
    /// The run does not exist, and a queued command can still make it.
    StartStillQueued { workflow_run_id: Uuid },
    /// The run does not exist, and no queued command makes it: the refusal
    /// that the command row stores.
    Absent(CallRefusedAtApply),
}

/// Finds the receiving run of `prepared` and updates its target location in
/// place without cloning `PreparedSignal` or its payload bytes. A signal whose
/// run the call did not find (a call of the caller's own transaction may start
/// it) finds the run here, under the lock order of the relay: the retention
/// class of the run replaces the class that holds the call.
///
/// Errors: the failure of a read.
async fn receiving_run(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    prepared: &mut PreparedSignal,
) -> Result<ReceivingRun, RelayError> {
    match prepared.target_knowledge() {
        SignalTargetKnowledge::Located => return Ok(ReceivingRun::Found),
        SignalTargetKnowledge::NotYetLocated => {}
    }
    let workflow_run_id = prepared.target().workflow_run_id;
    if let WorkflowReadOutcome::Found(location) = locate_receiver(tx, apply, prepared).await? {
        set_located(prepared, location);
        return Ok(ReceivingRun::Found);
    }
    // On the heap: the apply of every signal holds this future.
    let look = apply
        .start_queues
        .start_of(tx, apply.log, workflow_run_id, apply.deadline);
    match Box::pin(look).await? {
        StartOfRun::Queued => return Ok(ReceivingRun::StartStillQueued { workflow_run_id }),
        StartOfRun::NotQueued => {}
    }
    // Another relay can have applied the start after the first read.
    Ok(match locate_receiver(tx, apply, prepared).await? {
        WorkflowReadOutcome::Found(location) => {
            set_located(prepared, location);
            ReceivingRun::Found
        }
        WorkflowReadOutcome::Absent(reason) => {
            ReceivingRun::Absent(absence_refusal(workflow_run_id, reason))
        }
    })
}

/// Reads where the receiving run of `prepared` is.
///
/// Errors: the failure of the read.
async fn locate_receiver(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    prepared: &PreparedSignal,
) -> Result<WorkflowReadOutcome<WorkflowRunLocation>, RelayError> {
    let workflow_run_id = prepared.target().workflow_run_id;
    locate_workflow_run_in(tx, apply.log, workflow_run_id, apply.deadline)
        .await
        .map_err(|error| RelayError::Broker(error.into_broker()))
}

/// Records `location` on `prepared` in place without cloning its payload. Pure.
fn set_located(prepared: &mut PreparedSignal, location: WorkflowRunLocation) {
    prepared.target = location;
    prepared.target_knowledge = SignalTargetKnowledge::Located;
}

async fn apply_signal(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    prepared: &mut PreparedSignal,
) -> Result<ApplyDisposition, RelayError> {
    match receiving_run(tx, apply, prepared).await? {
        ReceivingRun::Found => {}
        ReceivingRun::StartStillQueued { workflow_run_id } => {
            return Ok(ApplyDisposition::WaitsForStart { workflow_run_id })
        }
        ReceivingRun::Absent(refusal) => return Ok(ApplyDisposition::Refused(refusal)),
    }
    let prepared: &PreparedSignal = prepared;
    let receiver = prepared.target();
    let locked =
        lock_run_exclusive_in(tx, apply.log, receiver.workflow_run_id, apply.deadline).await;
    if let Err(error) = locked {
        return database_failure(error);
    }
    let outcome =
        apply_signal_locked_in_tx(tx, apply.log, apply.codec, prepared, apply.deadline).await;
    match outcome {
        Ok(SignalApplyOutcome::Written(written)) => {
            let answer = SignalSendAnswer::Accepted {
                signal_seq: written.signal_seq,
                delivery: written.delivery,
                buffered: written.buffered,
                sent: prepared.sent_ref(),
            };
            Ok(answered(
                encode_signal_sent_answer(receiver, &answer)?,
                true,
            ))
        }
        Ok(SignalApplyOutcome::DedupRowFound {
            stored,
            signal_name_id,
        }) => match classify_found_signal(prepared, &stored, signal_name_id) {
            Ok(answer) => Ok(answered(
                encode_signal_sent_answer(receiver, &answer)?,
                false,
            )),
            Err(refusal) => Ok(ApplyDisposition::Refused(signal_refusal(
                receiver.workflow_run_id,
                &refusal,
            ))),
        },
        Ok(SignalApplyOutcome::Refused(refusal)) => Ok(ApplyDisposition::Refused(signal_refusal(
            receiver.workflow_run_id,
            &refusal,
        ))),
        Ok(SignalApplyOutcome::Absent(reason)) => Ok(ApplyDisposition::Refused(absence_refusal(
            receiver.workflow_run_id,
            reason,
        ))),
        Err(error) => signal_failure(apply.command_id, error),
    }
}

/// The stored refusal of a signal that `workflow_run_id` refused. Pure.
fn signal_refusal(workflow_run_id: Uuid, refusal: &SignalRefusal) -> CallRefusedAtApply {
    match refusal {
        SignalRefusal::RunEnding => {
            CallRefusedAtApply::Signal(SignalRefusedAtApply::RunEnding { workflow_run_id })
        }
        SignalRefusal::RunEnded { .. } => {
            CallRefusedAtApply::Signal(SignalRefusedAtApply::RunEnded { workflow_run_id })
        }
        SignalRefusal::RunOfAnotherDefinition { .. } => {
            CallRefusedAtApply::RunOfAnotherDefinition {
                target_id: workflow_run_id,
            }
        }
        SignalRefusal::NotDeclared => CallRefusedAtApply::InvalidCallRefused {
            item_index: 0,
            code: InvalidCallCode::SignalNotDeclared,
        },
        SignalRefusal::BufferFull { buffer_limit } => {
            CallRefusedAtApply::Signal(SignalRefusedAtApply::BufferFull {
                workflow_run_id,
                buffer_limit: *buffer_limit,
            })
        }
        SignalRefusal::DedupKeyConflict { first_sent_at } => {
            CallRefusedAtApply::Signal(SignalRefusedAtApply::DedupKeyConflict {
                workflow_run_id,
                first_sent_at: *first_sent_at,
            })
        }
        SignalRefusal::PayloadOverLimit { .. } => CallRefusedAtApply::DeployRefused {
            item_index: 0,
            code: DeployCode::ValueOverRegisteredLimit,
        },
    }
}

/// The stored refusal of a receiving run that has no row. Pure.
fn absence_refusal(target_id: Uuid, reason: WorkflowAbsenceReason) -> CallRefusedAtApply {
    match reason {
        WorkflowAbsenceReason::RunNotFound => CallRefusedAtApply::RunNotFound { target_id },
        WorkflowAbsenceReason::RunDroppedByRetention => {
            CallRefusedAtApply::RunDroppedByRetention { target_id }
        }
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            CallRefusedAtApply::RunDroppedOutsideRetention { target_id }
        }
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            CallRefusedAtApply::RunNotFoundMayStillCommit { target_id }
        }
    }
}

/// A failure of the database layer returns to the relay pass for its one rule.
fn database_failure(error: BrokerError) -> Result<ApplyDisposition, RelayError> {
    Err(RelayError::Broker(error))
}

/// A failure of the locked signal path. The path does not commit and answers
/// refusals and absences as outcomes, so those errors are defects.
fn signal_failure(
    command_id: Uuid,
    error: SignalSendError,
) -> Result<ApplyDisposition, RelayError> {
    match error {
        SignalSendError::NotEncodable(error) => match value_failure(error, 0) {
            ValueFailure::Refused(refusal) => Ok(ApplyDisposition::Refused(refusal)),
            ValueFailure::StaysQueued(failure) => Err(failure),
        },
        SignalSendError::ClusterSettingsNotRegistered => Ok(ApplyDisposition::Refused(
            CallRefusedAtApply::DeployRefused {
                item_index: 0,
                code: DeployCode::ClusterSettingsNotRegistered,
            },
        )),
        SignalSendError::Broker(error) => database_failure(error),
        defect @ (SignalSendError::Refused(_)
        | SignalSendError::Absent(_)
        | SignalSendError::OutcomeUnknown { .. }) => panic!(
            "held signal {command_id}: the locked signal path returned an error it never \
             returns: {defect}"
        ),
    }
}

// ---------------------------------------------------------------------------
// Kind 5: the signal-or-start
// ---------------------------------------------------------------------------

async fn apply_signal_or_start(
    tx: &mut Transaction<'_>,
    apply: &HeldSignalApply<'_>,
    prepared: &PreparedSignalOrStart,
) -> Result<ApplyDisposition, RelayError> {
    for _try in 0..SIGNAL_OR_START_TRIES {
        let attempt =
            signal_or_start_in_tx(tx, apply.log, apply.codec, prepared, apply.deadline).await;
        let disposition = match attempt {
            Ok(SignalOrStartTry::KeyMoved) => {
                roll_back_to_savepoint(tx, apply).await?;
                continue;
            }
            Ok(SignalOrStartTry::Written(answer)) => {
                answered(signal_or_start_answer(prepared, &answer)?, true)
            }
            Ok(SignalOrStartTry::NothingWritten(Ok(answer))) => {
                answered(signal_or_start_answer(prepared, &answer)?, false)
            }
            Ok(SignalOrStartTry::NothingWritten(Err(refusal))) => {
                ApplyDisposition::Refused(signal_or_start_refusal(refusal))
            }
            Err(error) => return signal_or_start_failure(prepared, error),
        };
        return Ok(disposition);
    }
    Ok(ApplyDisposition::StaysQueued)
}

fn signal_or_start_answer(
    prepared: &PreparedSignalOrStart,
    answer: &SignalOrStartAnswer,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), RelayError> {
    let encoded = match answer {
        SignalOrStartAnswer::StartedWithSignal {
            workflow_run_id,
            signal_seq,
            delivery,
            buffered,
            sent,
            ..
        } => {
            let run = WorkflowRunLocation {
                workflow_run_id: *workflow_run_id,
                retention_class_id: prepared.start.retention_class_id,
            };
            encode_run_started_with_signal_answer(
                run,
                *signal_seq,
                *delivery,
                *buffered,
                sent.dedup_digest,
            )?
        }
        SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id,
            retention_class_id,
            signal,
        } => {
            let run = WorkflowRunLocation {
                workflow_run_id: *workflow_run_id,
                retention_class_id: *retention_class_id,
            };
            encode_signaled_open_run_answer(run, signal)?
        }
        // The slot of the command and its apply commit together, so a command
        // that is applied here has no earlier copy.
        SignalOrStartAnswer::StartedByEarlierCopy {
            workflow_run_id, ..
        } => {
            let breach = ContractBreach::impossible(
                format!("workflow run {workflow_run_id}"),
                "an earlier copy of a held call started it, and its command is not applied",
            );
            return Err(RelayError::Broker(breach.into()));
        }
    };
    Ok(encoded)
}

/// The stored refusal of a signal-or-start. Pure.
fn signal_or_start_refusal(refusal: SignalOrStartRefusal) -> CallRefusedAtApply {
    match refusal {
        SignalOrStartRefusal::KeyRunEnding { workflow_run_id } => {
            CallRefusedAtApply::Signal(SignalRefusedAtApply::KeyRunEnding { workflow_run_id })
        }
        SignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        } => CallRefusedAtApply::Signal(SignalRefusedAtApply::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        }),
        SignalOrStartRefusal::Signal {
            workflow_run_id,
            refusal,
        } => signal_refusal(workflow_run_id, &refusal),
    }
}

/// A failure of one try of the signal-or-start `prepared`: the start's refusals
/// as a held start stores them, the signal's as a held signal does.
fn signal_or_start_failure(
    prepared: &PreparedSignalOrStart,
    error: SignalOrStartError,
) -> Result<ApplyDisposition, RelayError> {
    let command_id = prepared.start.workflow_run_id;
    match error {
        SignalOrStartError::Start(
            perennial_core_store::workflow_engine::start_statement::StartWorkflowError::Broker(
                error,
            ),
        )
        | SignalOrStartError::Broker(error) => database_failure(error),
        SignalOrStartError::Start(start) => match classify_start_failure(start) {
            StartApplyFailure::Refused(refusal) => Ok(ApplyDisposition::Refused(refusal)),
            StartApplyFailure::RangeNotOpen(refused) => Ok(ApplyDisposition::RangeNotOpen {
                new_run: run_of_start(&prepared.start),
                refused,
            }),
            StartApplyFailure::Database(error) => database_failure(error),
        },
        SignalOrStartError::Signal(signal) => signal_failure(command_id, signal),
        SignalOrStartError::KeyRunHasNoRow { workflow_run_id } => {
            let run = format!(
                "workflow run {workflow_run_id}, which the key of command {command_id} names,"
            );
            database_failure(ContractBreach::row_missing(run, "perennial_workflow_runs").into())
        }
        defect @ (SignalOrStartError::Refused(_)
        | SignalOrStartError::KeyRequired
        | SignalOrStartError::Validation(_)
        | SignalOrStartError::KeyMovedDuringCall { .. }) => panic!(
            "held signal-or-start {command_id}: one try returned an error that a prepared \
             call under its locks never meets: {defect}"
        ),
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn each_absence_of_the_receiving_run_is_stored_as_its_own_refusal() {
        let run = Uuid::from_u128(5);
        assert_eq!(
            absence_refusal(run, WorkflowAbsenceReason::RunNotFound),
            CallRefusedAtApply::RunNotFound { target_id: run }
        );
        assert_eq!(
            absence_refusal(run, WorkflowAbsenceReason::RunDroppedByRetention),
            CallRefusedAtApply::RunDroppedByRetention { target_id: run }
        );
        assert_eq!(
            absence_refusal(run, WorkflowAbsenceReason::RunDroppedOutsideRetention),
            CallRefusedAtApply::RunDroppedOutsideRetention { target_id: run }
        );
        assert_eq!(
            absence_refusal(run, WorkflowAbsenceReason::RunNotFoundMayStillCommit),
            CallRefusedAtApply::RunNotFoundMayStillCommit { target_id: run }
        );
    }
}
