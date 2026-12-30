//! The stored answers of a held signal (caller command kind 2) and a held
//! signal-or-start (kind 5): the applied answers and the refusals that the
//! receiving run or the key's run gives at apply. The answer detail holds ids,
//! codes and timestamps only, never a user value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    read_i16_detail, read_opt_timestamp_detail, read_u32_detail, read_u8_detail, read_uuid_detail,
    write_opt_timestamp, AppliedCommandOutcome, CallAnswerOutcome, CallerCommandAnswerCode,
    OutboxError, ANSWER_DETAIL_VERSION,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::signals::{SentSignalRef, SignalDelivery, SignalSendAnswer};
use perennial_core_model::core::defaults::COMMAND_ANSWER_DETAIL_MAXIMUM;
use perennial_core_model::core::id_texts::BinaryReader;

pub(super) const ANSWER_TAG_SIGNAL_SENT: u8 = 9;
pub(super) const ANSWER_TAG_RUN_STARTED_WITH_SIGNAL: u8 = 10;
pub(super) const ANSWER_TAG_SIGNALED_OPEN_RUN: u8 = 11;

const SEND_ANSWER_ACCEPTED: u8 = 1;
const SEND_ANSWER_ALREADY_APPLIED: u8 = 2;
const SEND_ANSWER_DUPLICATE: u8 = 3;

const SIGNAL_REFUSAL_RUN_ENDING: u8 = 1;
const SIGNAL_REFUSAL_RUN_ENDED: u8 = 2;
const SIGNAL_REFUSAL_BUFFER_FULL: u8 = 3;
const SIGNAL_REFUSAL_DEDUP_KEY_CONFLICT: u8 = 4;
const SIGNAL_REFUSAL_KEY_RUN_ENDING: u8 = 5;
const SIGNAL_REFUSAL_KEY_RUN_ENDED_INSIDE_WINDOW: u8 = 6;

/// A held signal or signal-or-start that the receiving run (kind 2), or the
/// key's run (kind 5), refused at apply. Nothing of the call was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalRefusedAtApply {
    /// The receiving run is ending: no wait can take a new signal.
    RunEnding { workflow_run_id: Uuid },
    /// The receiving run has ended.
    RunEnded { workflow_run_id: Uuid },
    /// The signals of this name that no wait takes would pass the buffer limit.
    BufferFull {
        workflow_run_id: Uuid,
        buffer_limit: u32,
    },
    /// Another request with this dedup key and another name, match key or
    /// payload was accepted first.
    DedupKeyConflict {
        workflow_run_id: Uuid,
        first_sent_at: DateTime<Utc>,
    },
    /// The key's run is ending.
    KeyRunEnding { workflow_run_id: Uuid },
    /// The key's run ended and its key window has not passed; `None` when
    /// the key row stores no finite window end.
    KeyRunEndedInsideWindow {
        workflow_run_id: Uuid,
        window_ends_at: Option<DateTime<Utc>>,
    },
}

fn corrupt(reason: String) -> OutboxError {
    OutboxError::CorruptCommandRecord { reason }
}

fn bounded(
    code: CallerCommandAnswerCode,
    buf: Vec<u8>,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    if buf.len() > COMMAND_ANSWER_DETAIL_MAXIMUM {
        return Err(OutboxError::AnswerDetailOverMaximum {
            actual_bytes: buf.len(),
            limit_bytes: COMMAND_ANSWER_DETAIL_MAXIMUM,
        });
    }
    Ok((code, buf))
}

fn write_location(buf: &mut Vec<u8>, location: WorkflowRunLocation) {
    buf.extend_from_slice(location.workflow_run_id.as_bytes());
    buf.extend_from_slice(&location.retention_class_id.to_be_bytes());
}

fn read_location(reader: &mut BinaryReader<'_>) -> Result<WorkflowRunLocation, OutboxError> {
    Ok(WorkflowRunLocation {
        workflow_run_id: read_uuid_detail(reader)?,
        retention_class_id: read_i16_detail(reader)?,
    })
}

fn read_i64_detail(reader: &mut BinaryReader<'_>) -> Result<i64, OutboxError> {
    reader
        .read_i64()
        .map_err(|_| corrupt("truncated i64 in answer_detail".to_owned()))
}

fn read_delivery(reader: &mut BinaryReader<'_>) -> Result<SignalDelivery, OutboxError> {
    let code = read_i16_detail(reader)?;
    SignalDelivery::from_db_code(code)
        .ok_or_else(|| corrupt(format!("unknown signal delivery code {code}")))
}

/// Writes the answer of a signal send: its tag, its facts, then the dedup
/// digest of the signal. The receiver is stored before the answer.
fn write_send_answer(buf: &mut Vec<u8>, answer: &SignalSendAnswer) {
    match answer {
        SignalSendAnswer::Accepted {
            signal_seq,
            delivery,
            buffered,
            ..
        } => {
            buf.push(SEND_ANSWER_ACCEPTED);
            buf.extend_from_slice(&signal_seq.to_be_bytes());
            buf.extend_from_slice(&delivery.to_db_code().to_be_bytes());
            buf.extend_from_slice(&buffered.to_be_bytes());
        }
        SignalSendAnswer::AlreadyApplied {
            signal_seq,
            delivery,
            buffered,
            ..
        } => {
            buf.push(SEND_ANSWER_ALREADY_APPLIED);
            buf.extend_from_slice(&signal_seq.to_be_bytes());
            buf.extend_from_slice(&delivery.to_db_code().to_be_bytes());
            match buffered {
                Some(count) => {
                    buf.push(1);
                    buf.extend_from_slice(&count.to_be_bytes());
                }
                None => buf.push(0),
            }
        }
        SignalSendAnswer::Duplicate { signal_seq, .. } => {
            buf.push(SEND_ANSWER_DUPLICATE);
            buf.extend_from_slice(&signal_seq.to_be_bytes());
        }
    }
    buf.extend_from_slice(answer.sent().dedup_digest.as_bytes());
}

/// Reads the dedup digest of a signal that `receiver` took.
fn read_sent(
    reader: &mut BinaryReader<'_>,
    receiver: WorkflowRunLocation,
) -> Result<SentSignalRef, OutboxError> {
    Ok(SentSignalRef {
        receiver,
        dedup_digest: read_uuid_detail(reader)?,
    })
}

/// Reads the answer of a signal send that `receiver` took.
fn read_send_answer(
    reader: &mut BinaryReader<'_>,
    receiver: WorkflowRunLocation,
) -> Result<SignalSendAnswer, OutboxError> {
    let tag = read_u8_detail(reader)?;
    let signal_seq = read_i64_detail(reader)?;
    match tag {
        SEND_ANSWER_ACCEPTED => {
            let delivery = read_delivery(reader)?;
            let buffered = read_u32_detail(reader)?;
            Ok(SignalSendAnswer::Accepted {
                signal_seq,
                delivery,
                buffered,
                sent: read_sent(reader, receiver)?,
            })
        }
        SEND_ANSWER_ALREADY_APPLIED => {
            let delivery = read_delivery(reader)?;
            let buffered = match read_u8_detail(reader)? {
                0 => None,
                1 => Some(read_u32_detail(reader)?),
                other => {
                    return Err(corrupt(format!(
                        "unknown buffered presence tag {other} in signal send answer"
                    )))
                }
            };
            Ok(SignalSendAnswer::AlreadyApplied {
                signal_seq,
                delivery,
                buffered,
                sent: read_sent(reader, receiver)?,
            })
        }
        SEND_ANSWER_DUPLICATE => Ok(SignalSendAnswer::Duplicate {
            signal_seq,
            sent: read_sent(reader, receiver)?,
        }),
        other => Err(corrupt(format!("unknown signal send answer tag {other}"))),
    }
}

// ---------------------------------------------------------------------------
// Applied answers
// ---------------------------------------------------------------------------

/// The stored answer of an applied held signal: the receiving run and its answer.
pub(crate) fn encode_signal_sent_answer(
    receiver: WorkflowRunLocation,
    answer: &SignalSendAnswer,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = vec![ANSWER_DETAIL_VERSION, ANSWER_TAG_SIGNAL_SENT];
    write_location(&mut buf, receiver);
    write_send_answer(&mut buf, answer);
    bounded(CallerCommandAnswerCode::Applied, buf)
}

/// The stored answer of a held signal-or-start that started a run with the signal.
pub(crate) fn encode_run_started_with_signal_answer(
    run: WorkflowRunLocation,
    signal_seq: i64,
    delivery: SignalDelivery,
    buffered: u32,
    dedup_digest: Uuid,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = vec![ANSWER_DETAIL_VERSION, ANSWER_TAG_RUN_STARTED_WITH_SIGNAL];
    write_location(&mut buf, run);
    buf.extend_from_slice(&signal_seq.to_be_bytes());
    buf.extend_from_slice(&delivery.to_db_code().to_be_bytes());
    buf.extend_from_slice(&buffered.to_be_bytes());
    buf.extend_from_slice(dedup_digest.as_bytes());
    bounded(CallerCommandAnswerCode::Applied, buf)
}

/// The stored answer of a held signal-or-start whose key's open run took the signal.
pub(crate) fn encode_signaled_open_run_answer(
    run: WorkflowRunLocation,
    answer: &SignalSendAnswer,
) -> Result<(CallerCommandAnswerCode, Vec<u8>), OutboxError> {
    let mut buf = vec![ANSWER_DETAIL_VERSION, ANSWER_TAG_SIGNALED_OPEN_RUN];
    write_location(&mut buf, run);
    write_send_answer(&mut buf, answer);
    bounded(CallerCommandAnswerCode::Applied, buf)
}

/// Reads the answer of an applied held signal (`ANSWER_TAG_SIGNAL_SENT`).
pub(super) fn read_signal_sent(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let receiver = read_location(reader)?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::SignalSent {
            receiver,
            answer: read_send_answer(reader, receiver)?,
        },
    ))
}

/// Reads the answer of a held signal-or-start that started a run.
pub(super) fn read_run_started_with_signal(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::RunStartedWithSignal {
            run: read_location(reader)?,
            signal_seq: read_i64_detail(reader)?,
            delivery: read_delivery(reader)?,
            buffered: read_u32_detail(reader)?,
            dedup_digest: read_uuid_detail(reader)?,
        },
    ))
}

/// Reads the answer of a held signal-or-start that signalled the key's open run.
pub(super) fn read_signaled_open_run(
    reader: &mut BinaryReader<'_>,
) -> Result<CallAnswerOutcome, OutboxError> {
    let run = read_location(reader)?;
    Ok(CallAnswerOutcome::Applied(
        AppliedCommandOutcome::SignaledOpenRun {
            run,
            answer: read_send_answer(reader, run)?,
        },
    ))
}

// ---------------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------------

/// Writes a signal refusal after its refusal tag.
pub(super) fn write_signal_refusal(buf: &mut Vec<u8>, refusal: &SignalRefusedAtApply) {
    match refusal {
        SignalRefusedAtApply::RunEnding { workflow_run_id } => {
            buf.push(SIGNAL_REFUSAL_RUN_ENDING);
            buf.extend_from_slice(workflow_run_id.as_bytes());
        }
        SignalRefusedAtApply::RunEnded { workflow_run_id } => {
            buf.push(SIGNAL_REFUSAL_RUN_ENDED);
            buf.extend_from_slice(workflow_run_id.as_bytes());
        }
        SignalRefusedAtApply::BufferFull {
            workflow_run_id,
            buffer_limit,
        } => {
            buf.push(SIGNAL_REFUSAL_BUFFER_FULL);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            buf.extend_from_slice(&buffer_limit.to_be_bytes());
        }
        SignalRefusedAtApply::DedupKeyConflict {
            workflow_run_id,
            first_sent_at,
        } => {
            buf.push(SIGNAL_REFUSAL_DEDUP_KEY_CONFLICT);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            buf.extend_from_slice(&first_sent_at.timestamp_micros().to_be_bytes());
        }
        SignalRefusedAtApply::KeyRunEnding { workflow_run_id } => {
            buf.push(SIGNAL_REFUSAL_KEY_RUN_ENDING);
            buf.extend_from_slice(workflow_run_id.as_bytes());
        }
        SignalRefusedAtApply::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at,
        } => {
            buf.push(SIGNAL_REFUSAL_KEY_RUN_ENDED_INSIDE_WINDOW);
            buf.extend_from_slice(workflow_run_id.as_bytes());
            write_opt_timestamp(buf, *window_ends_at);
        }
    }
}

/// Reads a signal refusal after its refusal tag.
pub(super) fn read_signal_refusal(
    reader: &mut BinaryReader<'_>,
) -> Result<SignalRefusedAtApply, OutboxError> {
    let tag = read_u8_detail(reader)?;
    let workflow_run_id = read_uuid_detail(reader)?;
    Ok(match tag {
        SIGNAL_REFUSAL_RUN_ENDING => SignalRefusedAtApply::RunEnding { workflow_run_id },
        SIGNAL_REFUSAL_RUN_ENDED => SignalRefusedAtApply::RunEnded { workflow_run_id },
        SIGNAL_REFUSAL_BUFFER_FULL => SignalRefusedAtApply::BufferFull {
            workflow_run_id,
            buffer_limit: read_u32_detail(reader)?,
        },
        SIGNAL_REFUSAL_DEDUP_KEY_CONFLICT => SignalRefusedAtApply::DedupKeyConflict {
            workflow_run_id,
            first_sent_at: reader
                .read_timestamp()
                .map_err(|_| corrupt("invalid first sent time in answer_detail".to_owned()))?,
        },
        SIGNAL_REFUSAL_KEY_RUN_ENDING => SignalRefusedAtApply::KeyRunEnding { workflow_run_id },
        SIGNAL_REFUSAL_KEY_RUN_ENDED_INSIDE_WINDOW => {
            SignalRefusedAtApply::KeyRunEndedInsideWindow {
                workflow_run_id,
                window_ends_at: read_opt_timestamp_detail(reader)?,
            }
        }
        other => return Err(corrupt(format!("unknown signal refusal tag {other}"))),
    })
}
