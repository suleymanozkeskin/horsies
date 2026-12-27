//! Binary-framed journal records for recorded reads (`HJR1`), recorded wait
//! answers (`HWA3`), and open wait-for-all member answers (`HWR2`).
//!
//! Design invariants:
//! - Every user-value field (`idempotency_key`, `Completed.value`,
//!   `Failed.data`, `EndJoinNotMet` detail, `TaskRunEnd.result`,
//!   `TaskRunEnd.error_data`, `WorkflowEnded.stored_result`,
//!   `TaskEnded.stored_result`, `WorkflowPublished.stored_value`,
//!   `TaskPublished.stored_value`, `Replied.stored_value`) stays in its raw
//!   codec-framed bytes (`0x00 || plain` or `0x01 || custom_encoded`) inside a
//!   length-prefixed binary slot alongside its `CodecRoot`.
//! - Engine paths (`change_waiters`, `waits/phase1`, `waits/store`,
//!   `waits/answers`) never decode user values; `DurableContext` decodes raw
//!   slots through its `ValueCodec` on live calls and on replays, preserving
//!   key erasure (`ValueErased`).
//! - Every slot obeys its existing value-store limit (`KEY_TEXT_STORED_MAXIMUM`,
//!   `STORED_VALUE_MAXIMUM`, or `STORED_WRAPPER_MAXIMUM`), the metadata of one
//!   run obeys `STORED_VALUE_WRAPPER_MARGIN` (the answer of a wait for all
//!   holds the metadata of many runs: only the bound of the frame applies to
//!   their sum), and every encoded frame obeys `STORED_WRAPPER_MAXIMUM` on both
//!   encode and decode.
//! - Pre-release: no pre-change journals are kept; foreign headers fail closed.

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
use serde_json::{json, Value};
use uuid::Uuid;

use crate::broker::workflow_reads::StepFailureCode;
use crate::catalog::{CancelCause, DeadlineCause, LimitPlace, RunEndKind, WorkflowRunState};
use crate::core::history::reads::detail::{DecodedValue, RunKeyText};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    KEY_TEXT_STORED_MAXIMUM, STORED_VALUE_MAXIMUM, STORED_VALUE_WRAPPER_MARGIN,
    STORED_WRAPPER_MAXIMUM,
};
use crate::operations::reads::public_state::{
    PublicLiveWakeUp, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
};
use crate::operations::wire::families::reads::codes::Code;
use crate::operations::wire::read::{ReadWire, Reader, ValueArea};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::workflow_engine::args_merge::EndJoinNotMetDetail;
use crate::workflow_engine::change_waiters::{
    ChangeMemberRefusal, EndFailure, ObservedFact, TaskEndFailure, TaskEndOutcome,
};
use crate::workflow_engine::durable::recorded_calls::{RecordedRead, RecordedReadRefusal};
use crate::workflow_engine::durable::waits::ChangeAnswer;
use crate::workflow_engine::signals::ReplyNotComingCause;

/// Binary magic for step kind 11 (`RecordedRead`) outcome envelopes.
pub(crate) const JOURNAL_READ_MAGIC: &[u8; 4] = b"HJR1";
/// Binary magic for step kinds 13/14 (`WaitFirst`/`WaitAll`) outcome envelopes.
pub(crate) const JOURNAL_WAIT_ANSWER_MAGIC: &[u8; 4] = b"HWA3";
/// Binary magic for open `WaitAll` member rows in `horsies_workflow_run_wait_answers`.
pub(crate) const JOURNAL_OPEN_WAIT_MEMBER_MAGIC: &[u8; 4] = b"HWR2";
/// The bytes of a frame of one run beside its metadata and its slots: the
/// magic, the length of the metadata and the count of slots.
pub(crate) const FRAME_HEADER_BYTES: usize = 4 + 4 + 1;

// ---------------------------------------------------------------------------
// Codec-free stored state and answer types
// ---------------------------------------------------------------------------

/// Codec-free end metadata of a workflow run; user value bytes stay in a raw
/// slot on [`StoredWorkflowRunState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredWorkflowRunEnd {
    Completed {
        ended_at: DateTime<Utc>,
    },
    Failed {
        code: String,
        message: Option<String>,
        ended_at: DateTime<Utc>,
    },
    SystemFailure {
        code: StepFailureCode,
        message: Option<String>,
        ended_at: DateTime<Utc>,
    },
    Cancelled {
        cause: CancelCause,
        ended_at: DateTime<Utc>,
    },
    DeadlinePassed {
        cause: DeadlineCause,
        ended_at: DateTime<Utc>,
    },
    EndJoinNotMet {
        ended_at: DateTime<Utc>,
    },
}

/// Codec-free stored form of [`PublicWorkflowRunState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredWorkflowRunState {
    /// Non-value facts (`idempotency_key` is always `None` here).
    pub run: PublicWorkflowRunFacts,
    pub live_wake_up: Option<PublicLiveWakeUp>,
    pub end: Option<StoredWorkflowRunEnd>,
    /// Raw codec-framed `key_text` (`CodecRole::KeyText`, root `run.workflow_run_id`).
    pub stored_key_text: Option<Vec<u8>>,
    /// Raw codec-framed `Completed.value` (`Output`), `Failed.data` (`ErrorData`),
    /// or `EndJoinNotMet` detail (`ErrorData`), root `run.root_workflow_run_id`.
    pub stored_end_value: Option<Vec<u8>>,
}

/// Codec-free stored form of [`PublicTaskRunState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredTaskRunState {
    /// Non-value facts (`idempotency_key` is always `None` here).
    pub run: PublicTaskRunFacts,
    /// Lifecycle (`result` and `error_data` are always `None` when `Ended`).
    pub state: PublicTaskRunLifecycle,
    pub limit_place: LimitPlace,
    pub key_codec_root: CodecRoot,
    pub value_codec_root: CodecRoot,
    /// Raw codec-framed `key_text` (`CodecRole::KeyText`, `key_codec_root`).
    pub stored_key_text: Option<Vec<u8>>,
    /// Raw codec-framed `result` (`CodecRole::Output`, `value_codec_root`).
    pub stored_result: Option<Vec<u8>>,
    /// Raw codec-framed `error_data` (`CodecRole::ErrorData`, `value_codec_root`).
    pub stored_error_data: Option<Vec<u8>>,
}

/// Codec-free stored form of [`ObservedFact`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredObservedFact {
    WorkflowEnded {
        state: WorkflowRunState,
        ended_at: DateTime<Utc>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
        failure: Option<EndFailure>,
        stored_result: Option<Vec<u8>>,
        codec_root: Uuid,
    },
    WorkflowState {
        state: Box<StoredWorkflowRunState>,
        state_change_seq: i32,
    },
    WorkflowPublished {
        step_seq: i32,
        publish_count: i32,
        value_name_id: i32,
        stored_value: Vec<u8>,
        codec_role: CodecRole,
        codec_root: Uuid,
    },
    TaskEnded {
        outcome: TaskEndOutcome,
        ended_at: DateTime<Utc>,
        cancel_cause: Option<CancelCause>,
        deadline_cause: Option<DeadlineCause>,
        failure: Option<TaskEndFailure>,
        stored_result: Option<Vec<u8>>,
        codec_root: CodecRoot,
    },
    TaskPublished {
        publish_count: i32,
        value_name_id: i32,
        stored_value: Vec<u8>,
        codec_root: CodecRoot,
    },
}

/// Codec-free stored form of [`ChangeAnswer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredChangeAnswer {
    Observed(StoredObservedFact),
    Refused(ChangeMemberRefusal),
    Replied {
        stored_value: Vec<u8>,
        codec_root: Uuid,
    },
    ReplyNotComing {
        cause: ReplyNotComingCause,
        receiver_end: WorkflowRunState,
    },
    ReplySignalNotFound,
    EndedValueTooLarge {
        end: RunEndKind,
    },
}

/// Codec-free stored form of [`RecordedRead`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredRecordedRead {
    WorkflowState {
        state: Box<StoredWorkflowRunState>,
    },
    TaskState {
        state: Box<StoredTaskRunState>,
    },
    WorkflowPublished {
        step_seq: i32,
        stored_value: Vec<u8>,
        codec_role: CodecRole,
        codec_root: Uuid,
    },
    TaskPublished {
        publish_count: i32,
        stored_value: Vec<u8>,
        codec_root: CodecRoot,
    },
    NotPublished,
    /// The definition of the run registers no published value of this name: the
    /// refusal that the body got as an invalid call.
    ValueNotDeclared {
        value_name: String,
        definition: String,
    },
    Refused(RecordedReadRefusal),
}

/// Codec-free stored form of a recorded wait answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredRecordedWaitAnswer {
    StepEnded {
        member: usize,
    },
    TimeReached {
        reached_at_micros: i64,
    },
    Changed {
        member: usize,
        answer: StoredChangeAnswer,
    },
    AllEnded {
        changes: Vec<(usize, StoredChangeAnswer)>,
    },
}

// ---------------------------------------------------------------------------
// Public decoding with ValueCodec + ValueErased
// ---------------------------------------------------------------------------

/// Why a stored value of the record was not decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StoredValueNotDecoded {
    /// The codec of this worker failed or is not configured. The stored value
    /// says nothing about it: it can decode when the codec works again.
    #[error("{0}")]
    CodecFailed(ValueCodecError),
    /// The stored value does not read, with any codec.
    #[error("{0}")]
    Unreadable(String),
}

impl StoredValueNotDecoded {
    /// The class of `cause`, which stopped the decode of `what`. Pure.
    pub(crate) fn of(what: &str, cause: ValueCodecError) -> Self {
        match cause.is_failure_of_the_codec() {
            true => Self::CodecFailed(cause),
            false => Self::Unreadable(format!("{what} did not decode: {cause}")),
        }
    }
}

impl From<String> for StoredValueNotDecoded {
    fn from(cause: String) -> Self {
        Self::Unreadable(cause)
    }
}

fn decode_value_with_erasure(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    role: CodecRole,
    root: CodecRoot,
) -> Result<DecodedValue, StoredValueNotDecoded> {
    let ctx = CodecContext::new(role, root);
    match decode_stored_bytes(codec, stored, &ctx) {
        Ok(plain) => Ok(DecodedValue::Decoded(plain)),
        Err(ValueCodecError::Erased(erased)) => Ok(DecodedValue::Erased(erased)),
        Err(other) => Err(StoredValueNotDecoded::of(
            &format!("stored {role} value"),
            other,
        )),
    }
}

fn decode_key_with_erasure(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    root: CodecRoot,
) -> Result<RunKeyText, StoredValueNotDecoded> {
    match decode_value_with_erasure(codec, stored, CodecRole::KeyText, root)? {
        DecodedValue::Decoded(plain) => String::from_utf8(plain)
            .map(RunKeyText::Decoded)
            .map_err(|_| "stored idempotency key is not UTF-8".to_owned().into()),
        DecodedValue::Erased(erased) => Ok(RunKeyText::Erased(erased)),
    }
}

impl StoredWorkflowRunState {
    /// Decodes raw codec-framed user values with `codec` into the full public state.
    pub(crate) fn decode_public(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<PublicWorkflowRunState, StoredValueNotDecoded> {
        let mut run = self.run.clone();
        run.idempotency_key = match self.stored_key_text.as_deref() {
            Some(raw) => Some(decode_key_with_erasure(
                codec,
                raw,
                CodecRoot::workflow_run(run.workflow_run_id),
            )?),
            None => None,
        };
        let root = CodecRoot::workflow_run(run.root_workflow_run_id);
        let end = match &self.end {
            None => None,
            Some(stored_end) => Some(decode_workflow_end(
                stored_end,
                self.stored_end_value.as_deref(),
                codec,
                root,
            )?),
        };
        Ok(PublicWorkflowRunState {
            run,
            live_wake_up: self.live_wake_up.clone(),
            end,
        })
    }
}

fn decode_workflow_end(
    end: &StoredWorkflowRunEnd,
    raw_value: Option<&[u8]>,
    codec: Option<&dyn ValueCodec>,
    root: CodecRoot,
) -> Result<PublicWorkflowRunEnd, StoredValueNotDecoded> {
    Ok(match end {
        StoredWorkflowRunEnd::Completed { ended_at } => PublicWorkflowRunEnd::Completed {
            value: match raw_value {
                Some(raw) => Some(decode_value_with_erasure(
                    codec,
                    raw,
                    CodecRole::Output,
                    root,
                )?),
                None => None,
            },
            ended_at: *ended_at,
        },
        StoredWorkflowRunEnd::Failed {
            code,
            message,
            ended_at,
        } => PublicWorkflowRunEnd::Failed {
            code: code.clone(),
            message: message.clone(),
            data: match raw_value {
                Some(raw) => Some(decode_value_with_erasure(
                    codec,
                    raw,
                    CodecRole::ErrorData,
                    root,
                )?),
                None => None,
            },
            ended_at: *ended_at,
        },
        StoredWorkflowRunEnd::SystemFailure {
            code,
            message,
            ended_at,
        } => PublicWorkflowRunEnd::SystemFailure {
            code: *code,
            message: message.clone(),
            ended_at: *ended_at,
        },
        StoredWorkflowRunEnd::Cancelled { cause, ended_at } => PublicWorkflowRunEnd::Cancelled {
            cause: *cause,
            ended_at: *ended_at,
        },
        StoredWorkflowRunEnd::DeadlinePassed { cause, ended_at } => {
            PublicWorkflowRunEnd::DeadlinePassed {
                cause: *cause,
                ended_at: *ended_at,
            }
        }
        StoredWorkflowRunEnd::EndJoinNotMet { ended_at } => {
            decode_end_join_not_met(raw_value, *ended_at, codec, root)?
        }
    })
}

fn decode_end_join_not_met(
    raw_value: Option<&[u8]>,
    ended_at: DateTime<Utc>,
    codec: Option<&dyn ValueCodec>,
    root: CodecRoot,
) -> Result<PublicWorkflowRunEnd, StoredValueNotDecoded> {
    let raw = raw_value.ok_or_else(|| "an unmet end join stores no detail".to_owned())?;
    match decode_value_with_erasure(codec, raw, CodecRole::ErrorData, root)? {
        DecodedValue::Decoded(json) => {
            let detail: EndJoinNotMetDetail = serde_json::from_slice(&json)
                .map_err(|err| format!("end join detail did not decode: {err}"))?;
            let total = u32::try_from(detail.total_not_completed)
                .map_err(|_| "end join total exceeds u32".to_owned())?;
            Ok(PublicWorkflowRunEnd::EndJoinNotMet {
                not_completed: detail.not_completed_node_ids,
                total,
                ended_at,
            })
        }
        DecodedValue::Erased(erased) => {
            Ok(PublicWorkflowRunEnd::EndJoinNotMetErased { erased, ended_at })
        }
    }
}

impl StoredTaskRunState {
    /// Decodes raw codec-framed user values with `codec` into the full public state.
    pub(crate) fn decode_public(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<PublicTaskRunState, StoredValueNotDecoded> {
        let mut run = self.run.clone();
        run.idempotency_key = match self.stored_key_text.as_deref() {
            Some(raw) => Some(decode_key_with_erasure(codec, raw, self.key_codec_root)?),
            None => None,
        };
        let state = match &self.state {
            PublicTaskRunLifecycle::Live(live) => PublicTaskRunLifecycle::Live(live.clone()),
            PublicTaskRunLifecycle::Ended(end) => {
                let mut decoded_end = (**end).clone();
                decoded_end.result = match self.stored_result.as_deref() {
                    Some(raw) => Some(decode_value_with_erasure(
                        codec,
                        raw,
                        CodecRole::Output,
                        self.value_codec_root,
                    )?),
                    None => None,
                };
                decoded_end.error_data = match self.stored_error_data.as_deref() {
                    Some(raw) => Some(decode_value_with_erasure(
                        codec,
                        raw,
                        CodecRole::ErrorData,
                        self.value_codec_root,
                    )?),
                    None => None,
                };
                PublicTaskRunLifecycle::Ended(Box::new(decoded_end))
            }
        };
        Ok(PublicTaskRunState {
            run,
            state,
            limit_place: self.limit_place,
        })
    }
}

impl StoredObservedFact {
    /// Decodes any embedded state with `codec`.
    pub(crate) fn decode_public(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<ObservedFact, StoredValueNotDecoded> {
        Ok(match self {
            Self::WorkflowEnded {
                state,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => ObservedFact::WorkflowEnded {
                state: *state,
                ended_at: *ended_at,
                cancel_cause: *cancel_cause,
                deadline_cause: *deadline_cause,
                failure: failure.clone(),
                stored_result: stored_result.clone(),
                codec_root: *codec_root,
            },
            Self::WorkflowState {
                state,
                state_change_seq,
            } => ObservedFact::WorkflowState {
                state: Box::new(state.decode_public(codec)?),
                state_change_seq: *state_change_seq,
            },
            Self::WorkflowPublished {
                step_seq,
                publish_count,
                value_name_id,
                stored_value,
                codec_role,
                codec_root,
            } => ObservedFact::WorkflowPublished {
                step_seq: *step_seq,
                publish_count: *publish_count,
                value_name_id: *value_name_id,
                stored_value: stored_value.clone(),
                codec_role: *codec_role,
                codec_root: *codec_root,
            },
            Self::TaskEnded {
                outcome,
                ended_at,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result,
                codec_root,
            } => ObservedFact::TaskEnded {
                outcome: *outcome,
                ended_at: *ended_at,
                cancel_cause: *cancel_cause,
                deadline_cause: *deadline_cause,
                failure: failure.clone(),
                stored_result: stored_result.clone(),
                codec_root: *codec_root,
            },
            Self::TaskPublished {
                publish_count,
                value_name_id,
                stored_value,
                codec_root,
            } => ObservedFact::TaskPublished {
                publish_count: *publish_count,
                value_name_id: *value_name_id,
                stored_value: stored_value.clone(),
                codec_root: *codec_root,
            },
        })
    }
}

impl StoredChangeAnswer {
    /// Decodes any embedded state with `codec`.
    pub(crate) fn decode_public(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<ChangeAnswer, StoredValueNotDecoded> {
        Ok(match self {
            Self::Observed(fact) => ChangeAnswer::Observed(fact.decode_public(codec)?),
            Self::Refused(refusal) => ChangeAnswer::Refused(refusal.clone()),
            Self::Replied {
                stored_value,
                codec_root,
            } => ChangeAnswer::Replied {
                stored_value: stored_value.clone(),
                codec_root: *codec_root,
            },
            Self::ReplyNotComing {
                cause,
                receiver_end,
            } => ChangeAnswer::ReplyNotComing {
                cause: *cause,
                receiver_end: *receiver_end,
            },
            Self::ReplySignalNotFound => ChangeAnswer::ReplySignalNotFound,
            Self::EndedValueTooLarge { end } => ChangeAnswer::EndedValueTooLarge { end: *end },
        })
    }
}

impl StoredRecordedRead {
    /// Decodes any embedded state with `codec`.
    ///
    /// Errors: the text of a value that does not decode; a refused value name,
    /// which has no answer (the body gets an invalid call for it).
    pub(crate) fn decode_public(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<RecordedRead, StoredValueNotDecoded> {
        Ok(match self {
            Self::WorkflowState { state } => RecordedRead::WorkflowState {
                state: Box::new(state.decode_public(codec)?),
            },
            Self::TaskState { state } => RecordedRead::TaskState {
                state: Box::new(state.decode_public(codec)?),
            },
            Self::WorkflowPublished {
                step_seq,
                stored_value,
                codec_role,
                codec_root,
            } => RecordedRead::WorkflowPublished {
                step_seq: *step_seq,
                stored_value: stored_value.clone(),
                codec_role: *codec_role,
                codec_root: *codec_root,
            },
            Self::TaskPublished {
                publish_count,
                stored_value,
                codec_root,
            } => RecordedRead::TaskPublished {
                publish_count: *publish_count,
                stored_value: stored_value.clone(),
                codec_root: *codec_root,
            },
            Self::NotPublished => RecordedRead::NotPublished,
            Self::ValueNotDeclared {
                value_name,
                definition,
            } => {
                return Err(StoredValueNotDecoded::Unreadable(format!(
                    "the read of the published value {value_name:?} of {definition:?} was refused: \
                     it has no answer"
                )))
            }
            Self::Refused(refusal) => RecordedRead::Refused(refusal.clone()),
        })
    }
}

// ---------------------------------------------------------------------------
// Binary frame codec (`magic || meta_len || meta_json || slot_count || slots`)
// ---------------------------------------------------------------------------

/// The form of one kind of frame: its header, the most bytes that its metadata
/// has, and the width of its count of slots.
struct FrameForm {
    magic: &'static [u8; 4],
    metadata_maximum: usize,
    slot_count: SlotCountWidth,
}

/// How a frame writes the count of its slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotCountWidth {
    /// The slots of one run: at most 255.
    OneByte,
    /// The slots of up to `WAIT_MEMBER_MAXIMUM` runs, in big endian.
    FourBytes,
}

impl SlotCountWidth {
    const fn bytes(self) -> usize {
        match self {
            Self::OneByte => 1,
            Self::FourBytes => 4,
        }
    }

    /// Encodes `count` into a stack buffer and returns `(buf, len)`.
    ///
    /// Errors: a count that the width does not hold.
    fn encode_stack(self, count: usize) -> Result<([u8; 4], usize), String> {
        match self {
            Self::OneByte => {
                let count = u8::try_from(count)
                    .map_err(|_| format!("journal slot count {count} exceeds 255"))?;
                Ok(([count, 0, 0, 0], 1))
            }
            Self::FourBytes => {
                let count = u32::try_from(count)
                    .map_err(|_| format!("journal slot count {count} exceeds u32"))?;
                Ok((count.to_be_bytes(), 4))
            }
        }
    }

    /// The count at the start of `bytes`.
    ///
    /// Errors: fewer bytes than the width.
    fn read(self, bytes: &[u8]) -> Result<usize, String> {
        let truncated = || "truncated journal slot count".to_owned();
        match self {
            Self::OneByte => bytes
                .first()
                .copied()
                .map(usize::from)
                .ok_or_else(truncated),
            Self::FourBytes => {
                let count = bytes.first_chunk::<4>().ok_or_else(truncated)?;
                usize::try_from(u32::from_be_bytes(*count))
                    .map_err(|_| "journal slot count exceeds usize".to_owned())
            }
        }
    }
}

/// A recorded read: the metadata of one run.
const READ_FRAME: FrameForm = FrameForm {
    magic: JOURNAL_READ_MAGIC,
    metadata_maximum: STORED_VALUE_WRAPPER_MARGIN,
    slot_count: SlotCountWidth::OneByte,
};

/// The stored answer of one member of an open wait for all: the metadata of
/// one run.
const MEMBER_ANSWER_FRAME: FrameForm = FrameForm {
    magic: JOURNAL_OPEN_WAIT_MEMBER_MAGIC,
    metadata_maximum: STORED_VALUE_WRAPPER_MARGIN,
    slot_count: SlotCountWidth::OneByte,
};

/// A recorded wait answer: a wait for all holds the metadata and the values of
/// each of its other-run members. Only the bound of the whole frame applies to
/// the sum of the metadata, and the count of slots has four bytes.
const WAIT_ANSWER_FRAME: FrameForm = FrameForm {
    magic: JOURNAL_WAIT_ANSWER_MAGIC,
    metadata_maximum: STORED_WRAPPER_MAXIMUM,
    slot_count: SlotCountWidth::FourBytes,
};

fn encode_framed<M: Serialize>(
    form: &FrameForm,
    meta: &M,
    slots: &[&[u8]],
) -> Result<Vec<u8>, String> {
    let meta_bytes = serde_json::to_vec(meta)
        .map_err(|err| format!("journal metadata did not encode: {err}"))?;
    if meta_bytes.len() > form.metadata_maximum {
        return Err(format!(
            "journal metadata size {} exceeds its maximum {}",
            meta_bytes.len(),
            form.metadata_maximum
        ));
    }
    let (slot_count_buf, slot_count_bytes) = form.slot_count.encode_stack(slots.len())?;
    let mut total_len: usize = 4 + 4 + meta_bytes.len() + slot_count_bytes;
    for slot in slots {
        total_len = total_len
            .checked_add(4)
            .and_then(|n| n.checked_add(slot.len()))
            .ok_or_else(|| "journal frame size overflow".to_owned())?;
    }
    if total_len > STORED_WRAPPER_MAXIMUM {
        return Err(format!(
            "journal frame size {total_len} exceeds STORED_WRAPPER_MAXIMUM ({STORED_WRAPPER_MAXIMUM})"
        ));
    }
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(form.magic);
    let meta_len = u32::try_from(meta_bytes.len())
        .map_err(|_| "journal metadata length exceeds u32".to_owned())?;
    out.extend_from_slice(&meta_len.to_be_bytes());
    out.extend_from_slice(&meta_bytes);
    out.extend_from_slice(&slot_count_buf[..slot_count_bytes]);
    for slot in slots {
        let slot_len =
            u32::try_from(slot.len()).map_err(|_| "journal slot length exceeds u32".to_owned())?;
        out.extend_from_slice(&slot_len.to_be_bytes());
        out.extend_from_slice(slot);
    }
    Ok(out)
}

fn decode_framed<'a, M: serde::de::DeserializeOwned>(
    form: &FrameForm,
    bytes: &'a [u8],
) -> Result<(M, Vec<&'a [u8]>), String> {
    if bytes.len() > STORED_WRAPPER_MAXIMUM {
        return Err(format!(
            "journal frame size {} exceeds STORED_WRAPPER_MAXIMUM ({STORED_WRAPPER_MAXIMUM})",
            bytes.len()
        ));
    }
    if bytes.len() < 4 + 4 + form.slot_count.bytes() || &bytes[..4] != form.magic {
        return Err("missing or foreign journal frame header".to_owned());
    }
    let meta_len = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    if meta_len > form.metadata_maximum {
        return Err(format!(
            "journal metadata size {meta_len} exceeds its maximum {}",
            form.metadata_maximum
        ));
    }
    let meta_end = 8usize
        .checked_add(meta_len)
        .filter(|&end| end < bytes.len())
        .ok_or_else(|| "truncated journal metadata".to_owned())?;
    let meta: M = serde_json::from_slice(&bytes[8..meta_end])
        .map_err(|err| format!("journal metadata JSON did not decode: {err}"))?;
    let slot_count = form.slot_count.read(&bytes[meta_end..])?;
    let mut pos = meta_end + form.slot_count.bytes();
    // Each slot has a length of four bytes, so the frame bounds the count.
    if slot_count > (bytes.len() - pos) / 4 {
        return Err(format!(
            "journal slot count {slot_count} is above the {} bytes after it",
            bytes.len() - pos
        ));
    }
    let mut slots = Vec::with_capacity(slot_count);
    for _ in 0..slot_count {
        let len_end = pos
            .checked_add(4)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| "truncated journal slot length".to_owned())?;
        let slot_len =
            u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                as usize;
        pos = len_end;
        let data_end = pos
            .checked_add(slot_len)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| "truncated journal slot bytes".to_owned())?;
        slots.push(&bytes[pos..data_end]);
        pos = data_end;
    }
    if pos != bytes.len() {
        return Err(format!(
            "trailing {} bytes in journal frame",
            bytes.len() - pos
        ));
    }
    Ok((meta, slots))
}

fn push_slot<'a>(
    slots: &mut Vec<&'a [u8]>,
    bytes: &'a [u8],
    max_bytes: usize,
    label: &str,
) -> Result<u32, String> {
    if bytes.len() > max_bytes {
        return Err(format!(
            "{label} size {} exceeds bound {max_bytes}",
            bytes.len()
        ));
    }
    let idx = u32::try_from(slots.len())
        .map_err(|_| format!("journal slot count exceeds u32 at {label}"))?;
    slots.push(bytes);
    Ok(idx)
}

fn take_slot(slots: &[&[u8]], idx: u32, max_bytes: usize, label: &str) -> Result<Vec<u8>, String> {
    let bytes = usize::try_from(idx)
        .ok()
        .and_then(|idx| slots.get(idx).copied())
        .ok_or_else(|| format!("missing journal slot {idx} for {label}"))?;
    if bytes.len() > max_bytes {
        return Err(format!(
            "{label} size {} exceeds bound {max_bytes}",
            bytes.len()
        ));
    }
    Ok(bytes.to_vec())
}

fn write_no_slots<T: WriteWire>(val: &T) -> Result<Value, String> {
    let mut out = WireOut::new();
    let json_val = val.write(&mut out);
    if !out.into_values().is_empty() {
        return Err("journal metadata writer emitted unexpected value slots".to_owned());
    }
    Ok(json_val)
}

fn read_no_slots<T: ReadWire>(val: &Value) -> Result<T, String> {
    T::read(&Reader::root(val, ValueArea::new(&[])))
        .map_err(|err| format!("journal metadata record did not decode: {err:?}"))
}

// ---------------------------------------------------------------------------
// Metadata JSON representations (slot indices replace raw byte fields)
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct WorkflowStateMeta {
    run: Value,
    live_wake_up: Option<Value>,
    end: Option<WorkflowEndMeta>,
    key_slot: Option<u32>,
    end_value_slot: Option<u32>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WorkflowEndMeta {
    Completed {
        ended_at_micros: i64,
    },
    Failed {
        code: String,
        message: Option<String>,
        ended_at_micros: i64,
    },
    SystemFailure {
        code: Value,
        message: Option<String>,
        ended_at_micros: i64,
    },
    Cancelled {
        cause: Value,
        ended_at_micros: i64,
    },
    DeadlinePassed {
        cause: Value,
        ended_at_micros: i64,
    },
    EndJoinNotMet {
        ended_at_micros: i64,
    },
}

#[derive(Serialize, Deserialize)]
struct TaskStateMeta {
    run: Value,
    state: Value,
    limit_place: Value,
    key_codec_root: Value,
    value_codec_root: Value,
    key_slot: Option<u32>,
    result_slot: Option<u32>,
    error_data_slot: Option<u32>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ObservedFactMeta {
    WorkflowEnded {
        state: WorkflowRunState,
        ended_at_micros: i64,
        cancel_cause: Option<Value>,
        deadline_cause: Option<Value>,
        failure: Option<EndFailure>,
        result_slot: Option<u32>,
        codec_root: Uuid,
    },
    WorkflowState {
        state: WorkflowStateMeta,
        state_change_seq: i32,
    },
    WorkflowPublished {
        step_seq: i32,
        publish_count: i32,
        value_name_id: i32,
        value_slot: u32,
        codec_role: Value,
        codec_root: Uuid,
    },
    TaskEnded {
        outcome: TaskEndOutcome,
        ended_at_micros: i64,
        cancel_cause: Option<Value>,
        deadline_cause: Option<Value>,
        failure: Option<EndFailure>,
        error_data_slot: Option<u32>,
        result_slot: Option<u32>,
        codec_root: Value,
    },
    TaskPublished {
        publish_count: i32,
        value_name_id: i32,
        value_slot: u32,
        codec_root: Value,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ChangeAnswerMeta {
    Observed {
        fact: Box<ObservedFactMeta>,
    },
    Refused {
        refusal: ChangeMemberRefusal,
    },
    Replied {
        value_slot: u32,
        codec_root: Uuid,
    },
    ReplyNotComing {
        cause: ReplyNotComingCause,
        receiver_end: WorkflowRunState,
    },
    ReplySignalNotFound,
    EndedValueTooLarge {
        end: RunEndKind,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RecordedReadMeta {
    WorkflowState {
        state: WorkflowStateMeta,
    },
    TaskState {
        state: TaskStateMeta,
    },
    WorkflowPublished {
        step_seq: i32,
        value_slot: u32,
        codec_role: Value,
        codec_root: Uuid,
    },
    TaskPublished {
        publish_count: i32,
        value_slot: u32,
        codec_root: Value,
    },
    NotPublished,
    ValueNotDeclared {
        value_name: String,
        definition: String,
    },
    Refused {
        refusal: RecordedReadRefusal,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RecordedWaitAnswerMeta {
    StepEnded {
        member: usize,
    },
    TimeReached {
        reached_at_micros: i64,
    },
    Changed {
        member: usize,
        answer: Box<ChangeAnswerMeta>,
    },
    AllEnded {
        changes: Vec<(usize, ChangeAnswerMeta)>,
    },
}

fn micros_to_utc(micros: i64) -> Result<DateTime<Utc>, String> {
    DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| format!("timestamp micros {micros} out of range"))
}

// ---------------------------------------------------------------------------
// Metadata <-> Stored conversions
// ---------------------------------------------------------------------------

fn pack_workflow_end(end: &StoredWorkflowRunEnd) -> Result<WorkflowEndMeta, String> {
    Ok(match end {
        StoredWorkflowRunEnd::Completed { ended_at } => WorkflowEndMeta::Completed {
            ended_at_micros: ended_at.timestamp_micros(),
        },
        StoredWorkflowRunEnd::Failed {
            code,
            message,
            ended_at,
        } => WorkflowEndMeta::Failed {
            code: code.clone(),
            message: message.clone(),
            ended_at_micros: ended_at.timestamp_micros(),
        },
        StoredWorkflowRunEnd::SystemFailure {
            code,
            message,
            ended_at,
        } => WorkflowEndMeta::SystemFailure {
            code: write_no_slots(code)?,
            message: message.clone(),
            ended_at_micros: ended_at.timestamp_micros(),
        },
        StoredWorkflowRunEnd::Cancelled { cause, ended_at } => WorkflowEndMeta::Cancelled {
            cause: write_no_slots(&Code(*cause))?,
            ended_at_micros: ended_at.timestamp_micros(),
        },
        StoredWorkflowRunEnd::DeadlinePassed { cause, ended_at } => {
            WorkflowEndMeta::DeadlinePassed {
                cause: write_no_slots(&Code(*cause))?,
                ended_at_micros: ended_at.timestamp_micros(),
            }
        }
        StoredWorkflowRunEnd::EndJoinNotMet { ended_at } => WorkflowEndMeta::EndJoinNotMet {
            ended_at_micros: ended_at.timestamp_micros(),
        },
    })
}

fn pack_workflow_state<'a>(
    state: &'a StoredWorkflowRunState,
    slots: &mut Vec<&'a [u8]>,
) -> Result<WorkflowStateMeta, String> {
    if state.run.idempotency_key.is_some() {
        return Err(
            "StoredWorkflowRunState must keep idempotency_key in stored_key_text".to_owned(),
        );
    }
    let key_slot = match state.stored_key_text.as_deref() {
        Some(raw) => Some(push_slot(
            slots,
            raw,
            KEY_TEXT_STORED_MAXIMUM,
            "workflow idempotency_key",
        )?),
        None => None,
    };
    let end_limit = match &state.end {
        Some(StoredWorkflowRunEnd::Completed { .. }) => STORED_VALUE_MAXIMUM,
        Some(
            StoredWorkflowRunEnd::Failed { .. }
            | StoredWorkflowRunEnd::EndJoinNotMet { .. }
            | StoredWorkflowRunEnd::SystemFailure { .. }
            | StoredWorkflowRunEnd::Cancelled { .. }
            | StoredWorkflowRunEnd::DeadlinePassed { .. },
        )
        | None => STORED_WRAPPER_MAXIMUM,
    };
    let end_value_slot = match state.stored_end_value.as_deref() {
        Some(raw) => Some(push_slot(slots, raw, end_limit, "workflow end value")?),
        None => None,
    };
    let end = state.end.as_ref().map(pack_workflow_end).transpose()?;
    Ok(WorkflowStateMeta {
        run: write_no_slots(&state.run)?,
        live_wake_up: state
            .live_wake_up
            .as_ref()
            .map(write_no_slots)
            .transpose()?,
        end,
        key_slot,
        end_value_slot,
    })
}

fn unpack_workflow_end(end: WorkflowEndMeta) -> Result<StoredWorkflowRunEnd, String> {
    Ok(match end {
        WorkflowEndMeta::Completed { ended_at_micros } => StoredWorkflowRunEnd::Completed {
            ended_at: micros_to_utc(ended_at_micros)?,
        },
        WorkflowEndMeta::Failed {
            code,
            message,
            ended_at_micros,
        } => StoredWorkflowRunEnd::Failed {
            code,
            message,
            ended_at: micros_to_utc(ended_at_micros)?,
        },
        WorkflowEndMeta::SystemFailure {
            code,
            message,
            ended_at_micros,
        } => StoredWorkflowRunEnd::SystemFailure {
            code: read_no_slots(&code)?,
            message,
            ended_at: micros_to_utc(ended_at_micros)?,
        },
        WorkflowEndMeta::Cancelled {
            cause,
            ended_at_micros,
        } => StoredWorkflowRunEnd::Cancelled {
            cause: read_no_slots::<Code<CancelCause>>(&cause)?.0,
            ended_at: micros_to_utc(ended_at_micros)?,
        },
        WorkflowEndMeta::DeadlinePassed {
            cause,
            ended_at_micros,
        } => StoredWorkflowRunEnd::DeadlinePassed {
            cause: read_no_slots::<Code<DeadlineCause>>(&cause)?.0,
            ended_at: micros_to_utc(ended_at_micros)?,
        },
        WorkflowEndMeta::EndJoinNotMet { ended_at_micros } => StoredWorkflowRunEnd::EndJoinNotMet {
            ended_at: micros_to_utc(ended_at_micros)?,
        },
    })
}

fn unpack_workflow_state(
    meta: WorkflowStateMeta,
    slots: &[&[u8]],
) -> Result<StoredWorkflowRunState, String> {
    let run: PublicWorkflowRunFacts = read_no_slots(&meta.run)?;
    let live_wake_up: Option<PublicLiveWakeUp> =
        meta.live_wake_up.as_ref().map(read_no_slots).transpose()?;
    let end = meta.end.map(unpack_workflow_end).transpose()?;
    let stored_key_text = unpack_opt_slot(
        slots,
        meta.key_slot,
        KEY_TEXT_STORED_MAXIMUM,
        "workflow idempotency_key",
    )?;
    let end_limit = match &end {
        Some(StoredWorkflowRunEnd::Completed { .. }) => STORED_VALUE_MAXIMUM,
        Some(_) | None => STORED_WRAPPER_MAXIMUM,
    };
    let stored_end_value = unpack_opt_slot(slots, meta.end_value_slot, end_limit, "workflow end")?;
    Ok(StoredWorkflowRunState {
        run,
        live_wake_up,
        end,
        stored_key_text,
        stored_end_value,
    })
}

fn pack_task_state<'a>(
    state: &'a StoredTaskRunState,
    slots: &mut Vec<&'a [u8]>,
) -> Result<TaskStateMeta, String> {
    if state.run.idempotency_key.is_some() {
        return Err("StoredTaskRunState must keep idempotency_key in stored_key_text".to_owned());
    }
    if let PublicTaskRunLifecycle::Ended(end) = &state.state {
        if end.result.is_some() || end.error_data.is_some() {
            return Err("StoredTaskRunState must keep result/error_data in raw slots".to_owned());
        }
    }
    let key_slot = match state.stored_key_text.as_deref() {
        Some(raw) => Some(push_slot(
            slots,
            raw,
            KEY_TEXT_STORED_MAXIMUM,
            "task idempotency_key",
        )?),
        None => None,
    };
    let result_slot = match state.stored_result.as_deref() {
        Some(raw) => Some(push_slot(slots, raw, STORED_VALUE_MAXIMUM, "task result")?),
        None => None,
    };
    let error_data_slot = match state.stored_error_data.as_deref() {
        Some(raw) => Some(push_slot(
            slots,
            raw,
            STORED_WRAPPER_MAXIMUM,
            "task error_data",
        )?),
        None => None,
    };
    Ok(TaskStateMeta {
        run: write_no_slots(&state.run)?,
        state: write_no_slots(&state.state)?,
        limit_place: write_no_slots(&Code(state.limit_place))?,
        key_codec_root: write_no_slots(&state.key_codec_root)?,
        value_codec_root: write_no_slots(&state.value_codec_root)?,
        key_slot,
        result_slot,
        error_data_slot,
    })
}

fn unpack_task_state(meta: &TaskStateMeta, slots: &[&[u8]]) -> Result<StoredTaskRunState, String> {
    Ok(StoredTaskRunState {
        run: read_no_slots(&meta.run)?,
        state: read_no_slots(&meta.state)?,
        limit_place: read_no_slots::<Code<LimitPlace>>(&meta.limit_place)?.0,
        key_codec_root: read_no_slots(&meta.key_codec_root)?,
        value_codec_root: read_no_slots(&meta.value_codec_root)?,
        stored_key_text: meta
            .key_slot
            .map(|idx| take_slot(slots, idx, KEY_TEXT_STORED_MAXIMUM, "task idempotency_key"))
            .transpose()?,
        stored_result: meta
            .result_slot
            .map(|idx| take_slot(slots, idx, STORED_VALUE_MAXIMUM, "task result"))
            .transpose()?,
        stored_error_data: meta
            .error_data_slot
            .map(|idx| take_slot(slots, idx, STORED_WRAPPER_MAXIMUM, "task error_data"))
            .transpose()?,
    })
}

fn pack_opt_causes(
    cancel_cause: Option<CancelCause>,
    deadline_cause: Option<DeadlineCause>,
) -> Result<(Option<Value>, Option<Value>), String> {
    let cancel = cancel_cause.map(|c| write_no_slots(&Code(c))).transpose()?;
    let deadline = deadline_cause
        .map(|c| write_no_slots(&Code(c)))
        .transpose()?;
    Ok((cancel, deadline))
}

fn unpack_opt_causes(
    cancel_cause: Option<&Value>,
    deadline_cause: Option<&Value>,
) -> Result<(Option<CancelCause>, Option<DeadlineCause>), String> {
    let cancel = cancel_cause
        .map(|v| read_no_slots::<Code<CancelCause>>(v).map(|c| c.0))
        .transpose()?;
    let deadline = deadline_cause
        .map(|v| read_no_slots::<Code<DeadlineCause>>(v).map(|c| c.0))
        .transpose()?;
    Ok((cancel, deadline))
}

fn pack_opt_slot<'a>(
    slots: &mut Vec<&'a [u8]>,
    bytes: Option<&'a [u8]>,
    max_len: usize,
    label: &str,
) -> Result<Option<u32>, String> {
    bytes
        .map(|raw| push_slot(slots, raw, max_len, label))
        .transpose()
}

fn unpack_opt_slot(
    slots: &[&[u8]],
    slot: Option<u32>,
    max_len: usize,
    label: &str,
) -> Result<Option<Vec<u8>>, String> {
    slot.map(|idx| take_slot(slots, idx, max_len, label))
        .transpose()
}

fn pack_ended_observed_fact<'a>(
    fact: &'a StoredObservedFact,
    slots: &mut Vec<&'a [u8]>,
) -> Result<ObservedFactMeta, String> {
    match fact {
        StoredObservedFact::WorkflowEnded {
            state,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
            codec_root,
        } => {
            let (cancel_cause, deadline_cause) = pack_opt_causes(*cancel_cause, *deadline_cause)?;
            let result_slot = pack_opt_slot(
                slots,
                stored_result.as_deref(),
                STORED_WRAPPER_MAXIMUM,
                "workflow ended result",
            )?;
            Ok(ObservedFactMeta::WorkflowEnded {
                state: *state,
                ended_at_micros: ended_at.timestamp_micros(),
                cancel_cause,
                deadline_cause,
                failure: failure.clone(),
                result_slot,
                codec_root: *codec_root,
            })
        }
        StoredObservedFact::TaskEnded {
            outcome,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
            codec_root,
        } => {
            let (cancel_cause, deadline_cause) = pack_opt_causes(*cancel_cause, *deadline_cause)?;
            let error_data_slot = pack_opt_slot(
                slots,
                failure
                    .as_ref()
                    .and_then(|failure| failure.stored_error_data.as_deref()),
                STORED_WRAPPER_MAXIMUM,
                "task ended error data",
            )?;
            let result_slot = pack_opt_slot(
                slots,
                stored_result.as_deref(),
                STORED_WRAPPER_MAXIMUM,
                "task ended result",
            )?;
            Ok(ObservedFactMeta::TaskEnded {
                outcome: *outcome,
                ended_at_micros: ended_at.timestamp_micros(),
                cancel_cause,
                deadline_cause,
                failure: failure.as_ref().map(|failure| failure.failure.clone()),
                error_data_slot,
                result_slot,
                codec_root: write_no_slots(codec_root)?,
            })
        }
        StoredObservedFact::WorkflowState { .. }
        | StoredObservedFact::WorkflowPublished { .. }
        | StoredObservedFact::TaskPublished { .. } => {
            Err("unexpected non-ended fact in pack_ended_observed_fact".to_owned())
        }
    }
}

fn pack_observed_fact<'a>(
    fact: &'a StoredObservedFact,
    slots: &mut Vec<&'a [u8]>,
) -> Result<ObservedFactMeta, String> {
    match fact {
        StoredObservedFact::WorkflowEnded { .. } | StoredObservedFact::TaskEnded { .. } => {
            pack_ended_observed_fact(fact, slots)
        }
        StoredObservedFact::WorkflowState {
            state,
            state_change_seq,
        } => Ok(ObservedFactMeta::WorkflowState {
            state: pack_workflow_state(state, slots)?,
            state_change_seq: *state_change_seq,
        }),
        StoredObservedFact::WorkflowPublished {
            step_seq,
            publish_count,
            value_name_id,
            stored_value,
            codec_role,
            codec_root,
        } => Ok(ObservedFactMeta::WorkflowPublished {
            step_seq: *step_seq,
            publish_count: *publish_count,
            value_name_id: *value_name_id,
            value_slot: push_slot(
                slots,
                stored_value,
                STORED_VALUE_MAXIMUM,
                "workflow published",
            )?,
            codec_role: write_no_slots(&Code(*codec_role))?,
            codec_root: *codec_root,
        }),
        StoredObservedFact::TaskPublished {
            publish_count,
            value_name_id,
            stored_value,
            codec_root,
        } => Ok(ObservedFactMeta::TaskPublished {
            publish_count: *publish_count,
            value_name_id: *value_name_id,
            value_slot: push_slot(slots, stored_value, STORED_VALUE_MAXIMUM, "task published")?,
            codec_root: write_no_slots(codec_root)?,
        }),
    }
}

/// The codec role that the metadata of a published value holds. Pure.
fn read_codec_role(stored: &Value) -> Result<CodecRole, String> {
    read_no_slots::<Code<CodecRole>>(stored).map(|role| role.0)
}

/// The failure of a stored task end: its code and message from the metadata,
/// its error data from its slot. Pure.
///
/// Errors: a failed end with no failure, or a failure of another end; error data of
/// a task end that has no failure; a missing slot.
fn unpack_task_failure(
    outcome: TaskEndOutcome,
    failure: Option<EndFailure>,
    error_data_slot: Option<u32>,
    slots: &[&[u8]],
) -> Result<Option<TaskEndFailure>, String> {
    if matches!(outcome, TaskEndOutcome::Failed) != failure.is_some() {
        return Err(format!(
            "the stored task end with the outcome {outcome:?} holds the failure {failure:?}"
        ));
    }
    let stored_error_data = unpack_opt_slot(
        slots,
        error_data_slot,
        STORED_WRAPPER_MAXIMUM,
        "task ended error data",
    )?;
    match (failure, stored_error_data) {
        (Some(failure), stored_error_data) => Ok(Some(TaskEndFailure {
            failure,
            stored_error_data,
        })),
        (None, None) => Ok(None),
        (None, Some(_)) => Err(format!(
            "the stored task end with the outcome {outcome:?} holds error data without a failure"
        )),
    }
}

fn unpack_ended_observed_fact(
    meta: ObservedFactMeta,
    slots: &[&[u8]],
) -> Result<StoredObservedFact, String> {
    match meta {
        ObservedFactMeta::WorkflowEnded {
            state,
            ended_at_micros,
            cancel_cause,
            deadline_cause,
            failure,
            result_slot,
            codec_root,
        } => {
            let (cancel_cause, deadline_cause) =
                unpack_opt_causes(cancel_cause.as_ref(), deadline_cause.as_ref())?;
            if matches!(state, WorkflowRunState::Failed) != failure.is_some() {
                return Err(format!(
                    "the stored workflow end in state {state:?} holds the failure {failure:?}"
                ));
            }
            Ok(StoredObservedFact::WorkflowEnded {
                state,
                ended_at: micros_to_utc(ended_at_micros)?,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result: unpack_opt_slot(
                    slots,
                    result_slot,
                    STORED_WRAPPER_MAXIMUM,
                    "workflow ended result",
                )?,
                codec_root,
            })
        }
        ObservedFactMeta::TaskEnded {
            outcome,
            ended_at_micros,
            cancel_cause,
            deadline_cause,
            failure,
            error_data_slot,
            result_slot,
            codec_root,
        } => {
            let (cancel_cause, deadline_cause) =
                unpack_opt_causes(cancel_cause.as_ref(), deadline_cause.as_ref())?;
            let failure = unpack_task_failure(outcome, failure, error_data_slot, slots)?;
            Ok(StoredObservedFact::TaskEnded {
                outcome,
                ended_at: micros_to_utc(ended_at_micros)?,
                cancel_cause,
                deadline_cause,
                failure,
                stored_result: unpack_opt_slot(
                    slots,
                    result_slot,
                    STORED_WRAPPER_MAXIMUM,
                    "task ended result",
                )?,
                codec_root: read_no_slots(&codec_root)?,
            })
        }
        ObservedFactMeta::WorkflowState { .. }
        | ObservedFactMeta::WorkflowPublished { .. }
        | ObservedFactMeta::TaskPublished { .. } => {
            Err("unexpected non-ended fact in unpack_ended_observed_fact".to_owned())
        }
    }
}

fn unpack_observed_fact(
    meta: ObservedFactMeta,
    slots: &[&[u8]],
) -> Result<StoredObservedFact, String> {
    match meta {
        ObservedFactMeta::WorkflowEnded { .. } | ObservedFactMeta::TaskEnded { .. } => {
            unpack_ended_observed_fact(meta, slots)
        }
        ObservedFactMeta::WorkflowState {
            state,
            state_change_seq,
        } => Ok(StoredObservedFact::WorkflowState {
            state: Box::new(unpack_workflow_state(state, slots)?),
            state_change_seq,
        }),
        ObservedFactMeta::WorkflowPublished {
            step_seq,
            publish_count,
            value_name_id,
            value_slot,
            codec_role,
            codec_root,
        } => Ok(StoredObservedFact::WorkflowPublished {
            step_seq,
            publish_count,
            value_name_id,
            stored_value: take_slot(
                slots,
                value_slot,
                STORED_VALUE_MAXIMUM,
                "workflow published",
            )?,
            codec_role: read_codec_role(&codec_role)?,
            codec_root,
        }),
        ObservedFactMeta::TaskPublished {
            publish_count,
            value_name_id,
            value_slot,
            codec_root,
        } => Ok(StoredObservedFact::TaskPublished {
            publish_count,
            value_name_id,
            stored_value: take_slot(slots, value_slot, STORED_VALUE_MAXIMUM, "task published")?,
            codec_root: read_no_slots(&codec_root)?,
        }),
    }
}

fn pack_change_answer<'a>(
    answer: &'a StoredChangeAnswer,
    slots: &mut Vec<&'a [u8]>,
) -> Result<ChangeAnswerMeta, String> {
    Ok(match answer {
        StoredChangeAnswer::Observed(fact) => ChangeAnswerMeta::Observed {
            fact: Box::new(pack_observed_fact(fact, slots)?),
        },
        StoredChangeAnswer::Refused(refusal) => ChangeAnswerMeta::Refused {
            refusal: refusal.clone(),
        },
        StoredChangeAnswer::Replied {
            stored_value,
            codec_root,
        } => ChangeAnswerMeta::Replied {
            value_slot: push_slot(slots, stored_value, STORED_WRAPPER_MAXIMUM, "reply value")?,
            codec_root: *codec_root,
        },
        StoredChangeAnswer::ReplyNotComing {
            cause,
            receiver_end,
        } => ChangeAnswerMeta::ReplyNotComing {
            cause: *cause,
            receiver_end: *receiver_end,
        },
        StoredChangeAnswer::ReplySignalNotFound => ChangeAnswerMeta::ReplySignalNotFound,
        StoredChangeAnswer::EndedValueTooLarge { end } => {
            ChangeAnswerMeta::EndedValueTooLarge { end: *end }
        }
    })
}

fn unpack_change_answer(
    meta: ChangeAnswerMeta,
    slots: &[&[u8]],
) -> Result<StoredChangeAnswer, String> {
    Ok(match meta {
        ChangeAnswerMeta::Observed { fact } => {
            StoredChangeAnswer::Observed(unpack_observed_fact(*fact, slots)?)
        }
        ChangeAnswerMeta::Refused { refusal } => StoredChangeAnswer::Refused(refusal),
        ChangeAnswerMeta::Replied {
            value_slot,
            codec_root,
        } => StoredChangeAnswer::Replied {
            stored_value: take_slot(slots, value_slot, STORED_WRAPPER_MAXIMUM, "reply value")?,
            codec_root,
        },
        ChangeAnswerMeta::ReplyNotComing {
            cause,
            receiver_end,
        } => StoredChangeAnswer::ReplyNotComing {
            cause,
            receiver_end,
        },
        ChangeAnswerMeta::ReplySignalNotFound => StoredChangeAnswer::ReplySignalNotFound,
        ChangeAnswerMeta::EndedValueTooLarge { end } => {
            StoredChangeAnswer::EndedValueTooLarge { end }
        }
    })
}

// ---------------------------------------------------------------------------
// Top-level encode / decode entry points (`HJR1`, `HWR2`, `HWA3`)
// ---------------------------------------------------------------------------

impl StoredRecordedRead {
    /// Encodes a recorded read into an `HJR1` binary-framed journal envelope.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let mut slots: Vec<&[u8]> = Vec::new();
        let meta = match self {
            Self::WorkflowState { state } => RecordedReadMeta::WorkflowState {
                state: pack_workflow_state(state, &mut slots)?,
            },
            Self::TaskState { state } => RecordedReadMeta::TaskState {
                state: pack_task_state(state, &mut slots)?,
            },
            Self::WorkflowPublished {
                step_seq,
                stored_value,
                codec_role,
                codec_root,
            } => RecordedReadMeta::WorkflowPublished {
                step_seq: *step_seq,
                value_slot: push_slot(
                    &mut slots,
                    stored_value,
                    STORED_VALUE_MAXIMUM,
                    "workflow published value",
                )?,
                codec_role: write_no_slots(&Code(*codec_role))?,
                codec_root: *codec_root,
            },
            Self::TaskPublished {
                publish_count,
                stored_value,
                codec_root,
            } => RecordedReadMeta::TaskPublished {
                publish_count: *publish_count,
                value_slot: push_slot(
                    &mut slots,
                    stored_value,
                    STORED_VALUE_MAXIMUM,
                    "task published value",
                )?,
                codec_root: write_no_slots(codec_root)?,
            },
            Self::NotPublished => RecordedReadMeta::NotPublished,
            Self::ValueNotDeclared {
                value_name,
                definition,
            } => RecordedReadMeta::ValueNotDeclared {
                value_name: value_name.clone(),
                definition: definition.clone(),
            },
            Self::Refused(refusal) => RecordedReadMeta::Refused {
                refusal: refusal.clone(),
            },
        };
        encode_framed(&READ_FRAME, &meta, &slots)
    }

    /// Decodes an `HJR1` binary-framed journal envelope.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let (meta, slots): (RecordedReadMeta, _) = decode_framed(&READ_FRAME, bytes)?;
        Ok(match meta {
            RecordedReadMeta::WorkflowState { state } => Self::WorkflowState {
                state: Box::new(unpack_workflow_state(state, &slots)?),
            },
            RecordedReadMeta::TaskState { state } => Self::TaskState {
                state: Box::new(unpack_task_state(&state, &slots)?),
            },
            RecordedReadMeta::WorkflowPublished {
                step_seq,
                value_slot,
                codec_role,
                codec_root,
            } => Self::WorkflowPublished {
                step_seq,
                stored_value: take_slot(
                    &slots,
                    value_slot,
                    STORED_VALUE_MAXIMUM,
                    "workflow published value",
                )?,
                codec_role: read_codec_role(&codec_role)?,
                codec_root,
            },
            RecordedReadMeta::TaskPublished {
                publish_count,
                value_slot,
                codec_root,
            } => Self::TaskPublished {
                publish_count,
                stored_value: take_slot(
                    &slots,
                    value_slot,
                    STORED_VALUE_MAXIMUM,
                    "task published value",
                )?,
                codec_root: read_no_slots(&codec_root)?,
            },
            RecordedReadMeta::NotPublished => Self::NotPublished,
            RecordedReadMeta::ValueNotDeclared {
                value_name,
                definition,
            } => Self::ValueNotDeclared {
                value_name,
                definition,
            },
            RecordedReadMeta::Refused { refusal } => Self::Refused(refusal),
        })
    }
}

impl StoredChangeAnswer {
    /// Encodes one open `WaitAll` member answer into an `HWR2` binary frame.
    pub(crate) fn encode_member_answer(&self) -> Result<Vec<u8>, String> {
        let mut slots: Vec<&[u8]> = Vec::new();
        let meta = pack_change_answer(self, &mut slots)?;
        encode_framed(&MEMBER_ANSWER_FRAME, &meta, &slots)
    }

    /// The size of the `HWR2` frame of this answer, with no copy of its values.
    ///
    /// Errors: a slot over its bound, or metadata that does not encode.
    pub(crate) fn member_answer_bytes(&self) -> Result<usize, String> {
        let mut slots: Vec<&[u8]> = Vec::new();
        let meta = pack_change_answer(self, &mut slots)?;
        let meta = serde_json::to_vec(&meta)
            .map_err(|err| format!("wait member metadata did not serialize: {err}"))?;
        let values: usize = slots.iter().map(|slot| 4 + slot.len()).sum();
        Ok(FRAME_HEADER_BYTES + meta.len() + values)
    }

    /// This answer without its value, when it is the end of a run; none for
    /// another answer. Pure.
    pub(crate) fn end_without_value(&self) -> Option<Self> {
        let end = match self {
            Self::Observed(StoredObservedFact::WorkflowEnded { state, .. }) => state.end_kind()?,
            Self::Observed(StoredObservedFact::TaskEnded { outcome, .. }) => match outcome {
                TaskEndOutcome::Completed => RunEndKind::Completed,
                TaskEndOutcome::Failed => RunEndKind::Failed,
                TaskEndOutcome::Cancelled => RunEndKind::Cancelled,
                TaskEndOutcome::Expired => RunEndKind::DeadlinePassed,
            },
            Self::EndedValueTooLarge { end } => *end,
            Self::Observed(
                StoredObservedFact::WorkflowState { .. }
                | StoredObservedFact::WorkflowPublished { .. }
                | StoredObservedFact::TaskPublished { .. },
            )
            | Self::Refused(_)
            | Self::Replied { .. }
            | Self::ReplyNotComing { .. }
            | Self::ReplySignalNotFound => return None,
        };
        Some(Self::EndedValueTooLarge { end })
    }

    /// Decodes one `HWR2` open `WaitAll` member answer.
    pub(crate) fn decode_member_answer(bytes: &[u8]) -> Result<Self, String> {
        let (meta, slots): (ChangeAnswerMeta, _) = decode_framed(&MEMBER_ANSWER_FRAME, bytes)?;
        unpack_change_answer(meta, &slots)
    }

    /// The stored form of [`Self::Replied`] up to its value, for a value of
    /// `value_bytes` bytes. The value is the last part of the frame, so the database
    /// writes the whole answer from these bytes and the stored reply. Pure.
    ///
    /// Errors: the text that names an answer above the bound of a frame.
    pub(crate) fn reply_up_to_its_value(
        codec_root: Uuid,
        value_bytes: usize,
    ) -> Result<Vec<u8>, String> {
        let with_an_empty_value = Self::Replied {
            stored_value: Vec::new(),
            codec_root,
        };
        let mut frame = with_an_empty_value.encode_member_answer()?;
        let whole = frame.len().saturating_add(value_bytes);
        let length = match (whole <= STORED_WRAPPER_MAXIMUM, u32::try_from(value_bytes)) {
            (true, Ok(length)) => length.to_be_bytes(),
            (false, _) | (true, Err(_)) => {
                return Err(format!(
                    "the stored answer of a reply has {whole} bytes, above \
                     STORED_WRAPPER_MAXIMUM ({STORED_WRAPPER_MAXIMUM})"
                ))
            }
        };
        // The length of the value is the last field before it.
        frame.truncate(frame.len() - length.len());
        frame.extend_from_slice(&length);
        Ok(frame)
    }
}

impl StoredRecordedWaitAnswer {
    /// Encodes a recorded wait outcome into an `HWA3` binary frame.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let mut slots: Vec<&[u8]> = Vec::new();
        let meta = match self {
            Self::StepEnded { member } => RecordedWaitAnswerMeta::StepEnded { member: *member },
            Self::TimeReached { reached_at_micros } => RecordedWaitAnswerMeta::TimeReached {
                reached_at_micros: *reached_at_micros,
            },
            Self::Changed { member, answer } => RecordedWaitAnswerMeta::Changed {
                member: *member,
                answer: Box::new(pack_change_answer(answer, &mut slots)?),
            },
            Self::AllEnded { changes } => {
                let mut packed = Vec::with_capacity(changes.len());
                for (member, answer) in changes {
                    packed.push((*member, pack_change_answer(answer, &mut slots)?));
                }
                RecordedWaitAnswerMeta::AllEnded { changes: packed }
            }
        };
        encode_framed(&WAIT_ANSWER_FRAME, &meta, &slots)
    }

    /// Decodes an `HWA3` recorded wait outcome.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, String> {
        let (meta, slots): (RecordedWaitAnswerMeta, _) = decode_framed(&WAIT_ANSWER_FRAME, bytes)?;
        Ok(match meta {
            RecordedWaitAnswerMeta::StepEnded { member } => Self::StepEnded { member },
            RecordedWaitAnswerMeta::TimeReached { reached_at_micros } => {
                Self::TimeReached { reached_at_micros }
            }
            RecordedWaitAnswerMeta::Changed { member, answer } => Self::Changed {
                member,
                answer: unpack_change_answer(*answer, &slots)?,
            },
            RecordedWaitAnswerMeta::AllEnded { changes } => {
                let mut unpacked = Vec::with_capacity(changes.len());
                for (member, answer) in changes {
                    unpacked.push((member, unpack_change_answer(answer, &slots)?));
                }
                Self::AllEnded { changes: unpacked }
            }
        })
    }
}

/// Checks whether `bytes` starts with an empty-payload marker (`{}`). Used by
/// tests only to assert no pre-change JSON record passes decoding.
#[cfg(test)]
pub(crate) fn sample_legacy_json() -> Vec<u8> {
    serde_json::to_vec(&json!({"WorkflowState": {"state": "Active"}})).expect("json")
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::broker::registries::WorkflowForm;
    use crate::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
    use crate::core::defaults::{ERROR_MESSAGE_MAXIMUM, WAIT_MEMBER_MAXIMUM};
    use crate::core::history::reads::detail::RunQueue;
    use crate::core::lifecycle::attempt::AttemptQueueState;
    use crate::core::task::info::{InvocationKind, TaskRunOrigin};
    use crate::core::value_codec::{encode_stored_bytes, ValueCodec, CODEC_HEADER_CUSTOM};
    use crate::operations::reads::public_state::{
        OperationKey, PublicLiveAttempt, PublicRunOrigin, PublicTaskRunEnd,
    };
    use crate::workflow_engine::change_waiters::{FailureMessage, TokenMismatch};

    struct XorCodec {
        key: u8,
        erased: bool,
    }

    impl ValueCodec for XorCodec {
        fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            plain.iter().map(|b| b ^ self.key).collect()
        }

        fn decode(&self, encoded: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            if self.erased {
                return None;
            }
            Some(encoded.iter().map(|b| b ^ self.key).collect())
        }
    }

    fn ts(micros: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp_micros(micros).expect("valid ts")
    }

    /// The root of a task run that is the rerun of another one.
    fn chain_root() -> CodecRoot {
        CodecRoot::task_run(Uuid::from_u128(12))
    }

    fn sample_workflow_state(
        key_bytes: Option<Vec<u8>>,
        end_bytes: Option<Vec<u8>>,
    ) -> StoredWorkflowRunState {
        let id = Uuid::from_u128(10);
        StoredWorkflowRunState {
            run: PublicWorkflowRunFacts {
                workflow_run_id: id,
                root_workflow_run_id: id,
                workflow_name: "wf.alpha".to_owned(),
                version: 1,
                form: WorkflowForm::DurableFunction,
                origin: PublicRunOrigin::SentByCaller,
                idempotency_key: None,
                depth: 0,
                state: WorkflowRunState::Completed,
                state_code: WorkflowRunStateCode::Ended,
                allowed_commands: Vec::new(),
                end_kind: Some(RunEndKind::Completed),
                limit_place: LimitPlace::NoRunLimit,
                build_stage: None,
                segment: Some(1),
                segment_first_seq: Some(0),
                open_steps: 0,
                failed_steps: 0,
                pause_reason: None,
                pause_event_seq: None,
                quarantine: None,
                pending_version: None,
                end_requested_at: None,
                intended_end: None,
                ending_task_policy: None,
                trace_id: None,
                started_at: ts(1_000_000),
                due_at: ts(1_000_000),
                ended_at: Some(ts(2_000_000)),
                ending_started_at: None,
                deadline: None,
                end_window_ends_at: None,
                wake_up_began_at: None,
                wake_up_worker_id: None,
                wake_up_crash_count: 0,
                wake_up_suspect_count: 0,
            },
            live_wake_up: None,
            end: Some(StoredWorkflowRunEnd::Completed {
                ended_at: ts(2_000_000),
            }),
            stored_key_text: key_bytes,
            stored_end_value: end_bytes,
        }
    }

    fn sample_task_state(
        key_bytes: Option<Vec<u8>>,
        result_bytes: Option<Vec<u8>>,
    ) -> StoredTaskRunState {
        let id = Uuid::from_u128(20);
        let root = CodecRoot::task_run(id);
        StoredTaskRunState {
            run: PublicTaskRunFacts {
                task_run_id: id,
                task_name: "t.beta".to_owned(),
                queue: RunQueue::Named("default".to_owned()),
                operation_key: OperationKey::of_chain_root(id),
                idempotency_key: None,
                priority: 10,
                max_attempts: 3,
                origin: PublicRunOrigin::SentByCaller,
                invocation: InvocationKind::Queued,
                trace_id: None,
                sent_at: ts(3_000_000),
                due_at: ts(3_000_000),
                deadline: None,
                deadline_scope: None,
            },
            state: PublicTaskRunLifecycle::Ended(Box::new(PublicTaskRunEnd {
                task_run_id: id,
                origin: TaskRunOrigin::Send,
                outcome: RunEndKind::Completed,
                ended_by: crate::catalog::EndedBy::Worker,
                ended_at: ts(4_000_000),
                final_attempt: Some(1),
                claims: Some(1),
                worker_id: Some(7),
                claimed_at: Some(ts(3_100_000)),
                began_at: Some(ts(3_200_000)),
                ended_how: None,
                exit_kind: None,
                exit_value: None,
                cause: crate::feed::event::TaskRunEndCause::NoCause,
                error_code: None,
                error_message: None,
                result: None,
                error_data: None,
            })),
            limit_place: LimitPlace::NoRunLimit,
            key_codec_root: root,
            value_codec_root: root,
            stored_key_text: key_bytes,
            stored_result: result_bytes,
            stored_error_data: None,
        }
    }

    fn encode_secret(codec: &XorCodec, role: CodecRole, root: CodecRoot, plain: &[u8]) -> Vec<u8> {
        let ct = encode_stored_bytes(Some(codec), plain, &CodecContext::new(role, root), None)
            .expect("encode secret");
        assert_eq!(ct[0], CODEC_HEADER_CUSTOM);
        ct
    }

    #[test]
    fn workflow_and_task_journal_states_keep_ciphertext_and_support_erasure() {
        let codec = XorCodec {
            key: 0x5A,
            erased: false,
        };
        let wf_root = CodecRoot::workflow_run(Uuid::from_u128(10));
        let key_ct = encode_secret(&codec, CodecRole::KeyText, wf_root, b"secret-key");
        let val_ct = encode_secret(&codec, CodecRole::Output, wf_root, br#"{"secret":42}"#);

        let read = StoredRecordedRead::WorkflowState {
            state: Box::new(sample_workflow_state(Some(key_ct), Some(val_ct))),
        };
        let encoded = read.encode().expect("encode HJR1");
        assert_eq!(&encoded[..4], JOURNAL_READ_MAGIC);
        assert!(!encoded.windows(b"secret".len()).any(|w| w == b"secret"));

        let decoded = StoredRecordedRead::decode(&encoded).expect("decode HJR1");
        assert_eq!(decoded, read);
        let RecordedRead::WorkflowState { state: pub_state } =
            decoded.decode_public(Some(&codec)).expect("decode public")
        else {
            panic!("expected WorkflowState");
        };
        assert_eq!(
            pub_state.run.idempotency_key,
            Some(RunKeyText::Decoded("secret-key".to_owned()))
        );
        assert_eq!(
            pub_state.end,
            Some(PublicWorkflowRunEnd::Completed {
                value: Some(DecodedValue::Decoded(br#"{"secret":42}"#.to_vec())),
                ended_at: ts(2_000_000),
            })
        );

        let erased = XorCodec {
            key: 0x5A,
            erased: true,
        };
        let RecordedRead::WorkflowState { state: e_state } =
            decoded.decode_public(Some(&erased)).expect("decode erased")
        else {
            panic!("expected WorkflowState");
        };
        assert!(matches!(
            e_state.run.idempotency_key,
            Some(RunKeyText::Erased(_))
        ));
        assert!(matches!(
            e_state.end,
            Some(PublicWorkflowRunEnd::Completed {
                value: Some(DecodedValue::Erased(_)),
                ..
            })
        ));
    }

    #[test]
    fn task_state_and_wait_answers_round_trip_and_reject_old_headers() {
        let task_read = StoredRecordedRead::TaskState {
            state: Box::new(sample_task_state(None, Some(b"\x00{\"ok\":1}".to_vec()))),
        };
        let task_bytes = task_read.encode().expect("encode task HJR1");
        assert_eq!(
            StoredRecordedRead::decode(&task_bytes).expect("decode task HJR1"),
            task_read
        );
        assert!(StoredRecordedRead::decode(&sample_legacy_json()).is_err());

        let member = StoredChangeAnswer::Observed(StoredObservedFact::WorkflowEnded {
            state: WorkflowRunState::Cancelled,
            ended_at: ts(9_000_000),
            cancel_cause: Some(CancelCause::CancelledByOperator),
            deadline_cause: None,
            failure: None,
            stored_result: None,
            codec_root: Uuid::from_u128(10),
        });
        let hwr2 = member.encode_member_answer().expect("encode HWR2");
        assert_eq!(&hwr2[..4], JOURNAL_OPEN_WAIT_MEMBER_MAGIC);
        assert_eq!(
            StoredChangeAnswer::decode_member_answer(&hwr2).expect("decode HWR2"),
            member
        );
        assert!(StoredChangeAnswer::decode_member_answer(b"HWR1{}").is_err());

        let wait_ans = StoredRecordedWaitAnswer::Changed {
            member: 0,
            answer: member.clone(),
        };
        let hwa3 = wait_ans.encode().expect("encode HWA3");
        assert_eq!(&hwa3[..4], JOURNAL_WAIT_ANSWER_MAGIC);
        assert_eq!(
            StoredRecordedWaitAnswer::decode(&hwa3).expect("decode HWA3"),
            wait_ans
        );
        assert!(StoredRecordedWaitAnswer::decode(b"HWA1{}").is_err());

        let live = PublicTaskRunLifecycle::Live(PublicLiveAttempt {
            state: AttemptQueueState::Waiting,
            state_code: TaskRunStateCode::Waiting,
            attempt: 1,
            claims: 0,
            suspect_count: 0,
            due_at: ts(5_000_000),
            arrives_at: None,
            parked_at: None,
            claimed_at: None,
            begun_at: None,
            lease_until: None,
            stop_requested_at: None,
            stop_cause: None,
            worker_id: None,
            deadline: None,
        });
        let mut live_task = sample_task_state(None, None);
        live_task.state = live;
        let live_read = StoredRecordedRead::TaskState {
            state: Box::new(live_task),
        };
        let live_bytes = live_read.encode().expect("encode live task");
        assert_eq!(
            StoredRecordedRead::decode(&live_bytes).expect("decode live task"),
            live_read
        );
    }

    #[test]
    fn a_published_fact_keeps_its_value_name_id_through_the_journal() {
        let workflow = StoredChangeAnswer::Observed(StoredObservedFact::WorkflowPublished {
            step_seq: 3,
            publish_count: 2,
            value_name_id: 41,
            stored_value: b"w".to_vec(),
            codec_role: CodecRole::SignalPayload,
            codec_root: Uuid::from_u128(10),
        });
        let task = StoredChangeAnswer::Observed(StoredObservedFact::TaskPublished {
            publish_count: 5,
            value_name_id: 42,
            stored_value: b"t".to_vec(),
            codec_root: chain_root(),
        });
        for answer in [workflow, task] {
            let bytes = answer.encode_member_answer().expect("encode");
            assert_eq!(
                StoredChangeAnswer::decode_member_answer(&bytes).expect("decode"),
                answer,
                "the replay reads the id that was recorded"
            );
        }
    }

    #[test]
    fn a_refused_read_keeps_the_definition_that_the_run_has_through_the_journal() {
        let refused = StoredRecordedRead::Refused(RecordedReadRefusal::RunOfAnotherDefinition {
            found: crate::refusal::RegisteredName::new("dur.peer".to_owned()).expect("a name"),
        });
        let bytes = refused.encode().expect("encode");
        assert_eq!(StoredRecordedRead::decode(&bytes).expect("decode"), refused);
    }

    #[test]
    fn each_refusal_of_a_wait_member_is_the_same_after_the_journal() {
        let found = crate::refusal::RegisteredName::new("dur.peer".to_owned()).expect("a name");
        let mut refusals = vec![
            ChangeMemberRefusal::RunNotFound,
            ChangeMemberRefusal::RunNotFoundMayStillCommit,
            ChangeMemberRefusal::RunDroppedByRetention,
            ChangeMemberRefusal::RunDroppedOutsideRetention,
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp,
            ChangeMemberRefusal::RunOfAnotherDefinition { found },
            ChangeMemberRefusal::PublishedValueNotDeclared {
                value_name: "status".to_owned(),
                definition: "dur.peer".to_owned(),
            },
        ];
        refusals.extend(
            TokenMismatch::ALL.map(|cause| ChangeMemberRefusal::TokenOfAnotherRun { cause }),
        );
        for refusal in refusals {
            let refused = StoredChangeAnswer::Refused(refusal);
            let bytes = refused.encode_member_answer().expect("encode");
            assert_eq!(
                StoredChangeAnswer::decode_member_answer(&bytes).expect("decode"),
                refused
            );
        }
    }

    #[test]
    fn a_refused_value_name_is_the_same_after_the_journal_and_has_no_answer() {
        let refused = StoredRecordedRead::ValueNotDeclared {
            value_name: "status".to_owned(),
            definition: "dur.peer".to_owned(),
        };
        let bytes = refused.encode().expect("encode");
        assert_eq!(StoredRecordedRead::decode(&bytes).expect("decode"), refused);
        assert!(refused.decode_public(None).is_err());
    }

    #[test]
    fn a_failed_task_end_keeps_its_error_data_through_the_journal() {
        let failed = |stored_error_data: Option<Vec<u8>>| {
            StoredChangeAnswer::Observed(StoredObservedFact::TaskEnded {
                outcome: TaskEndOutcome::Failed,
                ended_at: ts(9_000_000),
                cancel_cause: None,
                deadline_cause: None,
                failure: Some(TaskEndFailure {
                    failure: EndFailure {
                        code: "MY_ERROR".to_owned(),
                        message: crate::workflow_engine::change_waiters::FailureMessage::NotGiven,
                    },
                    stored_error_data,
                }),
                stored_result: None,
                codec_root: chain_root(),
            })
        };
        for answer in [failed(Some(b"\x00{\"why\":1}".to_vec())), failed(None)] {
            let bytes = answer.encode_member_answer().expect("encode");
            assert_eq!(
                StoredChangeAnswer::decode_member_answer(&bytes).expect("decode"),
                answer
            );
        }
    }

    /// The answer of a member whose run failed with `message`.
    fn failed_with(message: &str) -> StoredChangeAnswer {
        StoredChangeAnswer::Observed(StoredObservedFact::WorkflowEnded {
            state: WorkflowRunState::Failed,
            ended_at: ts(9_000_000),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::Given(message.to_owned()),
            }),
            stored_result: None,
            codec_root: Uuid::from_u128(10),
        })
    }

    /// The longest messages of 17 runs together pass the bound of the metadata
    /// of one run. A control character has the longest JSON text of all
    /// characters: 6 bytes for its one byte.
    #[test]
    fn the_answer_of_a_wait_for_all_holds_the_longest_failure_message_of_each_run() {
        const RUNS: usize = 64;
        for character in ["x", "\u{1}"] {
            let failed = failed_with(&character.repeat(ERROR_MESSAGE_MAXIMUM));
            let answer = StoredRecordedWaitAnswer::AllEnded {
                changes: (0..RUNS).map(|member| (member, failed.clone())).collect(),
            };
            let encoded = answer.encode().expect("the answer fits its record");
            let decoded = StoredRecordedWaitAnswer::decode(&encoded).expect("the answer reads");
            assert!(
                decoded == answer,
                "{character:?}: the replay reads the answer"
            );
        }
    }

    /// The answer of a member whose task run completed with `value`.
    fn completed_with(value: &[u8]) -> StoredChangeAnswer {
        StoredChangeAnswer::Observed(StoredObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            ended_at: ts(9_000_000),
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
            stored_result: Some(value.to_vec()),
            codec_root: chain_root(),
        })
    }

    #[test]
    fn the_answer_of_a_wait_for_all_holds_a_value_of_each_of_its_members() {
        let answer = StoredRecordedWaitAnswer::AllEnded {
            changes: (0..WAIT_MEMBER_MAXIMUM)
                .map(|member| (member, completed_with(&member.to_be_bytes())))
                .collect(),
        };
        let encoded = answer.encode().expect("the answer fits its record");
        let decoded = StoredRecordedWaitAnswer::decode(&encoded).expect("the answer reads");
        assert!(
            decoded == answer,
            "the replay reads the value of each member"
        );
    }

    #[test]
    fn the_answer_of_one_member_counts_its_values_in_one_byte() {
        let encoded = completed_with(b"7")
            .encode_member_answer()
            .expect("the answer fits its record");
        let metadata = u32::from_be_bytes([encoded[4], encoded[5], encoded[6], encoded[7]]);
        let metadata = usize::try_from(metadata).expect("a small size");
        assert_eq!(encoded.len(), FRAME_HEADER_BYTES + metadata + 4 + 1);
        assert_eq!(encoded[8 + metadata], 1);
    }

    #[test]
    fn a_count_of_values_that_the_frame_cannot_hold_is_refused() {
        let empty = StoredRecordedWaitAnswer::AllEnded {
            changes: Vec::new(),
        };
        let mut encoded = empty.encode().expect("the answer fits its record");
        let count = encoded.len() - 4;
        encoded[count..].copy_from_slice(&u32::MAX.to_be_bytes());
        let refused = StoredRecordedWaitAnswer::decode(&encoded).expect_err("no value is there");
        assert!(refused.contains("journal slot count"), "{refused}");
    }

    /// The answer of one member has the metadata of one run, so its bound is
    /// the bound of one run.
    #[test]
    fn the_answer_of_one_member_refuses_metadata_over_the_bound_of_one_run() {
        let refused = failed_with(&"x".repeat(STORED_VALUE_WRAPPER_MARGIN))
            .encode_member_answer()
            .expect_err("the metadata is over the bound of one run");
        assert!(refused.contains("journal metadata size"), "{refused}");
    }

    /// The database writes the answer of a reply from its first bytes and the stored
    /// value.
    #[test]
    fn the_answer_of_a_reply_is_its_first_bytes_and_then_its_value() {
        let codec_root = Uuid::from_u128(7);
        for value_bytes in [0, 1, 255, 70_000] {
            let stored_value = vec![9; value_bytes];
            let mut written = StoredChangeAnswer::reply_up_to_its_value(codec_root, value_bytes)
                .expect("the answer is within its bound");
            written.extend_from_slice(&stored_value);
            let answer = StoredChangeAnswer::Replied {
                stored_value,
                codec_root,
            };
            assert_eq!(answer.encode_member_answer(), Ok(written), "{value_bytes}");
        }
        let above = StoredChangeAnswer::reply_up_to_its_value(codec_root, STORED_WRAPPER_MAXIMUM);
        let cause = above.expect_err("the whole answer is above the bound");
        assert!(cause.contains("STORED_WRAPPER_MAXIMUM"), "{cause}");
    }

    #[test]
    fn oversized_slot_fails_closed_before_db_write() {
        let oversized_key = vec![0u8; KEY_TEXT_STORED_MAXIMUM + 1];
        let read = StoredRecordedRead::WorkflowState {
            state: Box::new(sample_workflow_state(Some(oversized_key), None)),
        };
        let err = read.encode().expect_err("oversized key must fail closed");
        assert!(err.contains("exceeds bound"), "{err}");
    }

    #[test]
    fn journal_state_framed_encode_and_decode_skip_intermediate_value_dom() {
        use crate::test_support::allocator::alloc_count_of_this_thread;

        let answer = StoredRecordedWaitAnswer::StepEnded { member: 3 };
        let before_encode = alloc_count_of_this_thread();
        let encoded = answer.encode().expect("encode wait answer");
        let encode_allocs = alloc_count_of_this_thread() - before_encode;
        // Previously built serde_json::Value DOM + slot_count Vec (6+ allocs).
        // Now only meta_bytes + out buffer (2 allocs).
        assert_eq!(
            encode_allocs, 2,
            "direct framed encode of StepEnded must make 2 allocs (meta + out), got {encode_allocs}"
        );

        let before_decode = alloc_count_of_this_thread();
        let decoded = StoredRecordedWaitAnswer::decode(&encoded).expect("decode wait answer");
        let decode_allocs = alloc_count_of_this_thread() - before_decode;
        assert_eq!(decoded, answer);
        // Previously parsed into serde_json::Value DOM before from_value (5+ allocs).
        // Now deserializes directly (1 alloc for serde's internally tagged enum buffer).
        assert_eq!(
            decode_allocs, 1,
            "direct framed decode of StepEnded must make 1 heap alloc (no Value DOM), got {decode_allocs}"
        );
    }
}
