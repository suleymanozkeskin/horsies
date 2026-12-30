//! The stored state of a run, as its rows and its journal hold it, with no user
//! value decoded: the state of a workflow run and of a task run, the fact that a
//! wait observed, and the kind, the state and the metadata of a step.
//!
//! Each user value stays in its raw codec-framed bytes beside its `CodecRoot`.
//! `decode_public` gives the public state: it decodes the values with the
//! `ValueCodec` of its caller and keeps the erasure of a key (`ValueErased`).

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

use crate::broker::public_state::{
    PublicLiveWakeUp, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
};
use crate::broker::workflow_reads::{StepFailureCode, WorkflowStepKind};
use crate::history::reads::detail::{DecodedValue, RunKeyText};
use crate::workflow_engine::args_merge::EndJoinNotMetDetail;
use crate::workflow_engine::change_waiters::{
    EndFailure, ObservedFact, TaskEndFailure, TaskEndOutcome,
};
use crate::workflow_engine::graph_runtime::ChildAtParentEnd;
use perennial_core_model::catalog::{CancelCause, DeadlineCause, LimitPlace, WorkflowRunState};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};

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

/// Magic prefix for engine-encoded durable step metadata stored in
/// `perennial_workflow_run_steps.static_input` (`segment IS NOT NULL`).
const DURABLE_STEP_META_MAGIC: &[u8; 4] = b"HDS1";

/// Step kind codes matching `perennial_workflow_run_steps.kind` (`1..=19`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(i16)]
pub enum DurableStepKind {
    QueuedTask = 1,
    InlineTask = 2,
    DatabaseTask = 3,
    ChildWorkflow = 4,
    Sleep = 5,
    SignalWait = 6,
    RecordedCommand = 7,
    PublishedValue = 8,
    RecordedValue = 9,
    SignalReply = 10,
    RecordedRead = 11,
    SignalOrStart = 12,
    WaitFirst = 13,
    WaitAll = 14,
    StopSteps = 15,
    Signal = 16,
    JoinNode = 17,
    Send = 18,
    Start = 19,
}

impl DurableStepKind {
    pub const fn to_db_code(self) -> i16 {
        self as i16
    }

    /// The same kind, as the reads of a run name it. Pure.
    pub const fn as_read(self) -> WorkflowStepKind {
        match self {
            Self::QueuedTask => WorkflowStepKind::QueuedTask,
            Self::InlineTask => WorkflowStepKind::InlineTask,
            Self::DatabaseTask => WorkflowStepKind::DatabaseTask,
            Self::ChildWorkflow => WorkflowStepKind::ChildWorkflow,
            Self::Sleep => WorkflowStepKind::Sleep,
            Self::SignalWait => WorkflowStepKind::SignalWait,
            Self::RecordedCommand => WorkflowStepKind::RecordedCommand,
            Self::PublishedValue => WorkflowStepKind::PublishedValue,
            Self::RecordedValue => WorkflowStepKind::RecordedValue,
            Self::SignalReply => WorkflowStepKind::SignalReply,
            Self::RecordedRead => WorkflowStepKind::RecordedRead,
            Self::SignalOrStart => WorkflowStepKind::SignalOrStart,
            Self::WaitFirst => WorkflowStepKind::WaitForFirst,
            Self::WaitAll => WorkflowStepKind::WaitForAll,
            Self::StopSteps => WorkflowStepKind::StopSteps,
            Self::Signal => WorkflowStepKind::Signal,
            Self::JoinNode => WorkflowStepKind::Join,
            Self::Send => WorkflowStepKind::Send,
            Self::Start => WorkflowStepKind::Start,
        }
    }

    /// Whether a step of this kind succeeds with no outcome row: a sleep and
    /// a `stop_steps` end with no value. Pure.
    pub const fn succeeds_without_outcome_row(self) -> bool {
        match self {
            Self::Sleep | Self::StopSteps => true,
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    /// Whether the step row holds its [`DurableStepMetadata`] `"HDS1"` record
    /// in `static_input`. The wait steps hold their stored members there
    /// instead, and the sleeps and the stop hold none. Pure.
    pub const fn carries_metadata(self) -> bool {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::Signal
            | Self::Send
            | Self::Start => true,
            Self::Sleep
            | Self::SignalWait
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::JoinNode => false,
        }
    }

    /// Whether a cancelled step of this kind always names its cancel cause:
    /// the kinds whose work ended cancelled with a stopper, or a sleep stopped
    /// by workflow code. The other kinds carry none by design. Pure.
    pub const fn carries_cancel_cause(self) -> bool {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::Sleep => true,
            Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::QueuedTask),
            2 => Some(Self::InlineTask),
            3 => Some(Self::DatabaseTask),
            4 => Some(Self::ChildWorkflow),
            5 => Some(Self::Sleep),
            6 => Some(Self::SignalWait),
            7 => Some(Self::RecordedCommand),
            8 => Some(Self::PublishedValue),
            9 => Some(Self::RecordedValue),
            10 => Some(Self::SignalReply),
            11 => Some(Self::RecordedRead),
            12 => Some(Self::SignalOrStart),
            13 => Some(Self::WaitFirst),
            14 => Some(Self::WaitAll),
            15 => Some(Self::StopSteps),
            16 => Some(Self::Signal),
            17 => Some(Self::JoinNode),
            18 => Some(Self::Send),
            19 => Some(Self::Start),
            _ => None,
        }
    }

    /// Whether a task run carries the state of a step of this kind: the step
    /// ends when its task run ends, and the task run has its own feed events.
    /// Every other kind is a step with no task run: it writes its own step
    /// change event.
    pub const fn carries_task_run(self) -> bool {
        match self {
            Self::QueuedTask | Self::InlineTask | Self::DatabaseTask => true,
            Self::ChildWorkflow
            | Self::Sleep
            | Self::SignalWait
            | Self::RecordedCommand
            | Self::PublishedValue
            | Self::RecordedValue
            | Self::SignalReply
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitFirst
            | Self::WaitAll
            | Self::StopSteps
            | Self::Signal
            | Self::JoinNode
            | Self::Send
            | Self::Start => false,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::QueuedTask => "queued_task",
            Self::InlineTask => "inline_task",
            Self::DatabaseTask => "database_task",
            Self::ChildWorkflow => "child_workflow",
            Self::Sleep => "sleep",
            Self::SignalWait => "signal_wait",
            Self::RecordedCommand => "recorded_command",
            Self::PublishedValue => "published_value",
            Self::RecordedValue => "recorded_value",
            Self::SignalReply => "signal_reply",
            Self::RecordedRead => "recorded_read",
            Self::SignalOrStart => "signal_or_start",
            Self::WaitFirst => "wait_first",
            Self::WaitAll => "wait_all",
            Self::StopSteps => "stop_steps",
            Self::Signal => "signal",
            Self::JoinNode => "join_node",
            Self::Send => "send",
            Self::Start => "start",
        }
    }
}

/// Step state codes matching `perennial_workflow_run_steps.state` (`1..=8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum DurableStepState {
    Pending = 1,
    Ready = 2,
    Started = 3,
    Succeeded = 4,
    Failed = 5,
    Skipped = 6,
    Cancelled = 7,
    KeptRunning = 8,
}

impl DurableStepState {
    pub const fn to_db_code(self) -> i16 {
        self as i16
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Pending),
            2 => Some(Self::Ready),
            3 => Some(Self::Started),
            4 => Some(Self::Succeeded),
            5 => Some(Self::Failed),
            6 => Some(Self::Skipped),
            7 => Some(Self::Cancelled),
            8 => Some(Self::KeptRunning),
            _ => None,
        }
    }

    pub const fn is_ended(self) -> bool {
        (self as i16) >= 4
    }
}

/// Sub-classification for `kind = 9` (`RecordedValue`) durable steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum DurableRecordSubtype {
    #[default]
    UserRecord = 0,
    Patch = 1,
    Now = 2,
    NewId = 3,
    /// The refusal of a `new_segment` call: it names the open steps that
    /// the call met, so a replay gives the same refusal.
    SegmentRefusal = 4,
}

impl DurableRecordSubtype {
    pub const fn to_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            0 => Some(Self::UserRecord),
            1 => Some(Self::Patch),
            2 => Some(Self::Now),
            3 => Some(Self::NewId),
            4 => Some(Self::SegmentRefusal),
            _ => None,
        }
    }
}

/// Compact engine metadata stored in `perennial_workflow_run_steps.static_input`
/// for durable function steps (`segment IS NOT NULL`).
///
/// Allows replay verification to distinguish `JOURNAL_MISMATCH` (target name,
/// version, patch ID, or record subtype changed) from `STEP_INPUT_CHANGED`
/// (same operation & target identity, changed `input_digest`), and lets
/// `ENDING` drain determine `ChildAtParentEnd` without replaying user code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableStepMetadata {
    pub target_name: String,
    pub target_version: Option<i16>,
    pub when_parent_ends: ChildAtParentEnd,
    pub record_subtype: DurableRecordSubtype,
}

impl DurableStepMetadata {
    pub fn for_target(target_name: impl Into<String>) -> Self {
        Self {
            target_name: target_name.into(),
            target_version: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            record_subtype: DurableRecordSubtype::UserRecord,
        }
    }

    pub fn for_child(
        workflow_name: impl Into<String>,
        version: Option<i16>,
        when_parent_ends: ChildAtParentEnd,
    ) -> Self {
        Self {
            target_name: workflow_name.into(),
            target_version: version,
            when_parent_ends,
            record_subtype: DurableRecordSubtype::UserRecord,
        }
    }

    pub fn for_record(name: impl Into<String>, subtype: DurableRecordSubtype) -> Self {
        Self {
            target_name: name.into(),
            target_version: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            record_subtype: subtype,
        }
    }

    /// Encodes metadata into compact `"HDS1"` binary framing.
    pub fn encode(&self) -> Vec<u8> {
        let name_bytes = self.target_name.as_bytes();
        let name_len = u32::try_from(name_bytes.len()).unwrap_or(u32::MAX);
        let mut out = Vec::with_capacity(4 + 1 + 1 + 1 + 2 + 4 + name_bytes.len());
        out.extend_from_slice(DURABLE_STEP_META_MAGIC);
        let policy_byte: u8 = match self.when_parent_ends {
            ChildAtParentEnd::Cancel => 0,
            ChildAtParentEnd::KeepRunning => 1,
        };
        out.push(policy_byte);
        out.push(self.record_subtype.to_u8());
        match self.target_version {
            Some(ver) => {
                out.push(1);
                out.extend_from_slice(&ver.to_be_bytes());
            }
            None => {
                out.push(0);
            }
        }
        out.extend_from_slice(&name_len.to_be_bytes());
        out.extend_from_slice(&name_bytes[..name_len as usize]);
        out
    }

    /// Decodes compact `"HDS1"` metadata bytes.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 4 + 1 + 1 + 1 + 4 {
            return None;
        }
        if &bytes[0..4] != DURABLE_STEP_META_MAGIC {
            return None;
        }
        let when_parent_ends = match bytes[4] {
            0 => ChildAtParentEnd::Cancel,
            1 => ChildAtParentEnd::KeepRunning,
            _ => return None,
        };
        let record_subtype = DurableRecordSubtype::from_u8(bytes[5])?;
        let mut pos = 6;
        let target_version = match bytes[pos] {
            0 => {
                pos += 1;
                None
            }
            1 => {
                pos += 1;
                if bytes.len() < pos + 2 {
                    return None;
                }
                let ver = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
                pos += 2;
                Some(ver)
            }
            _ => return None,
        };
        if bytes.len() < pos + 4 {
            return None;
        }
        let name_len =
            u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                as usize;
        pos += 4;
        if bytes.len() != pos.checked_add(name_len)? {
            return None;
        }
        let target_name = std::str::from_utf8(&bytes[pos..]).ok()?.to_owned();
        Some(Self {
            target_name,
            target_version,
            when_parent_ends,
            record_subtype,
        })
    }
}
