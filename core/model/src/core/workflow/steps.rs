//! Stored lifecycle states and kinds of workflow steps.

use crate::core::value_codec::CodecRole;

/// Stored lifecycle state of one workflow step (`perennial_workflow_run_steps.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum WorkflowStepState {
    Pending = 1,
    Ready = 2,
    Started = 3,
    Succeeded = 4,
    Failed = 5,
    Skipped = 6,
    Cancelled = 7,
    KeptRunning = 8,
}

impl WorkflowStepState {
    pub const ALL: [Self; 8] = [
        Self::Pending,
        Self::Ready,
        Self::Started,
        Self::Succeeded,
        Self::Failed,
        Self::Skipped,
        Self::Cancelled,
        Self::KeptRunning,
    ];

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

    pub const fn is_terminal(self) -> bool {
        match self {
            Self::Succeeded
            | Self::Failed
            | Self::Skipped
            | Self::Cancelled
            | Self::KeptRunning => true,
            Self::Pending | Self::Ready | Self::Started => false,
        }
    }
}

/// Stored step kind (`perennial_workflow_run_steps.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum WorkflowStepKind {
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
    WaitForFirst = 13,
    WaitForAll = 14,
    StopSteps = 15,
    Signal = 16,
    Join = 17,
    Send = 18,
    Start = 19,
}

impl WorkflowStepKind {
    pub const ALL: [Self; 19] = [
        Self::QueuedTask,
        Self::InlineTask,
        Self::DatabaseTask,
        Self::ChildWorkflow,
        Self::Sleep,
        Self::SignalWait,
        Self::RecordedCommand,
        Self::PublishedValue,
        Self::RecordedValue,
        Self::SignalReply,
        Self::RecordedRead,
        Self::SignalOrStart,
        Self::WaitForFirst,
        Self::WaitForAll,
        Self::StopSteps,
        Self::Signal,
        Self::Join,
        Self::Send,
        Self::Start,
    ];

    pub const fn to_db_code(self) -> i16 {
        self as i16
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
            13 => Some(Self::WaitForFirst),
            14 => Some(Self::WaitForAll),
            15 => Some(Self::StopSteps),
            16 => Some(Self::Signal),
            17 => Some(Self::Join),
            18 => Some(Self::Send),
            19 => Some(Self::Start),
            _ => None,
        }
    }

    /// What the stored value of a succeeded step of this kind
    /// holds, with the codec role under which the writer of this kind encodes
    /// a stored value.
    pub const fn succeeded_envelope(self) -> SucceededEnvelope {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::Sleep
            | Self::StopSteps
            | Self::Join => SucceededEnvelope::StoredValue(CodecRole::Output),
            Self::SignalWait => SucceededEnvelope::StoredValue(CodecRole::SignalPayload),
            Self::PublishedValue => SucceededEnvelope::StoredValue(CodecRole::PublishedValue),
            Self::RecordedValue => SucceededEnvelope::StoredValue(CodecRole::RecordedValue),
            Self::SignalReply => SucceededEnvelope::StoredValue(CodecRole::Reply),
            Self::RecordedCommand
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitForFirst
            | Self::WaitForAll
            | Self::Signal
            | Self::Send
            | Self::Start => SucceededEnvelope::RecordedAnswer,
        }
    }
}

/// The form of the stored value of a succeeded step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SucceededEnvelope {
    /// A stored value: a codec header byte, then the value. The step reads it
    /// through the value codec under this role.
    StoredValue(CodecRole),
    /// The answer of a recorded call or a recorded wait: a form that the
    /// journal of the run defines (a JSON record, an `HJR1` or an `HWA3`
    /// frame). It carries no codec header, so the step read does not decode it
    /// as a value; the step reads as ended with no value.
    RecordedAnswer,
}
