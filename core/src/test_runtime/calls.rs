//! The calls of the app whose reply a test can lose, and the calls that this
//! runtime serves.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::crash::CrashPoint;

/// The name of a call of the app (the closed set of the public API).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallName {
    Send,
    SendBatch,
    Start,
    StartBatch,
    Signal,
    SignalOrStart,
    Rerun,
    Repeat,
    RunForKey,
    CallAnswer,
    Wait,
    WaitChange,
    WaitPublished,
    WaitReply,
    WaitOutput,
    State,
    Input,
    Published,
    Attempts,
    Steps,
    Step,
    EndHooks,
    History,
    CancelRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    Publish,
    ReadPublished,
    WriteOutput,
    Reply,
    CreateSchedule,
    ChangeSchedule,
    RemoveSchedule,
    PauseSchedule,
    ResumeSchedule,
    FireSchedule,
    ScheduleState,
    ScheduleFires,
    QueueState,
    PauseQueue,
    ResumeQueue,
    SetMaxOpen,
    LimitState,
    LimitRuns,
    RegisterFeedReader,
    UnregisterFeedReader,
    ReadFeed,
    FeedPosition,
    ListRuns,
    Health,
    DrainWorker,
    RegisteredWorkflow,
    DatabaseTime,
    CheckLive,
    ReplayTest,
    Serve,
}

impl CallName {
    /// Whether this runtime serves a lost reply of the call: the runtime
    /// wraps the call, commits it, and then answers `OutcomeUnknown`.
    /// The calls of the other families are wrapped when their parts merge.
    pub const fn lost_reply_served(self) -> bool {
        match self {
            CallName::Send
            | CallName::Start
            | CallName::RegisterFeedReader
            | CallName::UnregisterFeedReader
            | CallName::ReadFeed
            | CallName::FeedPosition => true,
            CallName::SendBatch
            | CallName::StartBatch
            | CallName::Signal
            | CallName::SignalOrStart
            | CallName::Rerun
            | CallName::Repeat
            | CallName::RunForKey
            | CallName::CallAnswer
            | CallName::Wait
            | CallName::WaitChange
            | CallName::WaitPublished
            | CallName::WaitReply
            | CallName::WaitOutput
            | CallName::State
            | CallName::Input
            | CallName::Published
            | CallName::Attempts
            | CallName::Steps
            | CallName::Step
            | CallName::EndHooks
            | CallName::History
            | CallName::CancelRun
            | CallName::PauseWorkflowRun
            | CallName::ResumeWorkflowRun
            | CallName::UnblockWorkflowRun
            | CallName::FailWorkflowRun
            | CallName::RequestWorkflowEnd
            | CallName::MoveWorkflowToVersion
            | CallName::Publish
            | CallName::ReadPublished
            | CallName::WriteOutput
            | CallName::Reply
            | CallName::CreateSchedule
            | CallName::ChangeSchedule
            | CallName::RemoveSchedule
            | CallName::PauseSchedule
            | CallName::ResumeSchedule
            | CallName::FireSchedule
            | CallName::ScheduleState
            | CallName::ScheduleFires
            | CallName::QueueState
            | CallName::PauseQueue
            | CallName::ResumeQueue
            | CallName::SetMaxOpen
            | CallName::LimitState
            | CallName::LimitRuns
            | CallName::ListRuns
            | CallName::Health
            | CallName::DrainWorker
            | CallName::RegisteredWorkflow
            | CallName::DatabaseTime
            | CallName::CheckLive
            | CallName::ReplayTest
            | CallName::Serve => false,
        }
    }
}

/// Why a lost reply was not armed. Nothing was armed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LoseReplyRefused {
    /// The runtime does not wrap this call yet: arming it would never fire.
    #[error("this test runtime does not wrap the call {call:?}: its lost reply is not served")]
    CallNotServed { call: CallName },
}

/// What the answer of a call whose reply was lost says about a repeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LostReplyForm {
    /// The call set a state: a repeat finds it applied ([`CallError::OutcomeUnknown`]).
    RepeatFindsApplied,
    /// The same call, repeated, gives the same state
    /// ([`CallError::OutcomeUnknownCallAgain`]).
    CallAgain,
}

/// Why a call of the runtime gave no answer.
#[derive(Debug, thiserror::Error)]
pub enum CallError {
    /// The call was refused before it committed. Nothing changed.
    #[error("the call {call:?} was refused: {cause}")]
    Refused { call: CallName, cause: String },
    /// The call committed and its reply was lost (armed by
    /// `lose_next_reply`): a repeat of the call finds it applied.
    #[error("the reply of the call {call:?} was lost after it committed")]
    OutcomeUnknown { call: CallName },
    /// The call may have committed and its reply was lost (armed by
    /// `lose_next_reply`): the same call, repeated, is safe and gives the
    /// same state.
    #[error("the reply of the call {call:?} was lost: call it again")]
    OutcomeUnknownCallAgain { call: CallName },
    /// The process crashed at `point`; the runtime recovered as a new
    /// worker would. The call had committed when the point is after a
    /// commit.
    #[error("the process crashed at {point:?} during the call {call:?}")]
    Crashed { call: CallName, point: CrashPoint },
    /// The recovery after a crash failed.
    #[error("the recovery after the crash during {call:?} failed: {cause}")]
    RecoveryFailed { call: CallName, cause: String },
}
