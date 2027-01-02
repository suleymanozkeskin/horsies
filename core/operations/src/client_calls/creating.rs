//! Which calls create runs. A client that turned off sends and starts refuses
//! these calls.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::CallName;

/// Whether a call creates runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCreation {
    /// The call creates task runs or workflow runs: `send`, `send_batch`,
    /// `start`, `start_batch`, `signal_or_start` and `rerun`.
    CreatesRuns,
    /// The call creates no run.
    CreatesNoRuns,
}

/// Whether `call` creates runs. Exhaustive over [`CallName`]: a new call name
/// stops the build here until it is placed. Pure.
pub const fn run_creation_of(call: CallName) -> RunCreation {
    match call {
        CallName::Send
        | CallName::SendBatch
        | CallName::Start
        | CallName::StartBatch
        | CallName::SignalOrStart
        | CallName::Rerun => RunCreation::CreatesRuns,
        CallName::Signal
        | CallName::Repeat
        | CallName::RunForKey
        | CallName::HeldAnswer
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
        | CallName::TaskState
        | CallName::RunTaskAlone
        | CallName::ShareTaskAgain
        | CallName::SetMaxOpen
        | CallName::LimitState
        | CallName::LimitRuns
        | CallName::RegisterFeedReader
        | CallName::UnregisterFeedReader
        | CallName::ReadFeed
        | CallName::FeedPosition
        | CallName::ListRuns
        | CallName::Health
        | CallName::DrainWorker
        | CallName::RegisteredWorkflow
        | CallName::DatabaseTime
        | CallName::CheckLive
        | CallName::ReplayTest
        | CallName::InstallOutbox
        | CallName::Serve
        | CallName::Parse
        | CallName::TestRuntime => RunCreation::CreatesNoRuns,
    }
}

#[cfg(test)]
mod tests;
