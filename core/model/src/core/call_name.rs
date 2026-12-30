//! The names of the calls of the public API.
//!
//! A refusal names the call that it refuses ([`crate::refusal::RefusalSubject`]),
//! a test runtime arms the lost reply of a call by its name, and a crash
//! point names the call that it hit. The set is closed and equal to the v9
//! `CallName` of the three clients.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The name of a call of the public API (the closed set of the v9 clients).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
#[code_catalog(module = "operations", values = "equal_text")]
pub enum CallName {
    /// The call `SEND`.
    Send,
    /// The call `SEND_BATCH`.
    SendBatch,
    /// The call `START`.
    Start,
    /// The call `START_BATCH`.
    StartBatch,
    /// The call `SIGNAL`.
    Signal,
    /// The call `SIGNAL_OR_START`.
    SignalOrStart,
    /// The call `RERUN`.
    Rerun,
    /// The call `REPEAT`.
    Repeat,
    /// The call `RUN_FOR_KEY`.
    RunForKey,
    /// The call `HELD_ANSWER`.
    HeldAnswer,
    /// The call `WAIT`.
    Wait,
    /// The call `WAIT_CHANGE`.
    WaitChange,
    /// The call `WAIT_PUBLISHED`.
    WaitPublished,
    /// The call `WAIT_REPLY`.
    WaitReply,
    /// The call `WAIT_OUTPUT`.
    WaitOutput,
    /// The call `STATE`.
    State,
    /// The call `INPUT`.
    Input,
    /// The call `PUBLISHED`.
    Published,
    /// The call `ATTEMPTS`.
    Attempts,
    /// The call `STEPS`.
    Steps,
    /// The call `STEP`.
    Step,
    /// The call `END_HOOKS`.
    EndHooks,
    /// The call `HISTORY`.
    History,
    /// The call `CANCEL_RUN`.
    CancelRun,
    /// The call `PAUSE_WORKFLOW_RUN`.
    PauseWorkflowRun,
    /// The call `RESUME_WORKFLOW_RUN`.
    ResumeWorkflowRun,
    /// The call `UNBLOCK_WORKFLOW_RUN`.
    UnblockWorkflowRun,
    /// The call `FAIL_WORKFLOW_RUN`.
    FailWorkflowRun,
    /// The call `REQUEST_WORKFLOW_END`.
    RequestWorkflowEnd,
    /// The call `MOVE_WORKFLOW_TO_VERSION`.
    MoveWorkflowToVersion,
    /// The call `PUBLISH`.
    Publish,
    /// The call `READ_PUBLISHED`.
    ReadPublished,
    /// The call `WRITE_OUTPUT`.
    WriteOutput,
    /// The call `REPLY`.
    Reply,
    /// The call `CREATE_SCHEDULE`.
    CreateSchedule,
    /// The call `CHANGE_SCHEDULE`.
    ChangeSchedule,
    /// The call `REMOVE_SCHEDULE`.
    RemoveSchedule,
    /// The call `PAUSE_SCHEDULE`.
    PauseSchedule,
    /// The call `RESUME_SCHEDULE`.
    ResumeSchedule,
    /// The call `FIRE_SCHEDULE`.
    FireSchedule,
    /// The call `SCHEDULE_STATE`.
    ScheduleState,
    /// The call `SCHEDULE_FIRES`.
    ScheduleFires,
    /// The call `QUEUE_STATE`.
    QueueState,
    /// The call `PAUSE_QUEUE`.
    PauseQueue,
    /// The call `RESUME_QUEUE`.
    ResumeQueue,
    /// The call `TASK_STATE`.
    TaskState,
    /// The call `RUN_TASK_ALONE`.
    RunTaskAlone,
    /// The call `SHARE_TASK_AGAIN`.
    ShareTaskAgain,
    /// The call `SET_MAX_OPEN`.
    SetMaxOpen,
    /// The call `LIMIT_STATE`.
    LimitState,
    /// The call `LIMIT_RUNS`.
    LimitRuns,
    /// The call `REGISTER_FEED_READER`.
    RegisterFeedReader,
    /// The call `UNREGISTER_FEED_READER`.
    UnregisterFeedReader,
    /// The call `READ_FEED`.
    ReadFeed,
    /// The call `FEED_POSITION`.
    FeedPosition,
    /// The call `LIST_RUNS`.
    ListRuns,
    /// The call `HEALTH`.
    Health,
    /// The call `DRAIN_WORKER`.
    DrainWorker,
    /// The call `REGISTERED_WORKFLOW`.
    RegisteredWorkflow,
    /// The call `DATABASE_TIME`.
    DatabaseTime,
    /// The call `CHECK_LIVE`.
    CheckLive,
    /// The call `REPLAY_TEST`.
    ReplayTest,
    /// The call `INSTALL_OUTBOX`.
    InstallOutbox,
    /// The call `SERVE`.
    Serve,
    /// The call `PARSE`.
    Parse,
    /// The call `TEST_RUNTIME`.
    TestRuntime,
}

impl CallName {
    /// Every call name, in the order of the v9 catalog.
    pub const ALL: [Self; 63] = [
        Self::Send,
        Self::SendBatch,
        Self::Start,
        Self::StartBatch,
        Self::Signal,
        Self::SignalOrStart,
        Self::Rerun,
        Self::Repeat,
        Self::RunForKey,
        Self::HeldAnswer,
        Self::Wait,
        Self::WaitChange,
        Self::WaitPublished,
        Self::WaitReply,
        Self::WaitOutput,
        Self::State,
        Self::Input,
        Self::Published,
        Self::Attempts,
        Self::Steps,
        Self::Step,
        Self::EndHooks,
        Self::History,
        Self::CancelRun,
        Self::PauseWorkflowRun,
        Self::ResumeWorkflowRun,
        Self::UnblockWorkflowRun,
        Self::FailWorkflowRun,
        Self::RequestWorkflowEnd,
        Self::MoveWorkflowToVersion,
        Self::Publish,
        Self::ReadPublished,
        Self::WriteOutput,
        Self::Reply,
        Self::CreateSchedule,
        Self::ChangeSchedule,
        Self::RemoveSchedule,
        Self::PauseSchedule,
        Self::ResumeSchedule,
        Self::FireSchedule,
        Self::ScheduleState,
        Self::ScheduleFires,
        Self::QueueState,
        Self::PauseQueue,
        Self::ResumeQueue,
        Self::TaskState,
        Self::RunTaskAlone,
        Self::ShareTaskAgain,
        Self::SetMaxOpen,
        Self::LimitState,
        Self::LimitRuns,
        Self::RegisterFeedReader,
        Self::UnregisterFeedReader,
        Self::ReadFeed,
        Self::FeedPosition,
        Self::ListRuns,
        Self::Health,
        Self::DrainWorker,
        Self::RegisteredWorkflow,
        Self::DatabaseTime,
        Self::CheckLive,
        Self::ReplayTest,
        Self::InstallOutbox,
        Self::Serve,
        Self::Parse,
        Self::TestRuntime,
    ];
}
