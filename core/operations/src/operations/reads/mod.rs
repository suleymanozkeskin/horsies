//! The reads and the waits of the public API as typed operations.
//!
//! Every operation here reads: it writes nothing, so a lost reply is
//! `TransientError(DATABASE_CONNECTION_LOST)` ([`LostReplyRepair::ReadOnly`]).
//! Every operation runs under [`context::until_closed`]: a call in flight ends
//! with the defect `ClientClosedDuringCall` when its client closes.
//!
//! | Module | Calls |
//! |---|---|
//! | `state` | `state` of a task run, of a workflow run |
//! | `input` | `input` of a task run, of a workflow run |
//! | `published` | `published` of a task run, of a workflow run |
//! | `attempts` | `attempts` |
//! | `steps` | `steps`, `step` |
//! | `hooks` | `end_hooks` of a run, of a step |
//! | `history` | `history` |
//! | `task_wait` | `wait` of a task run, `wait_published` of a task run, `wait_output` |
//! | `workflow_wait` | `wait` of a workflow run, `wait_change`, `wait_published` of a workflow run |
//! | `reply` | `wait_reply` |
//!
//! The waits use the process listener of the client (`task_done`, `run_done`,
//! `run_change`) and read again at each notice; the slice of the broker wait
//! is the fallback when no listener serves them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod answers;
pub mod attempts;
pub mod context;
mod convert;
pub mod definition;
pub mod history;
mod history_events;
pub mod hooks;
pub mod input;
pub mod paging;
pub use perennial_core_store::broker::public_state;
pub mod published;
mod refusals;
pub mod reply;
pub mod state;
pub mod steps;
pub mod target;
pub mod task_wait;
pub mod workflow_wait;

pub(crate) use convert::task_absent_failure;

#[cfg(any(test, feature = "test-support"))]
pub mod tests;

pub use answers::{
    EndHooksAnswer, HistoryPage, OutputWaitAnswer, Page, PublishedFact, PublishedRead, ReplyAnswer,
    Seen, StateChangeAnswer, StepsPage, TaskPublishedWaitAnswer, TaskWaitAnswer,
    WorkflowPublishedWaitAnswer, WorkflowWaitAnswer,
};
pub use attempts::ReadAttempts;
pub use definition::{ReadWorkflowDefinition, WorkflowOfRun};
pub use history::ReadHistory;
pub use hooks::{ReadRunEndHooks, ReadStepEndHooks};
pub use input::{ReadTaskInput, ReadWorkflowInput};
pub use paging::PageAsked;
pub use perennial_core_store::broker::public_state::{
    OperationKey, PublicLiveAttempt, PublicLiveWakeUp, PublicQuarantine, PublicRunOrigin,
    PublicTaskRunEnd, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
};
pub use perennial_core_store::broker::wire_forms::reads_answers::PlainValue;
pub use published::{ReadTaskPublished, ReadWorkflowPublished};
pub use reply::WaitReply;
pub use state::{ReadTaskState, ReadWorkflowState};
pub use steps::{ReadStep, ReadSteps};
pub(crate) use target::ExpectedWorkflow;
pub use target::{ExpectedDefinition, ExpectedForm};
// The value of an end, and the origin and the stop cause of a task run, as
// the answers of the reads hold them.
pub use perennial_core_model::catalog::EndedBy;
pub use perennial_core_model::core::task::{AttemptStopCause, InvocationKind, TaskRunOrigin};
pub use perennial_core_store::history::reads::detail::DecodedValue;
// The members of the answers of the reads and waits.
pub use perennial_core_db::db::failure_cause::{FailureCause, ServerErrorFacts};
pub use perennial_core_model::core::id_texts::QuarantineId;
pub use perennial_core_model::core::id_texts::{ChangeSeen, ChangeToken, ChangeTokenRefused};
pub use perennial_core_model::core::lifecycle::AttemptQueueState;
pub use perennial_core_store::broker::output_chunks::{
    OutputChunkData, OutputChunkKind, OutputChunkRow,
};
pub use perennial_core_store::broker::schedules::ScheduleFiredBy;
pub use perennial_core_store::broker::workflow_reads::{
    StepFailureCode, StepSelector, WorkflowRunFailureCause, WorkflowRunFailureRead,
    WorkflowStepKind, WorkflowStepOutcomeRead, WorkflowStepState,
};
pub use perennial_core_store::broker::workflow_waits::ChangeAfter;
pub use perennial_core_store::feed::event::TaskRunEndCause;
pub use perennial_core_store::history::reads::detail::{
    RunKeyText, RunQueue, TaskAbsenceReason, TaskAttemptEntryStatus,
};
pub use perennial_core_store::history::reads::PageRequestError;
pub use perennial_core_store::workflow_engine::hooks::end_cause::{
    FailCommandIssuer, ResolvedEndCause,
};
pub use perennial_core_store::workflow_engine::hooks::model::HookRun;
pub use perennial_core_store::workflow_engine::signals::{ReplyNotComingCause, SentSignalRef};
pub(crate) use target::{check_task_run_target, check_workflow_run_target};
pub use task_wait::{
    OutputPosition, OutputStart, WaitOutput, WaitTaskPublished, WaitTaskPublishedAfter, WaitTaskRun,
};
pub use workflow_wait::{
    WaitChange, WaitChangeAfter, WaitWorkflowPublished, WaitWorkflowPublishedAfter, WaitWorkflowRun,
};
