//! The reads and the waits on the wire (v9 `state`, `workflow_run`, `input`,
//! `published`, `attempts`, `steps`, `step`, `end_hooks`, `history`, `wait`,
//! `wait_change`, `wait_published`, `wait_reply` and `wait_output`).
//!
//! The request of each operation is the operation itself: its members read
//! into the final typed value here, so `build` has nothing to resolve. A wait
//! passes its own bound to the connect of the client.
//!
//! | Module | What it states |
//! |---|---|
//! | `arguments` | the arguments that are not scalars: the bound of a wait, a page, a step address, the definition of a step, a sent signal, a change token, a page cursor, an output position |
//! | `codes` | the stored enums (a text of a closed set) and the stored integers |
//! | `task_records` | the records of a task run, its attempts, its output rows and a stored value |
//! | `workflow_records` | the records of a workflow run, its steps and its events |
//! | `answers` | the answers of the operations |

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod answers;
pub(crate) mod arguments;
pub(crate) mod codes;
mod task_records;
mod workflow_records;

// The members of the requests of the reads and waits.
pub use arguments::{
    ChangeTokenWire, MaxWait, OutputStartWire, PageArguments, PageCursorWire, PageSize,
    ReceiverArguments, RetentionClassNumber, SentSignalArguments, StepAddress, StepDefinition,
};

#[cfg(test)]
mod tests;

use crate::operations::reads::{
    ExpectedDefinition, ExpectedForm, ReadAttempts, ReadHistory, ReadRunEndHooks, ReadStep,
    ReadStepEndHooks, ReadSteps, ReadTaskInput, ReadTaskPublished, ReadTaskState,
    ReadWorkflowDefinition, ReadWorkflowInput, ReadWorkflowPublished, ReadWorkflowState,
    WaitChange, WaitChangeAfter, WaitOutput, WaitReply, WaitTaskPublished, WaitTaskPublishedAfter,
    WaitTaskRun, WaitWorkflowPublished, WaitWorkflowPublishedAfter, WaitWorkflowRun,
};
use crate::operations::wire::operation::{ReachedFrom, WireCallKind, WireOperation};
use crate::operations::NoWaitOperation;
use perennial_core_model::refusal::{
    CallField, RegisteredName, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_model::wire_request;

impl From<ExpectedDefinition> for Option<RegisteredName> {
    fn from(expected: ExpectedDefinition) -> Self {
        match expected {
            ExpectedDefinition::Named(name) => Some(name),
            ExpectedDefinition::Any => None,
        }
    }
}

impl From<Option<RegisteredName>> for ExpectedDefinition {
    fn from(name: Option<RegisteredName>) -> Self {
        match name {
            Some(name) => ExpectedDefinition::Named(name),
            None => ExpectedDefinition::Any,
        }
    }
}

/// States that an operation crosses the wire as its own request: its name,
/// who reaches it, and for a wait, the bound of its connect.
macro_rules! wire_read {
    ($op:ty, $name:literal, waits up to max_wait) => {
        impl WireOperation for $op {
            const NAME: &'static str = $name;
            const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
            type Request = Self;
            const KIND: WireCallKind = WireCallKind::Read;

            fn target_of(request: &Self) -> SubjectTarget {
                crate::operations::CoreOperation::target(request)
            }

            fn connect_wait(request: &Self) -> crate::client_calls::connect_stage::ConnectWait {
                crate::client_calls::connect_stage::ConnectWait::of_wait(request.max_wait.get())
            }

            fn build<'a>(
                request: Self,
                _context: &'a crate::operations::wire::operation::BuildContext<'a>,
            ) -> crate::operations::wire::operation::BuildFuture<'a, Self> {
                crate::operations::wire::operation::built(request)
            }
        }
    };
    ($op:ty, $name:literal, $reached:expr) => {
        impl WireOperation for $op {
            const NAME: &'static str = $name;
            const REACHED_FROM: ReachedFrom = $reached;
            type Request = Self;
            const KIND: WireCallKind = WireCallKind::Read;

            fn target_of(request: &Self) -> SubjectTarget {
                crate::operations::CoreOperation::target(request)
            }

            fn build<'a>(
                request: Self,
                _context: &'a crate::operations::wire::operation::BuildContext<'a>,
            ) -> crate::operations::wire::operation::BuildFuture<'a, Self> {
                crate::operations::wire::operation::built(request)
            }
        }
    };
}

wire_request!(ReadTaskState {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
});
wire_read!(ReadTaskState, "read_task_state", ReachedFrom::AppAndAttempt);

wire_request!(ReadWorkflowState {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
});
wire_read!(
    ReadWorkflowState,
    "read_workflow_state",
    ReachedFrom::AppAndAttempt
);

wire_request!(ReadWorkflowDefinition {
    run: WorkflowRunId => CallField::Run,
});
wire_read!(
    ReadWorkflowDefinition,
    "read_workflow_definition",
    ReachedFrom::AppAndAttempt
);

wire_request!(ReadTaskInput {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
});
wire_read!(ReadTaskInput, "read_task_input", ReachedFrom::AppOnly);

wire_request!(ReadWorkflowInput {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
});
wire_read!(
    ReadWorkflowInput,
    "read_workflow_input",
    ReachedFrom::AppOnly
);

wire_request!(ReadTaskPublished {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    value: RegisteredName => CallField::Published,
});
wire_read!(
    ReadTaskPublished,
    "read_task_published",
    ReachedFrom::AppAndAttempt
);

wire_request!(ReadWorkflowPublished {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    value: RegisteredName => CallField::Published,
});
wire_read!(
    ReadWorkflowPublished,
    "read_workflow_published",
    ReachedFrom::AppAndAttempt
);

wire_request!(ReadAttempts {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
});
wire_read!(ReadAttempts, "read_attempts", ReachedFrom::AppOnly);

wire_request!(ReadSteps {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    page: PageArguments => CallField::PageSize,
});
wire_read!(ReadSteps, "read_steps", ReachedFrom::AppOnly);

wire_request!(ReadStep {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    step: StepAddress => CallField::Step,
    definition: StepDefinition => CallField::Step,
});
wire_read!(ReadStep, "read_step", ReachedFrom::AppOnly);

wire_request!(ReadRunEndHooks {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
});
wire_read!(ReadRunEndHooks, "read_run_end_hooks", ReachedFrom::AppOnly);

wire_request!(ReadStepEndHooks {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    step: StepAddress => CallField::Step,
});
wire_read!(
    ReadStepEndHooks,
    "read_step_end_hooks",
    ReachedFrom::AppOnly
);

wire_request!(ReadHistory {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    page: PageArguments => CallField::PageSize,
});
wire_read!(ReadHistory, "read_history", ReachedFrom::AppOnly);

wire_request!(WaitTaskRun {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitTaskRun, "wait_task_run", waits up to max_wait);

wire_request!(WaitWorkflowRun {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitWorkflowRun, "wait_workflow_run", waits up to max_wait);

wire_request!(WaitChange {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitChange, "wait_change", waits up to max_wait);

wire_request!(WaitChangeAfter {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    after: ChangeTokenWire => CallField::After,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitChangeAfter, "wait_change_after", waits up to max_wait);

wire_request!(WaitTaskPublished {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    value: RegisteredName => CallField::Published,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitTaskPublished, "wait_task_published", waits up to max_wait);

wire_request!(WaitTaskPublishedAfter {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    value: RegisteredName => CallField::Published,
    after: ChangeTokenWire => CallField::After,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(
    WaitTaskPublishedAfter,
    "wait_task_published_after",
    waits up to max_wait
);

wire_request!(WaitWorkflowPublished {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    value: RegisteredName => CallField::Published,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(
    WaitWorkflowPublished,
    "wait_workflow_published",
    waits up to max_wait
);

wire_request!(WaitWorkflowPublishedAfter {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    value: RegisteredName => CallField::Published,
    after: ChangeTokenWire => CallField::After,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(
    WaitWorkflowPublishedAfter,
    "wait_workflow_published_after",
    waits up to max_wait
);

wire_request!(WaitReply {
    sent: SentSignalArguments => CallField::Sent,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitReply, "wait_reply", waits up to max_wait);

wire_request!(WaitOutput {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    after: OutputStartWire => CallField::After,
    max_wait: MaxWait => CallField::MaxWait,
});
wire_read!(WaitOutput, "wait_output", waits up to max_wait);

/// Whether the wire reaches `O` from the body of an attempt.
const fn reached_from_attempt<O: WireOperation>() -> bool {
    matches!(O::REACHED_FROM, ReachedFrom::AppAndAttempt)
}

/// Whether `O`, an operation that waits for nothing, is reached from the body
/// of an attempt. The bound makes a call with an operation that can wait fail
/// to compile.
const fn no_wait_reached_from_attempt<O: NoWaitOperation + WireOperation>() -> bool {
    reached_from_attempt::<O>()
}

const _: () = assert!(
    no_wait_reached_from_attempt::<ReadTaskState>()
        && no_wait_reached_from_attempt::<ReadWorkflowState>()
        && no_wait_reached_from_attempt::<ReadWorkflowDefinition>()
        && no_wait_reached_from_attempt::<ReadTaskPublished>()
        && no_wait_reached_from_attempt::<ReadWorkflowPublished>(),
    "each read that waits for nothing is reached from the body of an attempt"
);

const _: () = assert!(
    !reached_from_attempt::<ReadTaskInput>()
        && !reached_from_attempt::<ReadWorkflowInput>()
        && !reached_from_attempt::<ReadAttempts>()
        && !reached_from_attempt::<ReadSteps>()
        && !reached_from_attempt::<ReadStep>()
        && !reached_from_attempt::<ReadRunEndHooks>()
        && !reached_from_attempt::<ReadStepEndHooks>()
        && !reached_from_attempt::<ReadHistory>()
        && !reached_from_attempt::<WaitTaskRun>()
        && !reached_from_attempt::<WaitWorkflowRun>()
        && !reached_from_attempt::<WaitChange>()
        && !reached_from_attempt::<WaitChangeAfter>()
        && !reached_from_attempt::<WaitTaskPublished>()
        && !reached_from_attempt::<WaitWorkflowPublished>()
        && !reached_from_attempt::<WaitTaskPublishedAfter>()
        && !reached_from_attempt::<WaitWorkflowPublishedAfter>()
        && !reached_from_attempt::<WaitReply>()
        && !reached_from_attempt::<WaitOutput>(),
    "each other read and each wait is reached from the app only"
);

crate::wire_family!(
    ReadTaskState,
    ReadWorkflowState,
    ReadWorkflowDefinition,
    ReadTaskInput,
    ReadWorkflowInput,
    ReadTaskPublished,
    ReadWorkflowPublished,
    ReadAttempts,
    ReadSteps,
    ReadStep,
    ReadRunEndHooks,
    ReadStepEndHooks,
    ReadHistory,
    WaitTaskRun,
    WaitWorkflowRun,
    WaitChange,
    WaitChangeAfter,
    WaitTaskPublished,
    WaitTaskPublishedAfter,
    WaitWorkflowPublished,
    WaitWorkflowPublishedAfter,
    WaitReply,
    WaitOutput,
);
