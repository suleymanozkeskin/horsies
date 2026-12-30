//! How types of this layer stand on the wire.

use crate::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, EndedBy,
    EndingTaskPolicy, GraphBuildStage, LimitPlace, PauseReason, QuarantineReason, RunEndKind,
    TaskRunStateCode, WakeUpQueueState, WorkflowCommand, WorkflowEventKind, WorkflowFailureCause,
    WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode, WorkflowStateChangeCause,
};
use crate::core::declarations::WorkflowForm;
use crate::core::lifecycle::attempt::AttemptQueueState;
use crate::core::task::info::{AttemptStopCause, InvocationKind, TaskRunOrigin};
use crate::core::task::send_types::DeadlineScope;
use crate::core::value_codec::CodecRole;
use crate::wire_code;

wire_code!(RunEndKind, RunEndKind::ALL, RunEndKind::as_str);

wire_code!(
    TaskRunStateCode,
    TaskRunStateCode::ALL,
    TaskRunStateCode::as_str
);

wire_code!(LimitPlace, LimitPlace::ALL, LimitPlace::as_str);

wire_code!(AttemptEndedBy, AttemptEndedBy::ALL, AttemptEndedBy::as_str);

wire_code!(EndedBy, EndedBy::ALL, EndedBy::as_str);

wire_code!(
    WorkflowCommand,
    WorkflowCommand::ALL,
    WorkflowCommand::as_str
);

wire_code!(
    WorkflowRunStateCode,
    WorkflowRunStateCode::ALL,
    WorkflowRunStateCode::as_str
);

wire_code!(
    WorkflowRunState,
    WorkflowRunState::ALL,
    WorkflowRunState::as_str
);

wire_code!(WorkflowOrigin, WorkflowOrigin::ALL, WorkflowOrigin::as_str);

wire_code!(
    WakeUpQueueState,
    WakeUpQueueState::ALL,
    WakeUpQueueState::as_str
);

wire_code!(
    GraphBuildStage,
    GraphBuildStage::ALL,
    GraphBuildStage::as_str
);

wire_code!(PauseReason, PauseReason::ALL, PauseReason::as_str);

wire_code!(
    QuarantineReason,
    QuarantineReason::ALL,
    QuarantineReason::as_str
);

wire_code!(
    EndingTaskPolicy,
    EndingTaskPolicy::ALL,
    EndingTaskPolicy::as_str
);

wire_code!(
    WorkflowEventKind,
    WorkflowEventKind::ALL,
    WorkflowEventKind::as_str
);

wire_code!(TaskRunOrigin, TaskRunOrigin::ALL, TaskRunOrigin::as_str);

wire_code!(InvocationKind, InvocationKind::ALL, InvocationKind::as_str);

wire_code!(DeadlineScope, DeadlineScope::ALL, DeadlineScope::as_str);

wire_code!(
    AttemptQueueState,
    AttemptQueueState::ALL,
    AttemptQueueState::as_str
);

wire_code!(CodecRole, CodecRole::ALL, CodecRole::as_str);

wire_code!(BuiltInCode, BuiltInCode::ALL, BuiltInCode::as_str);

wire_code!(CancelCause, CancelCause::ALL, CancelCause::as_str);

wire_code!(DeadlineCause, DeadlineCause::ALL, DeadlineCause::as_str);

wire_code!(
    WorkflowFailureCause,
    WorkflowFailureCause::ALL,
    WorkflowFailureCause::as_str
);

wire_code!(
    ChildProcessExitKind,
    ChildProcessExitKind::ALL,
    ChildProcessExitKind::as_str
);

wire_code!(
    AttemptStopCause,
    AttemptStopCause::ALL,
    AttemptStopCause::as_str
);

wire_code!(
    WorkflowStateChangeCause,
    WorkflowStateChangeCause::ALL,
    WorkflowStateChangeCause::as_str
);

/// Every form of a workflow.
pub const WORKFLOW_FORMS: [WorkflowForm; 2] = [WorkflowForm::Graph, WorkflowForm::DurableFunction];

/// The v9 text of a workflow form (`WorkflowRunState.form`).
pub const fn workflow_form_text(form: WorkflowForm) -> &'static str {
    match form {
        WorkflowForm::Graph => "GRAPH",
        WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
    }
}

wire_code!(WorkflowForm, WORKFLOW_FORMS, workflow_form_text);
