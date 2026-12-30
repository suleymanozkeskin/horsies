//! The stored enums and the stored integers of the reads on the wire.
//!
//! - A stored enum crosses as one text of a closed set ([`Code`]): the v9 text
//!   of its variant. The set is stated once from the variant list and the text
//!   function of the enum ([`wire_code!`]), so the set and the texts cannot
//!   differ.
//! - A stored integer crosses in the range of its column type: `smallint` and
//!   `integer` as JSON integers, `bigint` as decimal text.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::output_chunks::OutputChunkKind;
use crate::broker::registries::WorkflowForm;
use crate::broker::schedules::ScheduleFiredBy;
use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, EndedBy,
    EndingTaskPolicy, GraphBuildStage, LimitPlace, PauseReason, QuarantineReason, RunEndKind,
    TaskRunStateCode, WakeUpQueueState, WorkflowCommand, WorkflowEventKind, WorkflowFailureCause,
    WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode, WorkflowStateChangeCause,
};
use crate::core::lifecycle::attempt::AttemptQueueState;
use crate::core::task::info::{AttemptStopCause, InvocationKind, TaskRunOrigin};
use crate::core::task::send_types::DeadlineScope;
use crate::core::value_codec::CodecRole;
pub use crate::operations::wire::code::{Code, WireCode};
use crate::operations::wire::scalars::{Decimal, Int};
use crate::refusal::{ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect};
use crate::wire_code;
use crate::workflow_engine::hooks::end_cause::FailCommandIssuer;
use crate::workflow_engine::signals::ReplyNotComingCause;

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

/// Every issuer of a fail command.
pub const FAIL_ISSUERS: [FailCommandIssuer; 2] =
    [FailCommandIssuer::Operator, FailCommandIssuer::Run];

/// The text of the issuer of a fail command.
pub const fn fail_issuer_text(issuer: FailCommandIssuer) -> &'static str {
    match issuer {
        FailCommandIssuer::Operator => "OPERATOR",
        FailCommandIssuer::Run => "RUN",
    }
}

wire_code!(FailCommandIssuer, FAIL_ISSUERS, fail_issuer_text);

/// Every source of a schedule fire.
pub const SCHEDULE_FIRE_SOURCES: [ScheduleFiredBy; 2] =
    [ScheduleFiredBy::Scheduler, ScheduleFiredBy::FireSlotCommand];

/// The text of the source of a schedule fire: the scheduler tick, or a
/// `fire_slot` command.
pub const fn schedule_fire_source_text(source: ScheduleFiredBy) -> &'static str {
    match source {
        ScheduleFiredBy::Scheduler => "SCHEDULER",
        ScheduleFiredBy::FireSlotCommand => "FIRE_SLOT_COMMAND",
    }
}

wire_code!(
    ScheduleFiredBy,
    SCHEDULE_FIRE_SOURCES,
    schedule_fire_source_text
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

/// Every stored kind of a step.
pub const STEP_KINDS: [WorkflowStepKind; 19] = [
    WorkflowStepKind::QueuedTask,
    WorkflowStepKind::InlineTask,
    WorkflowStepKind::DatabaseTask,
    WorkflowStepKind::ChildWorkflow,
    WorkflowStepKind::Sleep,
    WorkflowStepKind::SignalWait,
    WorkflowStepKind::RecordedCommand,
    WorkflowStepKind::PublishedValue,
    WorkflowStepKind::RecordedValue,
    WorkflowStepKind::SignalReply,
    WorkflowStepKind::RecordedRead,
    WorkflowStepKind::SignalOrStart,
    WorkflowStepKind::WaitForFirst,
    WorkflowStepKind::WaitForAll,
    WorkflowStepKind::StopSteps,
    WorkflowStepKind::Signal,
    WorkflowStepKind::Join,
    WorkflowStepKind::Send,
    WorkflowStepKind::Start,
];

/// The v9 text of a step kind (`StepKind`).
pub const fn step_kind_text(kind: WorkflowStepKind) -> &'static str {
    match kind {
        WorkflowStepKind::QueuedTask => "TASK",
        WorkflowStepKind::InlineTask => "INLINE_TASK",
        WorkflowStepKind::DatabaseTask => "DATABASE_STEP",
        WorkflowStepKind::ChildWorkflow => "CHILD",
        WorkflowStepKind::Sleep => "SLEEP",
        WorkflowStepKind::SignalWait => "SIGNAL_WAIT",
        WorkflowStepKind::RecordedCommand => "RECORDED_COMMAND",
        WorkflowStepKind::PublishedValue => "PUBLISHED_VALUE",
        WorkflowStepKind::RecordedValue => "RECORDED_VALUE",
        WorkflowStepKind::SignalReply => "REPLY",
        WorkflowStepKind::RecordedRead => "RECORDED_READ",
        WorkflowStepKind::SignalOrStart => "SIGNAL_OR_START",
        WorkflowStepKind::WaitForFirst => "WAIT_FOR_FIRST",
        WorkflowStepKind::WaitForAll => "WAIT_FOR_ALL",
        WorkflowStepKind::StopSteps => "STOP_STEPS",
        WorkflowStepKind::Signal => "SIGNAL",
        WorkflowStepKind::Join => "JOIN",
        WorkflowStepKind::Send => "SEND",
        WorkflowStepKind::Start => "START",
    }
}

wire_code!(WorkflowStepKind, STEP_KINDS, step_kind_text);

/// Every stored state of a step.
pub const STEP_STATES: [WorkflowStepState; 8] = [
    WorkflowStepState::Pending,
    WorkflowStepState::Ready,
    WorkflowStepState::Started,
    WorkflowStepState::Succeeded,
    WorkflowStepState::Failed,
    WorkflowStepState::Skipped,
    WorkflowStepState::Cancelled,
    WorkflowStepState::KeptRunning,
];

/// The v9 text of a step state (`StepStateCode`).
pub const fn step_state_text(state: WorkflowStepState) -> &'static str {
    match state {
        WorkflowStepState::Pending => "PENDING",
        WorkflowStepState::Ready => "READY",
        WorkflowStepState::Started => "STARTED",
        WorkflowStepState::Succeeded => "SUCCEEDED",
        WorkflowStepState::Failed => "FAILED",
        WorkflowStepState::Skipped => "SKIPPED",
        WorkflowStepState::Cancelled => "CANCELLED",
        WorkflowStepState::KeptRunning => "KEPT_RUNNING",
    }
}

wire_code!(WorkflowStepState, STEP_STATES, step_state_text);

/// Every stored kind of an output row.
pub const OUTPUT_ROW_KINDS: [OutputChunkKind; 2] =
    [OutputChunkKind::Chunk, OutputChunkKind::EndMarker];

/// The text of an output row kind: a chunk, or the end marker of the output.
pub const fn output_row_kind_text(kind: OutputChunkKind) -> &'static str {
    match kind {
        OutputChunkKind::Chunk => "CHUNK",
        OutputChunkKind::EndMarker => "END_MARKER",
    }
}

wire_code!(OutputChunkKind, OUTPUT_ROW_KINDS, output_row_kind_text);

/// Every cause of a reply that cannot come.
pub const REPLY_NOT_COMING_CAUSES: [ReplyNotComingCause; 2] = [
    ReplyNotComingCause::SignalNotConsumed,
    ReplyNotComingCause::ConsumedWithNoReply,
];

/// The v9 text of a cause of a reply that cannot come (`ReplyNotComingCause`).
pub const fn reply_not_coming_text(cause: ReplyNotComingCause) -> &'static str {
    match cause {
        ReplyNotComingCause::SignalNotConsumed => "SIGNAL_NOT_CONSUMED",
        ReplyNotComingCause::ConsumedWithNoReply => "CONSUMED_WITH_NO_REPLY",
    }
}

wire_code!(
    ReplyNotComingCause,
    REPLY_NOT_COMING_CAUSES,
    reply_not_coming_text
);

/// A stored `smallint`.
pub type StoredSmallint = Int<{ i16::MIN as i64 }, { i16::MAX as i64 }>;

/// A stored `integer`.
pub type StoredInteger = Int<{ i32::MIN as i64 }, { i32::MAX as i64 }>;

/// A stored `bigint`: decimal text, because it can pass `2^53 - 1`.
pub type StoredBigint = Decimal<{ i64::MIN }, { i64::MAX }>;

/// A count that the core holds as `u32`.
pub type UnsignedCount = Int<0, { u32::MAX as i64 }>;

/// The wire value of a stored `smallint`.
pub fn smallint(value: i16) -> StoredSmallint {
    Int(i64::from(value))
}

/// The wire value of a stored `integer`.
pub fn integer(value: i32) -> StoredInteger {
    Int(i64::from(value))
}

/// The wire value of a stored `bigint`.
pub fn bigint(value: i64) -> StoredBigint {
    Decimal(value)
}

/// The wire value of a `u32` count.
pub fn unsigned(value: u32) -> UnsignedCount {
    Int(i64::from(value))
}

/// The narrow integer that a bounded wire integer holds. The reader of the
/// wire type checked the bound, so a value outside the narrow type is a
/// defect.
fn narrow<Narrow: TryFrom<i64>>(value: i64) -> Narrow {
    match Narrow::try_from(value) {
        Ok(narrow) => narrow,
        Err(_) => PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::RelayedReplyUnreadable,
            },
        }
        .raise(),
    }
}

/// The `smallint` of a read stored `smallint`.
pub fn small_of(value: StoredSmallint) -> i16 {
    narrow(value.0)
}

/// The number of an attempt of a task run: 1 to the largest stored attempt.
pub type AttemptNumberWire = Int<1, { i16::MAX as i64 }>;

/// The wire value of an attempt number.
pub fn attempt_wire(attempt: i16) -> AttemptNumberWire {
    Int(i64::from(attempt))
}

/// The attempt number of a read wire attempt number.
pub fn attempt_of(value: AttemptNumberWire) -> i16 {
    narrow(value.0)
}

/// The `integer` of a read stored `integer`.
pub fn int_of(value: StoredInteger) -> i32 {
    narrow(value.0)
}

/// The count of a read `u32` count.
pub fn count_of(value: UnsignedCount) -> u32 {
    narrow(value.0)
}
