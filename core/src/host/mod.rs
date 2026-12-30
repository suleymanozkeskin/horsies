//! The host contract: the code that a client gives to the core, and the
//! handle that the core gives to a durable body.
//!
//! - [`AppCode`]: the closed traits that the core calls ([`DatabaseStepBody`],
//!   [`DurableBody`], [`StoredValueTypeCheck`], [`GraphBuilder`]).
//! - [`DurableContextHandle`]: the context of one durable wake-up.
//! - [`with_host_callback_mark`]: the mark of a callback that the core waits for.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod attempt_scope;
pub mod body_end;
pub mod call_name;
pub mod callback_bound;
pub use perennial_core_operations::client_calls::callback_mark;

pub mod code;
pub mod context_calls;
pub mod context_handle;
pub mod end_above_stored_maximum;
pub mod hosted_steps;
pub mod returned_output;
pub(crate) mod running_body;
pub mod step_statements;
pub mod task_body_built_in_end;
pub mod unhandled_failed_outcome;
pub mod unhandled_maybe_outcome;

pub use body_end::{
    settle_by_seal, BodySeal, DurableSuspendToken, EndingFailure, HostBodyEnd, Keeping,
    RecordUnreadablePlace,
};
pub use call_name::{ContextCallName, RefusalOfCall};
pub use callback_bound::{
    run_bounded_host_callback, HostCallbackGate, HostCallbackTimedOut, HOST_CALLBACK_BOUND,
};
pub use code::{
    AppCode, AppCodeParts, CodeRegistrationRefused, DatabaseStepBody, DatabaseStepFuture,
    DurableBody, DurableBodyFuture, DurableCode, StoredValueOwner, StoredValueTypeCheck,
    TypeMismatch, WorkflowCode, WorkflowCodeKey,
};
pub use context_calls::{ContextAnswer, ContextCall, ContextReply};
pub use context_handle::{
    BodyFacts, CallInFlight, CallLatch, CallWhileAnotherRuns, ContextCell, DurableContextHandle,
    SuspendFlag,
};
pub use perennial_core_operations::client_calls::callback_mark::{
    in_host_callback, with_host_callback_mark,
};
pub use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFailure, GraphBuildFuture, GraphBuildUserError,
    GraphBuilder, GraphInputUnreadable,
};

#[cfg(test)]
mod tests;

pub use attempt_scope::{
    current_attempt, with_async_attempt, with_blocking_attempt, NoAttemptInScope,
};
pub use end_above_stored_maximum::EndAboveStoredMaximum;
pub use hosted_steps::{
    DatabaseStepCall, HostedCode, InlineStepCall, StepCallerOutcome, StepConnection,
    StepConnectionOpened, StepTxHandle, StepTxToken,
};
pub use returned_output::{refused_return, returned_step_output, returned_workflow_output};
pub use step_statements::{
    answer_step_statement, transaction_control_word, StepParam, StepRow, StepStatement,
    StepStatementFailure, StepStatementOutcome, StepStatementRefusal, StepValue,
    STEP_STATEMENT_ROWS_MAXIMUM,
};
pub use task_body_built_in_end::task_body_built_in_end;
pub use unhandled_failed_outcome::{
    ReturnedFailedOutcome, UnhandledFailedOutcome, UnhandledFailedOutcomeName,
    UnhandledFailedOutcomeRefused,
};
pub use unhandled_maybe_outcome::{
    UnhandledMaybeOutcome, UnhandledMaybeOutcomeName, UnhandledMaybeOutcomeRefused,
};

// The task bodies of an app: the registry that `AppCode` holds, the two body
// traits that a client implements, and what a body answers.
// The bounds of `start_steps` that a client cuts its list by.
pub use perennial_core_model::core::defaults::{BATCH_ITEM_MAXIMUM, START_STEPS_ITEM_MAXIMUM};
pub use perennial_core_model::core::registry::task::{TaskRegistrationRefused, TaskRegistry};
pub use perennial_core_model::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, HostSeat, HostSeatRefused, HostSeatStart, RawTaskResult,
    RegisteredTask, TaskMetadata, TaskModule,
};
pub use perennial_core_model::core::task::{
    BuiltInTaskCode, CatalogOnlyCode, ContractCode, CustomCode, CustomCodeRefused, ExceptionRecord,
    OperationalCode, OutcomeCode, ResultBlocks, ResultOverBound, StoredErrorRefused, TaskError,
    TaskErrorCode, TaskErrorKind, MAX_RESULT_VALUE_BYTES,
};

// How an app stores its values (`AppCode` and the client config hold it).
pub use perennial_core_model::core::declarations::AppCodec;

// The child entries: the program of a worker child checks child mode first
// and serves the worker with the app's code.
pub use crate::worker::executor::child_host::{
    child_command, child_mode, child_runtime_shape, default_child_runtime_shape, run_child_host,
    BodyCarrier, BodyOutcome, BodyRun, BodyRunKey, BodyScope, BodyScopeSource, BodySpans, ChildApp,
    ChildArgs, ChildArgsError, ChildHostExit, ChildHostFacts, ChildLogSetup, ChildMode,
    EndedAttempt, EndedSpanMaker, EndedSpanScope, EventHandlerRefused, EventHandlerSet,
    EventLoopWatch, HandlerChildApp, HandlerError, HandlerSpanSource, HostCoreRead, HostCoreState,
    HostCoreStop, HostCoreWatch, HostLoop, HostLoopProgram, CHILD_MODE_ARGUMENT,
    CHILD_START_HOOK_BOUND,
};
pub use crate::worker::executor::protocol::RunWorkflow;
pub use crate::worker::otlp::{OtlpBodySpans, OtlpEndedSpanMaker, OtlpTraceError};
// The scope of a running body, and the start hooks of a child.
pub use perennial_core_model::core::child_start::{
    ChildHookFailure, ChildStartFacts, ChildStartFuture, ChildStartHook, NamedChildStartHook,
};
pub use running_body::run_work::{
    current_run, run_cancel_signal, run_cancel_state, run_fencing_token, run_stop_request,
    run_task_attempt, spawn_in_run, CancelCause, HostStopState, HostWork, HostWorkRefused,
    RequestedStop, RunCancelSignal, RunCancelState, RunHandle, RunHandleRefused, RunSignalRefused,
    RunSpawnRefused, RunStopRequest, WorkStopCause, MAX_RUN_WORK,
};
// The end path of a body that returned: the client asks the latch before it
// encodes what the body returned.
pub use crate::worker::executor::child_host::LoopSpanDefect;
pub use perennial_core_model::core::child_command::ChildCommand;
pub use perennial_core_model::core::served_app::{ServedApp, ServedDefinitions};
pub use running_body::end_path::{EndPathEntry, EndPathRefused, EndPathStep};
pub use running_body::run_work::{
    end_path_latch, end_path_step, enter_end_path, in_end_path, EndPathLatch,
};
// The fencing token of an attempt (`run_fencing_token`) and the failure of a
// child workflow that a task error carries.
pub use perennial_core_model::core::task::{
    AttemptLineage, AttemptOrigin, AttemptPlace, ClaimedPlace, FencingToken, FencingTokenRefused,
    RerunEpoch, SubWorkflowFailure, TaskAttempt, TaskAttemptRefused, TestRunPlace,
};

// The version of a workflow in the code registry.
pub use perennial_core_model::core::workflow::{WorkflowDefinitionError, WorkflowVersionNumber};

// What a durable body answers, and the requests and answers of the methods of
// its context.
pub use crate::durable::database_step::DatabaseStepTx;
pub use crate::durable::recorded_calls::{
    DurableSignalOrStartRequest, KeptUntil, RecordedEndRequest, RecordedLimit, RecordedRead,
    RecordedReadRefusal, RecordedReadTarget, RecordedReadWhat, RecordedRunRefusal, RecordedSend,
    RecordedSignal, RecordedSignalOrStart, RecordedSignalOrStartRefusal, RecordedSignalRefusal,
    RecordedStart, RecordedStartWithSignalRefusal, RecordedTaskRunCancel, RecordedWorkflowCommand,
    ReplayedRunState,
};
pub use crate::durable::waits::{
    ChangeAnswer, ChangeOfMember, OtherMembers, ReceivedSignal, SignalArrival, WaitAllAnswer,
    WaitAllMemberAnswer, WaitFirstAnswer, WaitMember, WaitUntil,
};
pub use crate::durable::{
    CodedArgument, DatabaseStepBodyError, DurableBodyError, DurableBodyResult, DurableChildRequest,
    DurableHandle, DurableSleepRequest, DurableStepOutcome, DurableSuspendReason,
    DurableSuspendSignal, DurableTaskBatch, DurableTaskBatchItem, DurableTaskRequest,
    HeldRunNotActive, InlineAttemptFacts, InlineStepBodyError, InvalidDurableCall, NewSegmentError,
    RecordBegun, RecordComputed, RecordSlot, StepHandleArgument, StepStopCause,
};
pub use perennial_core_store::workflow_engine::call_candidates::CallCandidates;
pub use perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin;
pub use perennial_core_store::workflow_engine::version_move::MoveDifference;

// The nodes of a graph that a builder gives.
pub use perennial_core_model::core::defaults::{
    GRAPH_JOIN_TREE_MAX_DEPTH, GRAPH_JOIN_TREE_MAX_NODES,
};
pub use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphJoinRule, GraphNodeKind,
    GraphNodeSpec, GraphSignalWaitNodeSpec, GraphSleepNodeSpec, GraphTaskNodeSpec,
    GraphTimerTarget,
};
pub use perennial_core_store::workflow_engine::join_tree::{GraphJoinMember, GraphJoinTree};

// The requests and answers of the calls of a durable context that send,
// start, signal, command, wait and read, the configs of its hosted steps,
// and the detail of a quarantine of its run.
pub use crate::durable::{DatabaseStepConfig, DeferredCallCause, InlineStepConfig};
pub use perennial_core_model::core::keys::key_text::{
    canonical_key_text, input_field_key_text, CanonicalKeyText, InputFieldKeyRefusal, KeyTextKind,
    KeyTextRefusal,
};
pub use perennial_core_model::core::keys::MatchKeyRule;
pub use perennial_core_model::core::task::error::{
    DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode, DeclaredErrorCodes,
};
pub use perennial_core_model::core::workflow::summary::{SubWorkflowSummary, SummaryRefused};
pub use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
pub use perennial_core_store::history::enqueue::{TaskSendItem, TaskSendTrace};
pub use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
pub use perennial_core_store::workflow_engine::change_waiters::{
    ChangeMemberRefusal, EndFailure, FailureMessage, ObservedFact, SeenToken, TaskEndFailure,
    TaskEndOutcome, TaskRunFact, TaskRunLocation, TokenMismatch, WatchedFact, WorkflowRunFact,
};
pub use perennial_core_store::workflow_engine::graph_blueprint_data::{
    parse_graph_blueprint_data, GraphBlueprintDataRefused, GraphTextBuilder, GraphTextFailure,
    GraphTextFuture, TextGraphBuilder, GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
    GRAPH_BLUEPRINT_DATA_VERSION,
};
pub use perennial_core_store::workflow_engine::lifecycle::{
    CommandAnswer, CommandRefusal, WorkflowRunCommandAction,
};
pub use perennial_core_store::workflow_engine::quarantine::{
    render_quarantine_detail, CodePlace, DetailProblem, DetailTarget, DetailText, NextCall,
    QuarantineDetail, QuarantineDetailUnreadable, ReturnFault, SentCall, StepCallKind,
    StepDefinitionMiss, UnreadableRecord,
};
pub use perennial_core_store::workflow_engine::run_origin::HookSubject;
pub use perennial_core_store::workflow_engine::signals::{
    EndRequestAnswer, EndRequestRefusal, EndRequested, EndRunCancelled, SignalDedup,
    SignalDelivery, SignalMatchKey, SignalOrStartAnswer, SignalOrStartRefusal, SignalRefusal,
    SignalSendAnswer, SignalSendRequest, SignalTargetKnowledge, WaitMatchKey,
};
pub use perennial_core_store::workflow_engine::start::{WorkflowStartItem, WorkflowStartTrace};
pub use perennial_core_store::workflow_engine::stored_run::DurableStepKind;
