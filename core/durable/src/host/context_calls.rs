//! The context calls of a durable body: the closed set [`ContextCall`], its
//! answers, the typed methods of [`DurableContextHandle`] and the wire entry
//! [`DurableContextHandle::dispatch_wire`].
//!
//! Every method runs one call through the latch and to its end
//! ([`DurableContextHandle::run_call`]). The typed methods give the Rust client
//! its calls; `dispatch_wire` gives the same calls to Python and TypeScript.
//! Both reach one function, [`execute`], so the journal of a call does not
//! depend on the way that it came.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedEndRequest, RecordedRead, RecordedReadTarget,
    RecordedReadTargetRequest, RecordedReadWhat, RecordedSend, RecordedSignal,
    RecordedSignalOrStart, RecordedStart, RecordedTaskRunCancel, RecordedWorkflowCommand,
    SignalTargetRequest, TaskRunOfRef, TaskRunTarget, WorkflowRunOfRef,
};
use crate::durable::waits::{
    OtherMembers, ReceivedSignal, SignalArrival, WaitAllAnswer, WaitFirstAnswer, WaitMember,
    WaitMemberRequest, WaitUntil,
};
use crate::durable::{
    DurableBodyError, DurableChildRequest, DurableContext, DurableHandle, DurableSleepRequest,
    DurableStepOutcome, DurableTaskBatch, DurableTaskRequest, InlineStepBodyError,
    InlineStepConfig, InvalidDurableCall, RecordBegun, RecordComputed, RecordSlot, StartedChild,
};
use crate::host::call_name::ContextCallName;
use crate::host::context_handle::{CallError, CallFuture, DurableContextHandle};
use crate::host::hosted_steps::{
    run_hosted_database_step, run_hosted_inline_step, DatabaseStepCall, HostServices,
    InlineStepCall, StepCallerOutcome, StepTxToken,
};
use crate::host::step_statements::{StepStatement, StepStatementOutcome};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_model::own_frame::in_own_frame;
use perennial_core_model::refusal::{CoreComponent, DefectCause, DefectSubject, PerennialDefect};
use perennial_core_operations::operations::wire::WireCall;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::SignalSendRequest;
use perennial_core_store::workflow_engine::start::WorkflowStartItem;

/// The asynchronous calls of a durable body: a closed set. A synchronous read
/// (`segment_steps_left`, `new_segment`) is not in it.
#[derive(Debug)]
pub enum ContextCall {
    RunStep(DurableTaskRequest),
    StartStep(DurableTaskRequest),
    /// Starts one queued step of the same task for each item, in item order.
    StartSteps(DurableTaskBatch),
    AwaitStep(DurableHandle),
    /// Runs the registered task body `task_name` as an inline step.
    RunInlineStep(InlineStepCall),
    /// Runs the registered database step body `task_name` as a database step.
    RunDatabaseStep(DatabaseStepCall),
    /// One statement of the open database step. It does not take the latch of
    /// the context: it belongs to the `RunDatabaseStep` call in flight.
    StepStatement {
        tx: StepTxToken,
        statement: StepStatement,
    },
    RunChild(DurableChildRequest),
    StartChild(DurableChildRequest),
    Sleep(DurableSleepRequest),
    StopSteps(Vec<DurableHandle>),
    RecordBegin,
    RecordFinish {
        slot: RecordSlot,
        computed: RecordComputed,
    },
    PatchApplies(String),
    Now,
    NewId,
    Publish {
        name: String,
        plain_value: Vec<u8>,
    },
    Send(TaskSendItem),
    Start(WorkflowStartItem),
    Signal(SignalTargetRequest),
    SignalOrStart(DurableSignalOrStartRequest),
    Reply {
        received: ReceivedSignal,
        plain_value: Vec<u8>,
    },
    RequestEnd {
        target: WorkflowRunOfRef,
        window: Duration,
        reason: String,
    },
    CommandWorkflowRun {
        target: WorkflowRunOfRef,
        action: WorkflowRunCommandAction,
        reason: String,
    },
    CancelTaskRun {
        target: TaskRunOfRef,
        scope: CancelScope,
        reason: String,
    },
    ReadOtherRun {
        target: RecordedReadTargetRequest,
        what: RecordedReadWhat,
    },
    WaitFirst {
        members: Vec<WaitMemberRequest>,
        until: WaitUntil,
        others: OtherMembers,
    },
    WaitAll {
        members: Vec<WaitMemberRequest>,
        early: Vec<SignalArrival>,
        until: WaitUntil,
    },
}

impl ContextCall {
    /// The name of the call. Pure.
    pub const fn name(&self) -> ContextCallName {
        match self {
            Self::RunStep(_) => ContextCallName::RunStep,
            Self::StartStep(_) => ContextCallName::StartStep,
            Self::StartSteps(_) => ContextCallName::StartSteps,
            Self::AwaitStep(_) => ContextCallName::AwaitStep,
            Self::RunInlineStep(_) => ContextCallName::RunInlineStep,
            Self::RunDatabaseStep(_) => ContextCallName::RunDatabaseStep,
            Self::StepStatement { .. } => ContextCallName::StepStatement,
            Self::RunChild(_) => ContextCallName::RunChild,
            Self::StartChild(_) => ContextCallName::StartChild,
            Self::Sleep(_) => ContextCallName::Sleep,
            Self::StopSteps(_) => ContextCallName::StopSteps,
            Self::RecordBegin => ContextCallName::RecordBegin,
            Self::RecordFinish { .. } => ContextCallName::RecordFinish,
            Self::PatchApplies(_) => ContextCallName::PatchApplies,
            Self::Now => ContextCallName::Now,
            Self::NewId => ContextCallName::NewId,
            Self::Publish { .. } => ContextCallName::Publish,
            Self::Send(_) => ContextCallName::Send,
            Self::Start(_) => ContextCallName::Start,
            Self::Signal(_) => ContextCallName::Signal,
            Self::SignalOrStart(_) => ContextCallName::SignalOrStart,
            Self::Reply { .. } => ContextCallName::Reply,
            Self::RequestEnd { .. } => ContextCallName::RequestEnd,
            Self::CommandWorkflowRun { .. } => ContextCallName::CommandWorkflowRun,
            Self::CancelTaskRun { .. } => ContextCallName::CancelTaskRun,
            Self::ReadOtherRun { .. } => ContextCallName::ReadOtherRun,
            Self::WaitFirst { .. } => ContextCallName::WaitFirst,
            Self::WaitAll { .. } => ContextCallName::WaitAll,
        }
    }
}

/// What a call answers when it succeeds: one variant for each answer type.
#[derive(Debug)]
pub enum ContextAnswer {
    /// The call has no value.
    Done,
    StepOutcome(DurableStepOutcome),
    Handle(DurableHandle),
    /// One handle for each item of the call, in item order.
    Handles(Vec<DurableHandle>),
    ChildStarted(StartedChild),
    /// The rows or the failure of a database step statement.
    StepStatement(StepStatementOutcome),
    Bool(bool),
    Time(DateTime<Utc>),
    Id(Uuid),
    RecordBegun(RecordBegun),
    Sent(RecordedSend),
    Started(RecordedStart),
    Signalled(RecordedSignal),
    SignalOrStarted(RecordedSignalOrStart),
    EndRequested(RecordedEndRequest),
    Commanded(RecordedWorkflowCommand),
    TaskCancelled(RecordedTaskRunCancel),
    Read(RecordedRead),
    WaitFirst(WaitFirstAnswer),
    WaitAll(WaitAllAnswer),
}

/// The reply of the wire entry: what a host does with it is its own rule.
#[derive(Debug)]
pub enum ContextReply {
    /// The call ran and answered.
    Answer(ContextAnswer),
    /// The call ended in a suspend. The host unwinds its body.
    Suspended,
    /// The context is sealed by a stop, or the body called after its suspend.
    /// The host unwinds its body.
    Stopped,
    /// The call failed for a cause that the body may handle or that quarantines
    /// the run.
    Failed(DurableBodyError),
    /// Another call was in flight: the host raises the defect in the body.
    Defect(PerennialDefect),
}

/// Runs `call` over the context behind its lock. The whole call is a database
/// call of Perennial, its waits for a connection and for a lock included; the
/// body of an inline step or of a database step enters its own phase.
#[expect(
    clippy::too_many_lines,
    reason = "one arm for each call of the closed set; a split would hide a missing call"
)]
pub(crate) fn execute(
    context: &mut DurableContext,
    call: ContextCall,
    services: HostServices,
) -> CallFuture<'_, ContextAnswer> {
    Box::pin(async move {
        let _database_call = context.enter_database_call();
        match call {
            ContextCall::RunInlineStep(step) => {
                in_own_frame(|| run_hosted_inline_step(context, &services, step))
                    .await
                    .map(ContextAnswer::StepOutcome)
            }
            ContextCall::RunDatabaseStep(step) => {
                in_own_frame(|| run_hosted_database_step(context, &services, step))
                    .await
                    .map(ContextAnswer::StepOutcome)
            }
            ContextCall::StepStatement { tx, statement } => Ok(ContextAnswer::StepStatement(
                services.open_step.run_statement(tx, statement).await,
            )),
            ContextCall::RunStep(r) => in_own_frame(|| context.run_task(r))
                .await
                .map(ContextAnswer::StepOutcome),
            ContextCall::StartStep(r) => in_own_frame(|| context.start_task(r))
                .await
                .map(ContextAnswer::Handle),
            ContextCall::StartSteps(b) => in_own_frame(|| context.start_tasks(b))
                .await
                .map(ContextAnswer::Handles),
            ContextCall::AwaitStep(h) => context.await_step(h).map(ContextAnswer::StepOutcome),
            ContextCall::RunChild(r) => in_own_frame(|| context.run_child(r))
                .await
                .map(ContextAnswer::StepOutcome),
            ContextCall::StartChild(r) => {
                let handle = in_own_frame(|| context.start_child(r)).await?;
                context
                    .child_as_started(handle)
                    .map(ContextAnswer::ChildStarted)
            }
            ContextCall::Sleep(r) => in_own_frame(|| context.sleep(r))
                .await
                .map(|()| ContextAnswer::Done),
            ContextCall::StopSteps(handles) => in_own_frame(|| context.stop_steps(&handles))
                .await
                .map(|()| ContextAnswer::Done),
            ContextCall::RecordBegin => in_own_frame(|| context.record_begin())
                .await
                .map(ContextAnswer::RecordBegun),
            ContextCall::RecordFinish { slot, computed } => {
                in_own_frame(|| context.record_finish(slot, computed))
                    .await
                    .map(ContextAnswer::StepOutcome)
            }
            ContextCall::PatchApplies(id) => in_own_frame(|| context.patch(&id))
                .await
                .map(ContextAnswer::Bool),
            ContextCall::Now => in_own_frame(|| context.now())
                .await
                .map(ContextAnswer::Time),
            ContextCall::NewId => in_own_frame(|| context.new_id())
                .await
                .map(ContextAnswer::Id),
            ContextCall::Publish { name, plain_value } => {
                in_own_frame(|| context.publish(&name, &plain_value))
                    .await
                    .map(|()| ContextAnswer::Done)
            }
            ContextCall::Send(item) => in_own_frame(|| context.send(item))
                .await
                .map(ContextAnswer::Sent),
            ContextCall::Start(item) => in_own_frame(|| context.start(item))
                .await
                .map(ContextAnswer::Started),
            ContextCall::Signal(r) => in_own_frame(|| context.signal_at_target(r))
                .await
                .map(ContextAnswer::Signalled),
            ContextCall::SignalOrStart(r) => in_own_frame(|| context.signal_or_start(r))
                .await
                .map(ContextAnswer::SignalOrStarted),
            ContextCall::Reply {
                received,
                plain_value,
            } => in_own_frame(|| context.reply(&received, &plain_value))
                .await
                .map(|()| ContextAnswer::Done),
            ContextCall::RequestEnd {
                target,
                window,
                reason,
            } => in_own_frame(|| context.request_end_at_target(target, window, &reason))
                .await
                .map(ContextAnswer::EndRequested),
            ContextCall::CommandWorkflowRun {
                target,
                action,
                reason,
            } => in_own_frame(|| context.command_workflow_run_at_target(target, action, &reason))
                .await
                .map(ContextAnswer::Commanded),
            ContextCall::CancelTaskRun {
                target,
                scope,
                reason,
            } => in_own_frame(|| context.cancel_task_run_at_target(target, scope, &reason))
                .await
                .map(ContextAnswer::TaskCancelled),
            ContextCall::ReadOtherRun { target, what } => {
                in_own_frame(|| context.read_other_run_at_target(target, what))
                    .await
                    .map(ContextAnswer::Read)
            }
            ContextCall::WaitFirst {
                members,
                until,
                others,
            } => in_own_frame(|| context.wait_first_at_target(&members, until, others))
                .await
                .map(ContextAnswer::WaitFirst),
            ContextCall::WaitAll {
                members,
                early,
                until,
            } => in_own_frame(|| context.wait_all_at_target(&members, &early, until))
                .await
                .map(ContextAnswer::WaitAll),
        }
    })
}

/// The reply of a finished call. Pure.
pub(crate) fn reply_of(result: Result<ContextAnswer, CallError>) -> ContextReply {
    match result {
        Ok(answer) => ContextReply::Answer(answer),
        Err(CallError::AnotherCallRuns) => {
            ContextReply::Defect(crate::host::CallWhileAnotherRuns.defect())
        }
        Err(CallError::ClientClosed) => ContextReply::Defect(PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::DurableContext),
            cause: DefectCause::ClientClosedDuringCall,
        }),
        Err(CallError::Body(error)) => ContextReply::of_body_error(error),
    }
}

impl ContextReply {
    /// The reply of a call that failed with `error`: a suspend, a stop, or a
    /// failure. Pure.
    pub fn of_body_error(error: DurableBodyError) -> ContextReply {
        match error {
            DurableBodyError::Suspend(_) => ContextReply::Suspended,
            DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::Quarantine(
                perennial_core_store::workflow_engine::quarantine::QuarantineDetail::DurableSuspendSwallowed {
                    ..
                },
            ) => ContextReply::Stopped,
            error @ (DurableBodyError::Quarantine(_)
            | DurableBodyError::NewSegment(_)
            | DurableBodyError::WorkflowFailed { .. }
            | DurableBodyError::InvalidCall(_)
            | DurableBodyError::LostClaim
            | DurableBodyError::RunNotActive { .. }
            | DurableBodyError::RunAbsent
            | DurableBodyError::CallDeferred { .. }
            | DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::Broker(_)
            | DurableBodyError::DatabaseFailureOfCall { .. }) => ContextReply::Failed(error),
        }
    }
}

/// The answer of a call that answered another type than its own: a defect of
/// the core.
fn answer_of_another_call(call: ContextCallName, answer: &ContextAnswer) -> ! {
    panic!(
        "the context call {} answered {answer:?}, which is the answer of another call",
        call.text()
    )
}

macro_rules! typed_call {
    ($handle:expr, $call:expr, $variant:ident) => {{
        let call = $call;
        let name = call.name();
        match $handle.run_typed(call).await? {
            ContextAnswer::$variant(value) => Ok(value),
            other => answer_of_another_call(name, &other),
        }
    }};
    ($handle:expr, $call:expr) => {{
        let call = $call;
        let name = call.name();
        match $handle.run_typed(call).await? {
            ContextAnswer::Done => Ok(()),
            other => answer_of_another_call(name, &other),
        }
    }};
}

impl DurableContextHandle {
    /// Runs one `call` of the wire and gives its reply.
    ///
    /// A `StepStatement` call does not take the latch: its statement runs on
    /// the transaction of the `RunDatabaseStep` call that is in flight.
    pub async fn dispatch_wire(&self, call: ContextCall) -> ContextReply {
        if let ContextCall::StepStatement { tx, statement } = call {
            return ContextReply::Answer(ContextAnswer::StepStatement(
                self.services().open_step.run_statement(tx, statement).await,
            ));
        }
        let services = self.services();
        reply_of(
            self.run_call(call.name(), move |context| execute(context, call, services))
                .await,
        )
    }

    /// Runs `call` for a typed method.
    async fn run_typed(&self, call: ContextCall) -> Result<ContextAnswer, DurableBodyError> {
        let services = self.services();
        self.run_call(call.name(), move |context| execute(context, call, services))
            .await
            .map_err(CallError::into_body_error)
    }

    /// Runs the registered task body `task_name` as an inline step.
    pub async fn run_inline_step(
        &self,
        step: InlineStepCall,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(self, ContextCall::RunInlineStep(step), StepOutcome)
    }

    /// Runs the registered database step body `task_name` as a database step.
    pub async fn run_database_step(
        &self,
        step: DatabaseStepCall,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(self, ContextCall::RunDatabaseStep(step), StepOutcome)
    }

    /// Runs one statement on the transaction of the open database step. It
    /// does not take the latch (see [`Self::dispatch_wire`]).
    pub async fn step_statement(
        &self,
        tx: StepTxToken,
        statement: StepStatement,
    ) -> StepStatementOutcome {
        self.services().open_step.run_statement(tx, statement).await
    }

    /// Runs one caller-transaction wire call on the transaction of the open
    /// database step. It does not take the latch: it belongs to the
    /// `RunDatabaseStep` call in flight.
    pub async fn run_step_caller_wire(
        &self,
        tx: StepTxToken,
        call: WireCall,
        family: ClientFamily,
    ) -> StepCallerOutcome {
        self.services()
            .open_step
            .run_caller_wire(tx, call, family)
            .await
    }

    /// Runs a task as a step and waits for its end.
    pub async fn run_step(
        &self,
        request: DurableTaskRequest,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(self, ContextCall::RunStep(request), StepOutcome)
    }

    /// Starts a task as a step and answers its handle.
    pub async fn start_step(
        &self,
        request: DurableTaskRequest,
    ) -> Result<DurableHandle, DurableBodyError> {
        typed_call!(self, ContextCall::StartStep(request), Handle)
    }

    /// Starts one queued step for each item of `batch` and answers their handles, in item
    /// order.
    pub async fn start_steps(
        &self,
        batch: DurableTaskBatch,
    ) -> Result<Vec<DurableHandle>, DurableBodyError> {
        typed_call!(self, ContextCall::StartSteps(batch), Handles)
    }

    /// Waits for the end of a started step.
    pub async fn await_step(
        &self,
        handle: DurableHandle,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(self, ContextCall::AwaitStep(handle), StepOutcome)
    }

    /// Runs a child workflow and waits for its end.
    pub async fn run_child(
        &self,
        request: DurableChildRequest,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(self, ContextCall::RunChild(request), StepOutcome)
    }

    /// Starts a child workflow and answers its handle.
    pub async fn start_child(
        &self,
        request: DurableChildRequest,
    ) -> Result<DurableHandle, DurableBodyError> {
        self.start_child_told(request)
            .await
            .map(|started| started.handle)
    }

    /// Starts a child workflow and answers its handle, and whether a run began.
    pub async fn start_child_told(
        &self,
        request: DurableChildRequest,
    ) -> Result<StartedChild, DurableBodyError> {
        typed_call!(self, ContextCall::StartChild(request), ChildStarted)
    }

    /// Sleeps until the request's instant.
    pub async fn sleep(&self, request: DurableSleepRequest) -> Result<(), DurableBodyError> {
        typed_call!(self, ContextCall::Sleep(request))
    }

    /// Stops the steps of `handles` (1 to 1,000 members).
    pub async fn stop_steps(&self, handles: Vec<DurableHandle>) -> Result<(), DurableBodyError> {
        typed_call!(self, ContextCall::StopSteps(handles))
    }

    /// Records the value that `compute` gives, once: a replay answers the
    /// stored value and does not call `compute`. It is `record_begin` and
    /// `record_finish` for a compute function that runs in this process.
    pub async fn record(
        &self,
        compute: impl FnOnce() -> Vec<u8>,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        match self.record_begin().await? {
            RecordBegun::Recorded(outcome) => Ok(outcome),
            RecordBegun::ComputeNow(slot) => {
                self.record_finish(slot, RecordComputed::Value(compute()))
                    .await
            }
        }
    }

    /// Runs an inline step: `body` runs in this process, inside the call.
    pub async fn inline_step<F, Fut>(
        &self,
        task_name: String,
        plain_input: Vec<u8>,
        config: InlineStepConfig,
        end_hooks: Vec<HookTargetSpec>,
        body: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnMut(Vec<u8>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send + 'static,
    {
        self.run_call(
            ContextCallName::RunInlineStep,
            move |context| -> CallFuture<'_, DurableStepOutcome> {
                Box::pin(async move {
                    context
                        .inline_step(&task_name, plain_input, config, &end_hooks, body)
                        .await
                })
            },
        )
        .await
        .map_err(CallError::into_body_error)
    }

    /// Begins a recorded value: the stored value, or the slot to compute for.
    pub async fn record_begin(&self) -> Result<RecordBegun, DurableBodyError> {
        typed_call!(self, ContextCall::RecordBegin, RecordBegun)
    }

    /// Ends a recorded value with what the host computed.
    pub async fn record_finish(
        &self,
        slot: RecordSlot,
        computed: RecordComputed,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        typed_call!(
            self,
            ContextCall::RecordFinish { slot, computed },
            StepOutcome
        )
    }

    /// Whether the patch `patch_id` applies to this run.
    pub async fn patch_applies(&self, patch_id: String) -> Result<bool, DurableBodyError> {
        typed_call!(self, ContextCall::PatchApplies(patch_id), Bool)
    }

    /// The recorded time of the run.
    pub async fn now(&self) -> Result<DateTime<Utc>, DurableBodyError> {
        typed_call!(self, ContextCall::Now, Time)
    }

    /// A recorded new id.
    pub async fn new_id(&self) -> Result<Uuid, DurableBodyError> {
        typed_call!(self, ContextCall::NewId, Id)
    }

    /// Publishes a value of the run.
    pub async fn publish(
        &self,
        name: String,
        plain_value: Vec<u8>,
    ) -> Result<(), DurableBodyError> {
        typed_call!(self, ContextCall::Publish { name, plain_value })
    }

    /// Sends a task run.
    pub async fn send(&self, item: TaskSendItem) -> Result<RecordedSend, DurableBodyError> {
        typed_call!(self, ContextCall::Send(item), Sent)
    }

    /// Starts a workflow run.
    pub async fn start(&self, item: WorkflowStartItem) -> Result<RecordedStart, DurableBodyError> {
        typed_call!(self, ContextCall::Start(item), Started)
    }

    /// Sends a signal.
    pub async fn signal(
        &self,
        request: SignalSendRequest,
    ) -> Result<RecordedSignal, DurableBodyError> {
        typed_call!(self, ContextCall::Signal(request.into()), Signalled)
    }

    /// Sends a signal to the run of a key, or starts it.
    pub async fn signal_or_start(
        &self,
        request: DurableSignalOrStartRequest,
    ) -> Result<RecordedSignalOrStart, DurableBodyError> {
        typed_call!(self, ContextCall::SignalOrStart(request), SignalOrStarted)
    }

    /// Replies to a received signal.
    pub async fn reply(
        &self,
        received: ReceivedSignal,
        plain_value: Vec<u8>,
    ) -> Result<(), DurableBodyError> {
        typed_call!(
            self,
            ContextCall::Reply {
                received,
                plain_value
            }
        )
    }

    /// Requests the end of another run.
    pub async fn request_end(
        &self,
        target: WorkflowRunLocation,
        window: Duration,
        reason: String,
    ) -> Result<RecordedEndRequest, DurableBodyError> {
        typed_call!(
            self,
            ContextCall::RequestEnd {
                target: target.into(),
                window,
                reason
            },
            EndRequested
        )
    }

    /// Commands another workflow run.
    pub async fn command_workflow_run(
        &self,
        target: WorkflowRunLocation,
        action: WorkflowRunCommandAction,
        reason: String,
    ) -> Result<RecordedWorkflowCommand, DurableBodyError> {
        typed_call!(
            self,
            ContextCall::CommandWorkflowRun {
                target: target.into(),
                action,
                reason
            },
            Commanded
        )
    }

    /// Cancels a task run.
    pub async fn cancel_task_run(
        &self,
        target: TaskRunLocation,
        scope: CancelScope,
        reason: String,
    ) -> Result<RecordedTaskRunCancel, DurableBodyError> {
        typed_call!(
            self,
            ContextCall::CancelTaskRun {
                target: target.into(),
                scope,
                reason
            },
            TaskCancelled
        )
    }

    /// Reads state or published values of another run.
    pub async fn read_other_run(
        &self,
        target: RecordedReadTarget,
        what: RecordedReadWhat,
    ) -> Result<RecordedRead, DurableBodyError> {
        typed_call!(
            self,
            ContextCall::ReadOtherRun {
                target: target.into(),
                what
            },
            Read
        )
    }

    /// Waits for the first of the members. It stops nothing.
    pub async fn wait_first(
        &self,
        members: Vec<WaitMember>,
        until: WaitUntil,
    ) -> Result<WaitFirstAnswer, DurableBodyError> {
        self.wait_first_with_others(members, until, OtherMembers::LetRun)
            .await
    }

    /// Waits for the first of the members, and does `others` with the members
    /// that did not come first.
    pub async fn wait_first_with_others(
        &self,
        members: Vec<WaitMember>,
        until: WaitUntil,
        others: OtherMembers,
    ) -> Result<WaitFirstAnswer, DurableBodyError> {
        let members: Vec<WaitMemberRequest> = members.into_iter().map(Into::into).collect();
        typed_call!(
            self,
            ContextCall::WaitFirst {
                members,
                until,
                others
            },
            WaitFirst
        )
    }

    /// Waits for all members.
    pub async fn wait_all(
        &self,
        members: Vec<WaitMember>,
        early: Vec<SignalArrival>,
        until: WaitUntil,
    ) -> Result<WaitAllAnswer, DurableBodyError> {
        let members: Vec<WaitMemberRequest> = members.into_iter().map(Into::into).collect();
        typed_call!(
            self,
            ContextCall::WaitAll {
                members,
                early,
                until
            },
            WaitAll
        )
    }
}

#[cfg(test)]
mod client_closed_tests {
    use super::*;

    #[test]
    fn a_call_cancelled_with_its_runtime_replies_the_defect_client_closed_during_call() {
        let reply = reply_of(Err(CallError::ClientClosed));
        let ContextReply::Defect(defect) = reply else {
            panic!("a closed client is a defect, got {reply:?}")
        };
        assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
    }
}
