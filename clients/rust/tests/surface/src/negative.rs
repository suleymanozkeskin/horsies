//! Negative cases: each one breaks one rule that a Rust type carries, so it must not compile. Each case is behind its own
//! cargo feature (`neg_NN_name`); its doc line states the rule and the expected error. The normal build compiles none.

#[cfg(feature = "neg_01_retry_code_of_another_task")]
pub mod neg_01 {
    use crate::fixtures::*;
    use horsies::Retry;
    use std::time::Duration;
    /// A retry policy names only codes of the task's own error enum (E0308).
    pub fn case() -> Retry<ChargeError> {
        Retry::fixed(2, Duration::from_secs(1)).on_error(OrderError::ORDER_REJECTED)
    }
}

#[cfg(feature = "neg_02_end_hook_input_mismatch")]
pub mod neg_02 {
    use crate::fixtures::*;
    use horsies::{DurableFunctionDefinitionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook's input is the `RunEndHookInput` of that workflow (E0308).
    pub fn case(
        spec: DurableFunctionDefinitionSpec<Fulfill>,
    ) -> DurableFunctionDefinitionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            BatchEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "neg_03_run_limit_key_of_another_input")]
pub mod neg_03 {
    use crate::fixtures::*;
    use horsies::TaskDefinitionSpec;
    /// The key function of a run limit takes the definition's own input (E0277).
    pub fn case(spec: TaskDefinitionSpec<Notify>) -> TaskDefinitionSpec<Notify> {
        spec.run_limit(LIMIT.per_key("account", account_of))
    }
}

#[cfg(feature = "neg_04_reply_to_signal_without_reply")]
pub mod neg_04 {
    use crate::fixtures::*;
    use horsies::{SignalReceived, WorkflowContext};
    use std::convert::Infallible;
    /// A signal with no reply (`Infallible`) takes no reply (E0277).
    pub async fn case(
        ctx: WorkflowContext,
        received: SignalReceived<Nudge, Infallible>,
        value: Infallible,
    ) {
        let _ = ctx.reply(&received, value).await;
    }
}

#[cfg(feature = "neg_05_wait_reply_of_signal_without_reply")]
pub mod neg_05 {
    use horsies::{Client, SignalSent};
    use std::convert::Infallible;
    use std::time::Duration;
    /// No reply wait can name a signal with no reply (E0277).
    pub async fn case(app: &Client, sent: SignalSent<Infallible>) {
        let _ = app.wait_reply(&sent, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "neg_06_graph_signal_with_reply")]
pub mod neg_06 {
    use crate::fixtures::*;
    use horsies::GraphDefinitionSpec;
    /// A graph signal takes no reply (E0308).
    pub fn case(spec: GraphDefinitionSpec<Batch>) -> GraphDefinitionSpec<Batch> {
        spec.signal(APPROVAL)
    }
}

#[cfg(feature = "neg_07_end_request_as_graph_signal")]
pub mod neg_07 {
    use crate::fixtures::*;
    use horsies::{EndRequest, GraphDefinitionSpec};
    /// The end request is not a signal: a graph cannot declare it (E0308).
    pub fn case(spec: GraphDefinitionSpec<Batch>) -> GraphDefinitionSpec<Batch> {
        spec.signal(EndRequest)
    }
}

#[cfg(feature = "neg_08_request_end_match_forgets_graph_refusal")]
pub mod neg_08 {
    use horsies::RequestEndRefusal;
    /// `request_end` answers a typed refusal for a graph run; a match names it (E0004).
    pub fn case(refusal: RequestEndRefusal) {
        match refusal {
            RequestEndRefusal::CommandNotAllowedInState(_) => {}
        }
    }
}

#[cfg(feature = "neg_09_unkeyed_send_matched_with_key_conflict")]
pub mod neg_09 {
    use horsies::SendError;
    /// A send with no key never answers `KeyConflict` (E0599).
    pub fn case(error: SendError<()>) {
        if let SendError::KeyConflict(_) = error {}
    }
}

#[cfg(feature = "neg_10_send_of_another_input")]
pub mod neg_10 {
    use crate::fixtures::*;
    use horsies::{Task, TaskCall};
    /// A call takes the task's own input type (E0308).
    pub fn case() -> TaskCall<Order, Receipt, ChargeError> {
        Charge::call(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "neg_11_published_value_of_another_type")]
pub mod neg_11 {
    use crate::fixtures::*;
    use horsies::Attempt;
    /// A published value takes its declared type (E0308).
    pub async fn case(attempt: Attempt) {
        let _ = attempt.publish(PROGRESS, "half".to_string()).await;
    }
}

#[cfg(feature = "neg_12_reply_of_another_type")]
pub mod neg_12 {
    use crate::fixtures::*;
    use horsies::{SignalReceived, WorkflowContext};
    /// A reply has the signal's reply type (E0308).
    pub async fn case(ctx: WorkflowContext, received: SignalReceived<Approval, Ack>) {
        let _ = ctx
            .reply(
                &received,
                Nudge {
                    text: "x".to_string(),
                },
            )
            .await;
    }
}

#[cfg(feature = "neg_13_sealed_refusal")]
pub mod neg_13 {
    use horsies::{RefusalSubject, RunNotFound};
    /// Only horsies makes a refusal (E0639).
    pub fn case(subject: RefusalSubject) -> RunNotFound {
        RunNotFound {
            subject,
            detail: String::new(),
        }
    }
}

#[cfg(feature = "neg_14_sealed_end_run_cancelled")]
pub mod neg_14 {
    use horsies::EndRunCancelled;
    /// Only a received end request makes the cancelled end (E0451).
    pub fn case(requested_at: chrono::DateTime<chrono::Utc>) -> EndRunCancelled {
        EndRunCancelled { requested_at }
    }
}

#[cfg(feature = "neg_15_sealed_id")]
pub mod neg_15 {
    use horsies::TaskRunId;
    /// An id comes from an answer or from `parse` (E0451).
    pub fn case(text: String) -> TaskRunId {
        TaskRunId { text }
    }
}

#[cfg(feature = "neg_16_wait_first_of_nine_members")]
pub mod neg_16 {
    use crate::fixtures::*;
    use horsies::WorkflowContext;
    use std::time::Duration;
    /// `wait_first` takes at most 8 members (the arity bound; E0277).
    pub async fn case(ctx: WorkflowContext) {
        let a = || NUDGE.arrival();
        let _ = ctx
            .wait_first(
                (a(), a(), a(), a(), a(), a(), a(), a(), a()),
                Duration::from_secs(1),
            )
            .await;
    }
}

#[cfg(feature = "neg_17_task_call_as_wait_member")]
pub mod neg_17 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    use std::time::Duration;
    /// A wait member is an arrival, a `ChangeOf` or a pending step, not a call (E0277).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx
            .wait_first((Charge::call(order),), Duration::from_secs(1))
            .await;
    }
}

#[cfg(feature = "neg_18_task_wait_match_forgets_refused")]
pub mod neg_18 {
    use crate::fixtures::*;
    use horsies::TaskWaitError;
    /// A match on a wait names every outcome (E0004).
    pub fn case(error: TaskWaitError<ChargeError>) {
        match error {
            TaskWaitError::Failed(_) => {}
            TaskWaitError::SystemFailure(_) => {}
            TaskWaitError::Cancelled(_) => {}
            TaskWaitError::DeadlinePassed(_) => {}
            TaskWaitError::WaitTimedOut(_) => {}
            TaskWaitError::ValueErased(_) => {}
        }
    }
}

#[cfg(feature = "neg_19_deferred_call_read_as_answer")]
pub mod neg_19 {
    use crate::fixtures::*;
    use horsies::{Client, Once, Task};
    use std::time::Duration;
    /// A keyed call in a caller's transaction is deferred: it has no run until `call_answer` (E0609).
    pub async fn case(app: &Client, connection: &mut TestConnection, order: Order) {
        let mut tx = app.transaction(connection);
        if let Ok(call) = tx
            .send_keyed(Charge::call(order), Once::new("k", Duration::ZERO))
            .await
        {
            let _ = call.run;
        }
    }
}

#[cfg(feature = "neg_20_task_cancel_with_running_steps")]
pub mod neg_20 {
    use crate::fixtures::*;
    use horsies::{Client, RunningSteps, TaskRunRef};
    /// A task run cancel takes a `CancelScope`; `RunningSteps` is for a workflow run (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.cancel(&run, RunningSteps::StopRunningSteps, "x").await;
    }
}

#[cfg(feature = "neg_21_request_end_of_task_run")]
pub mod neg_21 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    use std::time::Duration;
    /// Only a workflow run takes an end request (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.request_end(&run, Duration::from_secs(1), "x").await;
    }
}

#[cfg(feature = "neg_22_error_code_repeated")]
pub mod neg_22 {
    use horsies::HorsiesError;
    /// No two variants share a code (derive error).
    #[derive(HorsiesError)]
    pub enum Twice {
        #[horsies(code = "SAME")]
        First,
        #[horsies(code = "SAME")]
        Second,
    }
}

#[cfg(feature = "neg_23_error_code_text_invalid")]
pub mod neg_23 {
    use horsies::HorsiesError;
    /// A code is A-Z first, then A-Z, 0-9 or _ (derive error).
    #[derive(HorsiesError)]
    pub enum LowerCase {
        #[horsies(code = "card_declined")]
        Declined,
    }
}

#[cfg(feature = "neg_24_error_code_missing")]
pub mod neg_24 {
    use horsies::HorsiesError;
    /// Every variant names its code (derive error).
    #[derive(HorsiesError)]
    pub enum NoCode {
        Declined,
    }
}

#[cfg(feature = "neg_25_graph_end_hook_with_declared_error")]
pub mod neg_25 {
    use crate::fixtures::*;
    use horsies::{EndHook, GraphDefinitionSpec, Task};
    use std::time::Duration;
    /// A graph declares no error: its end hook input has `NoError` (E0308).
    pub fn case(spec: GraphDefinitionSpec<Batch>) -> GraphDefinitionSpec<Batch> {
        spec.end_hook(EndHook::task(
            FulfillEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "neg_26_once_without_keep")]
pub mod neg_26 {
    use horsies::Once;
    /// A key declares its window `keep` (E0061).
    pub fn case() -> Once {
        Once::new("k")
    }
}

#[cfg(feature = "neg_27_run_limit_without_when_full")]
pub mod neg_27 {
    use horsies::RunLimit;
    /// A run limit declares `WhenFull::Wait` or `WhenFull::Refuse` (E0061).
    pub const CASE: RunLimit = RunLimit::new("x", 1);
}

#[cfg(feature = "neg_28_call_not_committed_as_refusal")]
pub mod neg_28 {
    use horsies::CallAnswerError;
    /// "Not committed" is an answer of `call_answer`, not a refusal (E0599).
    pub fn case(error: CallAnswerError) {
        if let CallAnswerError::NotCommitted = error {}
    }
}

#[cfg(feature = "neg_29_not_published_as_refusal")]
pub mod neg_29 {
    use horsies::ValueReadError;
    /// "Not published yet" is an answer (`None`), not a refusal (E0599).
    pub fn case(error: ValueReadError) {
        if let ValueReadError::NotPublishedYet = error {}
    }
}

#[cfg(feature = "neg_30_end_join_on_task_wait")]
pub mod neg_30 {
    use crate::fixtures::*;
    use horsies::TaskWaitError;
    /// Only a graph run ends `EndJoinNotMet` (E0599).
    pub fn case(error: TaskWaitError<ChargeError>) {
        if let TaskWaitError::EndJoinNotMet(_) = error {}
    }
}

#[cfg(feature = "neg_31_task_spec_without_timeout")]
pub mod neg_31 {
    use crate::fixtures::*;
    use horsies::{Retention, Retry, TaskDefinitionSpec};
    /// A task declares its timeout (E0061).
    pub fn case() -> TaskDefinitionSpec<Notify> {
        TaskDefinitionSpec::new(execution(), Retry::none(), Retention::days(1))
    }
}

#[cfg(feature = "neg_32_defect_in_refusal_enum")]
pub mod neg_32 {
    use horsies::SendError;
    /// A programmer defect is a panic, never a refusal (E0599).
    pub fn case(error: SendError<()>) {
        if let SendError::AppCallInsideWorkerChildProcess(_) = error {}
    }
}

#[cfg(feature = "neg_33_signal_payload_of_another_signal")]
pub mod neg_33 {
    use crate::fixtures::*;
    use horsies::SignalCall;
    /// A signal takes its own payload type (E0308).
    pub fn case() -> SignalCall<Approval, Ack> {
        APPROVAL.with(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "neg_34_own_wait_member")]
pub mod neg_34 {
    use horsies::AnyWaitMember;
    /// The wait members are sealed: a program cannot add one (E0277).
    pub struct Mine;
    impl AnyWaitMember for Mine {
        type Answer = ();
    }
}

#[cfg(feature = "neg_35_workflow_registered_as_task")]
pub mod neg_35 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// The registry takes each definition by its kind (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Fulfill>()
    }
}

#[cfg(feature = "neg_36_repeat_of_an_answer")]
pub mod neg_36 {
    use crate::fixtures::*;
    use horsies::{Client, Sent, TaskRunRef};
    /// Only a lost reply is repaired by `repeat` (E0308).
    pub async fn case(app: &Client, sent: Sent<TaskRunRef<Order, Receipt, ChargeError>>) {
        let _ = app.repeat(sent).await;
    }
}

#[cfg(feature = "neg_37_thread_execution_for_async_task")]
pub mod neg_37 {
    use crate::fixtures::*;
    use horsies::{Execution, Retention, Retry, TaskDefinitionSpec};
    use std::time::Duration;
    /// An async task does not run on a thread seat (E0277).
    pub fn case() -> TaskDefinitionSpec<Notify> {
        let thread = Execution::shared_thread(QUEUE);
        TaskDefinitionSpec::new(
            thread,
            Duration::from_secs(1),
            Retry::none(),
            Retention::days(1),
        )
    }
}

#[cfg(feature = "neg_38_async_execution_for_blocking_task")]
pub mod neg_38 {
    use crate::fixtures::*;
    use horsies::{BlockingBody, Execution, Retention, Retry, TaskDefinitionSpec};
    use std::time::Duration;
    /// A blocking task does not run on an async seat (E0277).
    pub fn case() -> TaskDefinitionSpec<Resize, BlockingBody> {
        let seat = Execution::shared_async(QUEUE, Duration::from_secs(1));
        TaskDefinitionSpec::new_blocking(
            seat,
            Duration::from_secs(1),
            Retry::none(),
            Retention::days(1),
        )
    }
}

#[cfg(feature = "neg_39_blocking_body_as_async")]
pub mod neg_39 {
    use crate::fixtures::*;
    use horsies::{
        blocking, BlockingBody, BlockingTask, Execution, Retention, Retry, TaskDefinitionSpec,
    };
    use std::time::Duration;
    /// A blocking task body is a plain `fn` (E0053).
    pub struct Wrong;
    impl BlockingTask for Wrong {
        const NAME: &'static str = "wrong";
        type Input = Order;
        type Output = Receipt;
        type Error = ChargeError;
        fn spec() -> TaskDefinitionSpec<Self, BlockingBody> {
            let thread = Execution::shared_thread(QUEUE);
            TaskDefinitionSpec::new_blocking(
                thread,
                Duration::from_secs(1),
                Retry::none(),
                Retention::days(1),
            )
        }
        async fn run(attempt: blocking::Attempt, input: Order) -> Result<Receipt, ChargeError> {
            Err(ChargeError::GatewayTimeout)
        }
    }
}

#[cfg(feature = "neg_40_database_step_call_as_step")]
pub mod neg_40 {
    use crate::fixtures::*;
    use horsies::{DatabaseStepTask, WorkflowContext};
    /// A database step task runs only as a database step (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_step(Ledger::call(order)).await;
    }
}

#[cfg(feature = "neg_41_task_call_as_database_step")]
pub mod neg_41 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    /// A database step runs only a database step task (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_database_step(Charge::call(order)).await;
    }
}

#[cfg(feature = "neg_42_step_end_hook_input_mismatch")]
pub mod neg_42 {
    use crate::fixtures::*;
    use horsies::{EndHook, Task, WorkflowContext};
    use std::time::Duration;
    /// A step end hook's input is the `StepEndHookInput` of that step (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let hook = EndHook::task(FulfillEnded::definition(), Some(Duration::from_secs(60)));
        let _ = ctx
            .run_step_with_end_hooks(Charge::call(order), [hook])
            .await;
    }
}

#[cfg(feature = "neg_43_graph_signal_wait_with_reply")]
pub mod neg_43 {
    use crate::fixtures::*;
    use horsies::GraphBuilder;
    use std::time::Duration;
    /// A graph signal wait takes only a signal with no reply (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("approval", APPROVAL.arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "neg_44_graph_signal_wait_of_end_request")]
pub mod neg_44 {
    use horsies::{EndRequest, GraphBuilder};
    use std::time::Duration;
    /// `END_REQUEST` is forbidden in a graph signal wait (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("end", EndRequest::arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "neg_45_wait_all_of_an_arrival")]
pub mod neg_45 {
    use crate::fixtures::*;
    use horsies::WorkflowContext;
    /// `wait_all` takes only pending steps and children (E0277).
    pub async fn case(ctx: WorkflowContext) {
        let _ = ctx.wait_all((APPROVAL.arrival(),)).await;
    }
}

#[cfg(feature = "neg_46_wait_all_of_nine")]
pub mod neg_46 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    /// `wait_all` takes at most 8 members; `wait_all_list` takes more (E0277).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let p = ctx.start_step(Charge::call(order)).await;
        let _ = ctx
            .wait_all((
                p.clone(),
                p.clone(),
                p.clone(),
                p.clone(),
                p.clone(),
                p.clone(),
                p.clone(),
                p.clone(),
                p,
            ))
            .await;
    }
}

#[cfg(feature = "neg_47_pause_of_task_run")]
pub mod neg_47 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    /// Only a workflow run is paused (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.pause(&run, "x").await;
    }
}

#[cfg(feature = "neg_48_unblock_with_text")]
pub mod neg_48 {
    use crate::fixtures::*;
    use horsies::{Client, WorkflowRunRef};
    /// An unblock names a quarantine by its id, not by text (E0308).
    pub async fn case(app: &Client, run: WorkflowRunRef<Order, Receipt, OrderError>) {
        let _ = app.unblock(&run, "q-1", "x").await;
    }
}

#[cfg(feature = "neg_49_command_match_forgets_command_refusal")]
pub mod neg_49 {
    use horsies::{CommandApplied, CommandError, CommandNotAllowedInState};
    /// A match on a command names its own refusals (E0004).
    pub fn case(error: CommandError<CommandApplied, CommandNotAllowedInState>) {
        match error {
            CommandError::RunAlreadyEnded(_) => {}
            CommandError::OutcomeUnknown(_) => {}
            CommandError::Refused(_) => {}
        }
    }
}

#[cfg(feature = "neg_50_recorded_command_lost_reply")]
pub mod neg_50 {
    use horsies::{CommandNotAllowedInState, RecordedCommandError};
    /// A recorded command has no lost reply: a replay gives the recorded answer (E0599).
    pub fn case(error: RecordedCommandError<CommandNotAllowedInState>) {
        if let RecordedCommandError::OutcomeUnknown(_) = error {}
    }
}

#[cfg(feature = "neg_51_client_command_on_own_run")]
pub mod neg_51 {
    use horsies::{CommandApplied, CommandError, CommandNotAllowedInState};
    /// A command of the client is never on its own run (E0599).
    pub fn case(error: CommandError<CommandApplied, CommandNotAllowedInState>) {
        if let CommandError::CommandOnOwnRun(_) = error {}
    }
}

#[cfg(feature = "neg_52_child_node_error_side")]
pub mod neg_52 {
    use crate::fixtures::*;
    use horsies::{DurableFunction, GraphBuilder, WorkNode};
    /// A child node's error side holds `EndJoinNotMet` (E0308).
    pub fn case(g: &mut GraphBuilder, order: Order) -> WorkNode<Receipt, OrderError> {
        g.child("child", Fulfill::call(order))
    }
}

#[cfg(feature = "neg_53_node_outcome_end_join")]
pub mod neg_53 {
    use crate::fixtures::*;
    use horsies::NodeOutcome;
    /// A node outcome has no `EndJoinNotMet`: a child node puts it in its error side (E0599).
    pub fn case(outcome: NodeOutcome<Receipt, ChargeError>) {
        if let NodeOutcome::EndJoinNotMet(_) = outcome {}
    }
}

#[cfg(feature = "neg_54_publish_as_of_another_type")]
pub mod neg_54 {
    use crate::fixtures::*;
    use horsies::{GraphBuilder, Task};
    /// A node publishes its value under a published value of its value type (E0308).
    pub fn case(g: &mut GraphBuilder, order: Order) {
        let node = g.task("charge", Charge::call(order));
        g.publish_as(&node, PROGRESS);
    }
}

#[cfg(feature = "neg_55_change_of_state_of_task_run")]
pub mod neg_55 {
    use crate::fixtures::*;
    use horsies::{ChangeOf, ChangeOfStateError, Seen, TaskRunRef, WaitMember, WorkflowRunState};
    /// `ChangeOf::state` takes only a workflow run: a task run has no state wait (E0308).
    pub fn case(
        run: TaskRunRef<Order, Receipt, ChargeError>,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfStateError>> {
        ChangeOf::state(&run)
    }
}

#[cfg(feature = "neg_56_change_of_reply_without_reply")]
pub mod neg_56 {
    use horsies::{ChangeOf, SignalSent};
    use std::convert::Infallible;
    /// No reply wait can name a signal with no reply (E0277).
    pub fn case(sent: SignalSent<Infallible>) {
        let _ = ChangeOf::reply(&sent);
    }
}

#[cfg(feature = "neg_57_key_read_of_another_kind")]
pub mod neg_57 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedRun, Task, WorkflowRunRef};
    /// A key read answers a ref of its definition's run kind (E0308).
    pub async fn case(
        app: &Client,
    ) -> Option<KeyedRun<WorkflowRunRef<Order, Receipt, OrderError>>> {
        app.run_for_key(Charge::definition(), "k")
            .await
            .ok()
            .flatten()
    }
}

#[cfg(feature = "neg_58_step_read_of_another_type")]
pub mod neg_58 {
    use crate::fixtures::*;
    use horsies::{Client, NodeOutcome, StepState, Task, WorkflowRunRef};
    /// A step read is typed by the definition that it names (E0308).
    pub async fn case(
        app: &Client,
        run: WorkflowRunRef<Order, Receipt, OrderError>,
    ) -> Option<StepState<NodeOutcome<String, ChargeError>>> {
        app.step(&run, 1, Charge::definition()).await.ok()
    }
}

#[cfg(feature = "neg_59_transaction_rerun_of_workflow_is_inline")]
pub mod neg_59 {
    use crate::fixtures::*;
    use horsies::{Client, DurableFunction, Started, WorkflowRunRef};
    /// Every workflow start in a caller's transaction is deferred, never inline (E0308).
    pub async fn case(
        app: &Client,
        connection: &mut TestConnection,
        order: Order,
    ) -> Option<Started<WorkflowRunRef<Order, Receipt, OrderError>>> {
        let mut tx = app.transaction(connection);
        tx.start(Fulfill::call(order)).await.ok()
    }
}

#[cfg(feature = "neg_60_by_id_value_decoded")]
pub mod neg_60 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunId, TaskRunRef};
    use std::time::Duration;
    /// A ref by id leaves values encoded (E0308).
    pub async fn case(app: &Client, id: TaskRunId) -> Option<Receipt> {
        app.wait(&TaskRunRef::of_id(id), Duration::from_secs(1))
            .await
            .ok()
    }
}

#[cfg(feature = "neg_61_schedule_target_database_step")]
pub mod neg_61 {
    use crate::fixtures::*;
    use chrono_tz::Tz;
    use horsies::{DatabaseStepTask, Retention, Schedule, SchedulePattern};
    /// A schedule fires a task or a workflow, not a database step (E0277).
    pub fn case(order: Order) -> Schedule {
        Schedule::new(
            "s",
            Ledger::call(order),
            SchedulePattern::daily(1, 0),
            Tz::UTC,
            1,
        )
    }
}

#[cfg(feature = "neg_62_batch_of_two_definitions")]
pub mod neg_62 {
    use crate::fixtures::*;
    use horsies::{BatchItem, Client, Task};
    /// A batch holds calls of one definition (E0308).
    pub async fn case(app: &Client, order: Order) {
        let _ = app
            .send_batch(vec![
                BatchItem::new(Charge::call(order)),
                BatchItem::new(Notify::call(Nudge {
                    text: "x".to_string(),
                })),
            ])
            .await;
    }
}

#[cfg(feature = "neg_63_own_run_ref")]
pub mod neg_63 {
    use horsies::RunRef;
    /// The run refs are sealed: a program cannot add a target kind (E0277).
    pub struct Mine;
    impl RunRef for Mine {
        type Input = ();
        type Value = ();
        type Error = ();
        type State = ();
        type StateCode = ();
        type End = ();
        type StepOutcome = ();
        type WaitError = ();
        type CancelHow = ();
        type CancelRefusal = horsies::TaskCancelRefusal;
        type Rerun = ();
        type RerunError = horsies::TaskRerunError<()>;
        type KeyedRerunError = horsies::KeyedTaskRerunError<()>;
        type TransactionRerun = ();
        type TransactionRerunError = horsies::TaskTransactionRerunError;
    }
}

#[cfg(feature = "neg_64_time_bound_of_a_number")]
pub mod neg_64 {
    use horsies::WorkflowContext;
    /// A wait bound is a `Duration` or a `DateTime<Utc>`, not a number (E0277).
    pub async fn case(ctx: WorkflowContext) {
        ctx.sleep(60_u64).await;
    }
}

#[cfg(feature = "neg_65_repaired_answer_of_another_call")]
pub mod neg_65 {
    use crate::fixtures::*;
    use horsies::{Client, OutcomeUnknown, Repaired, Sent, Started, TaskRunRef, WorkflowRunRef};
    /// A repair answers the type of the lost call (E0308).
    pub async fn case(
        app: &Client,
        lost: OutcomeUnknown<Sent<TaskRunRef<Order, Receipt, ChargeError>>>,
    ) -> Option<Repaired<Started<WorkflowRunRef<Order, Receipt, OrderError>>>> {
        app.repeat(lost).await.ok()
    }
}

#[cfg(feature = "neg_66_output_of_workflow_run")]
pub mod neg_66 {
    use crate::fixtures::*;
    use horsies::{Client, WorkflowRunRef};
    use std::time::Duration;
    /// Live output belongs to a task run (E0308).
    pub async fn case(app: &Client, run: WorkflowRunRef<Order, Receipt, OrderError>) {
        let _ = app.wait_output(&run, None, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "neg_67_steps_of_task_run")]
pub mod neg_67 {
    use crate::fixtures::*;
    use horsies::{Client, PageRequest, TaskRunRef};
    /// Steps belong to a workflow run (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.steps(&run, PageRequest::first(10)).await;
    }
}

#[cfg(feature = "neg_68_untyped_lost_reply_as_typed")]
pub mod neg_68 {
    use crate::fixtures::*;
    use horsies::{InvalidCall, OutcomeUnknown, Sent, TaskRunRef};
    /// An untyped stored lost reply leaves its answer encoded (E0308).
    pub fn case(
        text: &str,
    ) -> Result<OutcomeUnknown<Sent<TaskRunRef<Order, Receipt, ChargeError>>>, InvalidCall> {
        OutcomeUnknown::parse(text)
    }
}

#[cfg(feature = "neg_69_end_run_cancelled_without_request")]
pub mod neg_69 {
    use horsies::{TimeReached, WorkflowResult};
    /// Only a received end request ends the run cancelled (E0599).
    pub fn case(reached: TimeReached) -> WorkflowResult<(), ()> {
        reached.end_run_cancelled()
    }
}

#[cfg(feature = "neg_70_blocking_task_registered_as_async")]
pub mod neg_70 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// A blocking task registers as a blocking task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Resize>()
    }
}

#[cfg(feature = "neg_71_invalid_config_as_refusal")]
pub mod neg_71 {
    use horsies::{InvalidConfig, Refusal};
    /// A configuration problem list is not a refusal (E0277).
    fn retry_of(refusal: &impl Refusal) {}
    pub fn case(invalid: InvalidConfig) {
        retry_of(&invalid);
    }
}

#[cfg(feature = "neg_72_run_end_hook_of_step_hook_input")]
pub mod neg_72 {
    use crate::fixtures::*;
    use horsies::{DurableFunctionDefinitionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook does not take a step end hook's input (E0308).
    pub fn case(
        spec: DurableFunctionDefinitionSpec<Fulfill>,
    ) -> DurableFunctionDefinitionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            ChargeStepEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "neg_73_run_summary_position")]
pub mod neg_73 {
    use horsies::RunSummary;
    /// A run list gives one feed position per page; a row has none (E0609).
    pub fn case(row: RunSummary) {
        let _ = row.position;
    }
}

#[cfg(feature = "neg_74_history_row_position")]
pub mod neg_74 {
    use chrono::{DateTime, Utc};
    use horsies::{Page, WorkflowRunEvent};
    /// A history row has no feed position: only the feed gives positions (E0609).
    pub fn case(page: Page<(DateTime<Utc>, WorkflowRunEvent)>) {
        for row in page.items {
            let _ = row.position;
        }
    }
}

#[cfg(feature = "neg_75_fire_refused_other_code")]
pub mod neg_75 {
    use horsies::FireRefusalCode;
    /// A refused fire has one of five causes only (E0599).
    pub fn case() -> FireRefusalCode {
        FireRefusalCode::KeyConflict
    }
}

#[cfg(feature = "neg_76_blocking_database_step_registered_as_async")]
pub mod neg_76 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// A blocking database step task registers as a blocking database step task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().database_step_task::<BlockingLedger>()
    }
}

#[cfg(feature = "neg_58_caller_state_wait_of_task_run")]
pub mod neg_58 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    use std::time::Duration;
    /// `Client::wait_change` takes only a workflow run: a task run has no state wait (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.wait_change(&run, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "neg_77_feed_declared_error_has_no_data")]
pub mod neg_77 {
    use horsies::TaskRunEndCause;
    /// A declared error in a feed or history event has its code only, never its data (E0609).
    pub fn case(cause: TaskRunEndCause) -> Option<String> {
        match cause {
            TaskRunEndCause::DeclaredError(declared) => Some(declared.data.text),
            _ => None,
        }
    }
}

#[cfg(feature = "neg_78_quarantined_event_has_no_detail")]
pub mod neg_78 {
    use horsies::WorkflowRunEvent;
    /// A quarantined event has no `detail`: read the run's `Quarantine` for it (E0026).
    pub fn case(event: WorkflowRunEvent) -> Option<String> {
        match event {
            WorkflowRunEvent::Quarantined { detail, .. } => Some(detail),
            _ => None,
        }
    }
}

#[cfg(feature = "neg_79_workflow_end_cause_misses_built_in")]
pub mod neg_79 {
    use horsies::WorkflowRunEndCause;
    /// A match on a workflow run end cause names `BuiltIn` too: an arm list without it is not exhaustive (E0004).
    pub fn case(cause: WorkflowRunEndCause) -> &'static str {
        match cause {
            WorkflowRunEndCause::Failure(_) => "failure",
            WorkflowRunEndCause::Cancel(_) => "cancel",
            WorkflowRunEndCause::Deadline(_) => "deadline",
            WorkflowRunEndCause::DeclaredError(_) => "declared",
        }
    }
}

#[cfg(feature = "neg_80_run_limit_key_code_is_not_deploy_code")]
pub mod neg_80 {
    use horsies::DeployCode;
    /// A run limit key refusal is an `InvalidCall` code, never a `DeployCode` (E0599).
    pub fn case() -> DeployCode {
        DeployCode::RunLimitHasNoKeyField
    }
}

#[cfg(feature = "neg_81_state_change_cause_misses_quarantine_lift")]
pub mod neg_81 {
    use horsies::StateChangeCause as C;
    /// A match on a state change cause names the two quarantine-lift causes too: an arm list without them is not exhaustive (E0004).
    pub fn case(cause: C) -> &'static str {
        match cause {
            C::PausedByOperator | C::PausedByRun | C::PausedByParent => "pause",
            C::ResumedByOperator | C::ResumedByRun | C::ResumedByParent => "resume",
            C::UnblockedByOperator | C::UnblockedByRun => "unblock",
            C::EndingByReturn
            | C::EndingByCodeAfterEndRequest
            | C::EndingByOperatorFail
            | C::EndingByOperatorCancel
            | C::EndingByRunFail
            | C::EndingByRunCancel
            | C::EndingByParentCancel
            | C::EndingByEndWindow
            | C::EndingByEndWindowWaitingForLimitPlace
            | C::EndingByEndWindowWhileQueuePaused
            | C::EndingByDeadline
            | C::EndingByDeadlineWaitingForLimitPlace
            | C::EndingByDeadlineWhileQueuePaused => "ending",
            C::RefusedByRunLimit => "refused",
            C::Ended => "ended",
        }
    }
}

#[cfg(feature = "neg_82_transaction_call_error_misses_transient")]
pub mod neg_82 {
    use horsies::TransactionCallError as E;
    /// A match on the refusals of a call in a caller's transaction names `TransientError` too (E0004).
    pub fn case(error: E) -> &'static str {
        match error {
            E::CallerTransactionFailed(_) => "failed",
            E::InvalidCall(_) => "invalid",
            E::DeployError(_) => "deploy",
        }
    }
}

#[cfg(feature = "neg_83_settings_unreadable_is_not_an_invalid_call_code")]
pub mod neg_83 {
    use horsies::InvalidCallCode;
    /// An unreadable connection setting is a `DeployCode`, never an `InvalidCallCode` (E0599).
    pub fn case() -> InvalidCallCode {
        InvalidCallCode::DatabaseConnectionSettingsUnreadable
    }
}

#[cfg(feature = "neg_84_signal_or_start_error_misses_key_kept_forever")]
pub mod neg_84 {
    use horsies::SignalOrStartError as E;
    /// A match on the refusals of `signal_or_start` names `KeyRunEndedKeyKeptForever` too (E0004).
    pub fn case(error: E<()>) -> &'static str {
        match error {
            E::KeyConflict(_) => "conflict",
            E::KeyRunEnding(_) => "ending",
            E::KeyRunEndedInsideWindow(_) => "window",
            E::RunLimitFull(_) => "limit",
            E::SignalBufferFull(_) => "buffer",
            E::SignalDedupKeyConflict(_) => "dedup",
            E::OutcomeUnknown(_) => "unknown",
            E::InvalidCall(_) => "invalid",
            E::DeployError(_) => "deploy",
            E::TransientError(_) => "transient",
        }
    }
}

#[cfg(feature = "neg_85_key_kept_forever_has_no_window_end")]
pub mod neg_85 {
    use horsies::KeyRunEndedKeyKeptForever as K;
    /// A key kept forever has no window end (E0609).
    pub fn case(kept: &K) -> chrono::DateTime<chrono::Utc> {
        kept.window_ends_at
    }
}

#[cfg(feature = "neg_86_step_end_hooks_never_answers_value_erased")]
pub mod neg_86 {
    use horsies::{ReadRefusal, StepReadError, ValueReadError};
    /// `step_end_hooks` reads no value, so its refusal is a `ReadRefusal` that has no `ValueErased` (E0308).
    pub fn case(error: StepReadError<ReadRefusal>) -> &'static str {
        match error {
            StepReadError::StepNotInGraph(_) => "graph",
            StepReadError::StepNotRecordedYet(_) => "recorded",
            StepReadError::GraphNotBuiltYet(_) => "built",
            StepReadError::Refused(ValueReadError::ValueErased(_)) => "erased",
            StepReadError::Refused(_) => "refused",
        }
    }
}

#[cfg(feature = "neg_87_state_wait_never_answers_token_of_another_run")]
pub mod neg_87 {
    use horsies::{StateWaitError, WorkflowRunStateCode};
    /// `wait_change` with no token never answers `TokenOfAnotherRun` (E0599).
    pub fn case(error: StateWaitError<WorkflowRunStateCode>) -> &'static str {
        match error {
            StateWaitError::WaitTimedOut(_) => "timed out",
            StateWaitError::TokenOfAnotherRun(_) => "token",
            StateWaitError::Refused(_) => "refused",
        }
    }
}

#[cfg(feature = "neg_88_inline_step_call_has_no_deadline")]
pub mod neg_88 {
    use crate::fixtures::*;
    use horsies::{Deadline, Task};
    use std::time::Duration;
    /// An inline step call has no `deadline` method (E0599).
    pub fn case(order: Order) {
        let _ =
            Charge::inline_call(order).deadline(Deadline::first_attempt(Duration::from_secs(60)));
    }
}

#[cfg(feature = "neg_89_inline_step_call_has_no_priority")]
pub mod neg_89 {
    use crate::fixtures::*;
    use horsies::Task;
    /// An inline step call has no `priority` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::inline_call(order).priority(1);
    }
}

#[cfg(feature = "neg_90_database_step_has_no_connection_type")]
pub mod neg_90 {
    use crate::fixtures::*;
    use horsies::{
        CallerTransaction, DatabaseStepTask, DatabaseStepTaskDefinitionSpec, NoError, Retry,
    };
    use std::time::Duration;
    pub struct Chosen;
    /// A database step task has no associated `Connection` type: its body gets `StepConnection` (E0437).
    impl DatabaseStepTask for Chosen {
        const NAME: &'static str = "chosen";
        type Input = Order;
        type Output = u64;
        type Error = NoError;
        type Connection = TestConnection;
        fn spec() -> DatabaseStepTaskDefinitionSpec<Self> {
            DatabaseStepTaskDefinitionSpec::new(Duration::from_secs(5)).retry(Retry::none())
        }
        async fn run(_tx: &mut CallerTransaction<'_>, _input: Order) -> Result<u64, NoError> {
            Ok(1)
        }
    }
}

#[cfg(feature = "neg_91_keyed_item_in_unkeyed_transaction_batch")]
pub mod neg_91 {
    use crate::fixtures::*;
    use horsies::{CallerTransaction, Once, Task};
    use std::time::Duration;
    /// A keyed item cannot go into `send_batch`: its items are calls, and `send_batch_keyed` takes call and key (E0308).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) {
        let _ = tx
            .send_batch(vec![(Charge::call(order), Once::new("k", Duration::ZERO))])
            .await;
    }
}
