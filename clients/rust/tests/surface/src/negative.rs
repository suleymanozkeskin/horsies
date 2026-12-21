//! Negative cases: each one breaks one rule that a Rust type or lint carries, so `cargo check` must refuse it. Each
//! case is behind its own cargo feature; its doc line states the rule and the expected error. The normal build
//! compiles none. `t*` cases come from the typing test and the v10 decisions; `v9_*` cases are the v9 negative cases
//! that still apply, with their v9 numbers.

// ---------------------------------------------------------------------------------------------------------------------
// The typing test and the v10 decisions
// ---------------------------------------------------------------------------------------------------------------------

#[cfg(feature = "t01_missing_key_conflict")]
pub mod t01 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedSendOutcome, Once, Task};
    use std::time::Duration;
    /// A `match` after `send_keyed` that leaves out the answer `KeyConflict` fails (E0004).
    pub async fn case(app: &Client, order: Order) -> u16 {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_sent) => 202,
            KeyedSendOutcome::NotSent(_reason) => 503,
            KeyedSendOutcome::MaybeSent(_maybe) => 202,
        }
    }
}

#[cfg(feature = "t02_or_pattern_answer_and_failure")]
pub mod t02 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedSendOutcome, Once, Task};
    use std::time::Duration;
    /// One arm cannot bind the answer `KeyConflict` and the failure `NotSent`: two types, no shared base (E0308).
    pub async fn case(app: &Client, order: Order) -> String {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_sent) => "sent".to_string(),
            KeyedSendOutcome::KeyConflict(either) | KeyedSendOutcome::NotSent(either) => {
                format!("{either:?}")
            }
            KeyedSendOutcome::MaybeSent(_maybe) => "not confirmed yet".to_string(),
        }
    }
}

#[cfg(feature = "t03_err_enum_is_not_a_reason")]
pub mod t03 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedSendOutcome, Once, Reason, Task};
    use std::time::Duration;
    fn status_for(reason: &impl Reason) -> String {
        format!("{}: {}", reason.code(), reason.retry())
    }
    /// The outcome enum of a write is not a `Reason`, so a general arm cannot answer "maybe" as "not" (E0277).
    pub async fn case(app: &Client, order: Order) -> String {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_) | KeyedSendOutcome::KeyConflict(_) => "answered".to_string(),
            other => status_for(&other),
        }
    }
}

#[cfg(feature = "t04_dropped_send")]
pub mod t04 {
    use crate::fixtures::*;
    use horsies::{Client, Task};
    /// A bare `app.send(..).await;` drops a `#[must_use]` outcome enum (`unused_must_use` denied).
    pub async fn case(app: &Client, nudge: Nudge) -> u16 {
        app.send(Notify::call(nudge)).await;
        202
    }
}

#[cfg(feature = "t05_dropped_step")]
pub mod t05 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    /// A bare `ctx.run_step(..).await;` drops a step outcome: the refund case of the held-out dispute program
    /// (`unused_must_use` denied).
    pub async fn case(ctx: &WorkflowContext, order: Order) -> &'static str {
        ctx.run_step(Charge::call(order)).await;
        "REFUND_BUYER"
    }
}

#[cfg(feature = "t06_question_mark_on_declared_error")]
pub mod t06 {
    use crate::fixtures::*;
    use horsies::{RunStop, Task, WorkflowContext};
    /// `?` on a step whose task declares an error does not compile: `RunStop<E>` converts only from
    /// `StepError<NoError>`, so a declared error that a task adds later fails the build on that line (E0277).
    pub async fn case(ctx: &WorkflowContext, order: Order) -> Result<Receipt, RunStop<OrderError>> {
        let receipt = ctx.run_step(Charge::call(order)).await?;
        Ok(receipt)
    }
}

#[cfg(feature = "t07_request_end_on_graph_run")]
pub mod t07 {
    use crate::fixtures::*;
    use horsies::{Client, Graph, WorkflowRunId};
    use std::time::Duration;
    /// `request_end` takes only a `DurableRunRef`: a graph run there fails the build (E0308).
    pub async fn case(app: &Client, id: WorkflowRunId) {
        let run = Batch::ref_of(id);
        let _ = app
            .request_end(&run, Duration::from_secs(60), "operator stop")
            .await;
    }
}

#[cfg(feature = "t08_keyed_item_in_send_batch")]
pub mod t08 {
    use crate::fixtures::*;
    use horsies::{Client, Once, Task};
    use std::time::Duration;
    /// `send_batch` takes unkeyed calls only; a keyed item goes to `send_batch_keyed` (E0308).
    pub async fn case(app: &Client, nudge: Nudge) {
        let keyed_item = (
            Notify::call(nudge),
            Once::keep("k", Duration::from_secs(60)),
        );
        let _ = app.send_batch(vec![keyed_item]).await;
    }
}

#[cfg(feature = "t09_maybe_where_not_required")]
pub mod t09 {
    use crate::fixtures::*;
    use horsies::{Client, Reason, SendOutcome, SendReason, Task};
    fn count_not_sent(reason: SendReason) -> String {
        format!("not sent: {}", reason.code())
    }
    /// A `MaybeSent` is never a kind of `NotSent`: it does not fit where a `NotSent` reason is required (E0308).
    pub async fn case(app: &Client, nudge: Nudge) -> String {
        match app.send(Notify::call(nudge)).await {
            SendOutcome::Sent(_sent) => "sent".to_string(),
            SendOutcome::NotSent(reason) => count_not_sent(reason),
            SendOutcome::MaybeSent(maybe) => count_not_sent(maybe),
        }
    }
}

#[cfg(feature = "t10_question_mark_on_a_write")]
pub mod t10 {
    use crate::fixtures::*;
    use horsies::{Client, Task};
    use std::error::Error;
    /// A write that can end in a Maybe gives a flat outcome enum, not a `Result`: `?` cannot pass a lost reply on as an
    /// error, so `app.send(..).await?` does not compile (E0277: the `?` operator cannot be applied to `SendOutcome`).
    pub async fn case(app: &Client, nudge: Nudge) -> Result<u16, Box<dyn Error>> {
        let _sent = app.send(Notify::call(nudge)).await?;
        Ok(202)
    }
}

#[cfg(feature = "t11_unused_bound_outcome")]
pub mod t11 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    /// A bound outcome that the code never reads fails the build (`unused_variables` denied by the program
    /// template).
    pub async fn case(ctx: &WorkflowContext, order: Order) {
        let refunded = ctx.run_step(Charge::call(order)).await;
    }
}

#[cfg(feature = "t12_unkeyed_send_has_no_key_conflict")]
pub mod t12 {
    use horsies::SendOutcome;
    /// A send with no key has no `KeyConflict` outcome: `SendOutcome` has no such variant (E0599).
    pub fn case<R>(outcome: SendOutcome<R>) {
        if let SendOutcome::KeyConflict(_) = outcome {}
    }
}

#[cfg(feature = "t13_test_runtime_outside_its_scope")]
pub mod t13 {
    use crate::fixtures::*;
    use horsies::{Definitions, TestRuntime, TestSettings};
    /// A test runtime exists only inside `TestRuntime::run`; there is no `create` and no close on drop (E0599).
    pub async fn case() {
        let _ = TestRuntime::create(
            Definitions::new().task::<Notify>(),
            TestSettings::new("postgres://test"),
        )
        .await;
    }
}

#[cfg(feature = "t14_workflow_without_attribute")]
pub mod t14 {
    use crate::fixtures::*;
    use horsies::{DurableFunction, DurableFunctionSpec, Execution, RunStop, WorkflowContext};
    use std::time::Duration;
    /// A durable function impl without `#[horsies::workflow]` misses `BODY_FACTS`, so its body is never unscanned
    /// (E0046).
    pub struct Unscanned;
    impl DurableFunction for Unscanned {
        const NAME: &'static str = "unscanned";
        const VERSION: u16 = 1;
        type Input = Order;
        type Output = Receipt;
        type Error = OrderError;
        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(60))
        }
        async fn run(_ctx: WorkflowContext, input: Order) -> Result<Receipt, RunStop<OrderError>> {
            Ok(Receipt { id: input.account })
        }
    }
}

#[cfg(feature = "t15_once_with_a_bare_length")]
pub mod t15 {
    use horsies::Once;
    use std::time::Duration;
    /// A bare length is never a public argument whose meaning the name does not state: `Once::new(key, length)` is
    /// gone; `Once::keep(key, length)` names it (E0599).
    pub fn case() -> Once {
        Once::new("k", Duration::from_secs(60))
    }
}

#[cfg(feature = "t16_deadline_with_a_bare_length")]
pub mod t16 {
    use horsies::Deadline;
    use std::time::Duration;
    /// `Deadline::every_attempt(length)` is gone; `Deadline::every_attempt_start_by(length)` names the length (E0599).
    pub fn case() -> Deadline {
        Deadline::every_attempt(Duration::from_secs(60))
    }
}

#[cfg(feature = "t17_wait_answer_still_open_in_err")]
pub mod t17 {
    use crate::fixtures::*;
    use horsies::{TaskRunEndReason, WaitError};
    /// `StillOpen` is an answer of `wait`, on the `Ok` side: `WaitError` has no `StillOpen` (E0599).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        if let WaitError::StillOpen(_) = error {}
    }
}

#[cfg(feature = "t18_publish_has_no_outcome")]
pub mod t18 {
    use crate::fixtures::*;
    use horsies::WorkflowContext;
    /// `publish` gives no outcome (horsies records a failure there, and the run goes on): there is nothing to match
    /// (E0308).
    pub async fn case(ctx: &WorkflowContext) {
        match ctx.publish(STAGE, "charging".to_string()).await {
            Ok(()) => {}
            Err(_) => {}
        }
    }
}

#[cfg(feature = "t19_error_code_equals_outcome_kind")]
pub mod t19 {
    use horsies::HorsiesError;
    use serde::{Deserialize, Serialize};
    /// A declared error code may not equal an outcome kind or a reason of horsies (derive error).
    #[derive(Debug, Clone, HorsiesError, Serialize, Deserialize)]
    pub enum Mailer {
        #[horsies(code = "NOT_SENT")]
        NotSent,
    }
}

#[cfg(feature = "t20_node_id_on_durable_function_run")]
pub mod t20 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef, Task};
    /// A step read takes the address of its form: a step number on a durable-function run, never a node id
    /// (E0277).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.step(&run, "charge", Charge::definition()).await;
    }
}

#[cfg(feature = "t21_repeat_of_a_keyed_maybe")]
pub mod t21 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedSendOutcome, Once, Task};
    use std::time::Duration;
    /// A keyed write is repaired by the same call again; its maybe is not `Repeatable` (E0277).
    pub async fn case(app: &Client, order: Order) {
        let key = Once::keep("k", Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_)
            | KeyedSendOutcome::KeyConflict(_)
            | KeyedSendOutcome::NotSent(_) => {}
            KeyedSendOutcome::MaybeSent(maybe) => {
                let _ = app.repeat(maybe).await;
            }
        }
    }
}

#[cfg(feature = "t22_held_answer_of_another_verb")]
pub mod t22 {
    use crate::fixtures::*;
    use horsies::{CallAnswer, Client, DeferredSend, KeyedSendOutcome, TaskRunRef};
    /// `call_answer` gives the outcome of its own verb: an unkeyed held send never answers `KeyConflict` (E0308).
    pub async fn case(app: &Client, call: DeferredSend<TaskRunRef<Order, Receipt, ChargeError>>) {
        if let Ok(CallAnswer::Resolved(KeyedSendOutcome::KeyConflict(_))) =
            app.call_answer(&call).await
        {}
    }
}

#[cfg(feature = "t23_parsed_deferred_call_without_its_verb")]
pub mod t23 {
    use horsies::{Client, DeferredCall};
    /// A parsed deferred call is the closed union of the held verbs: `call_answer` takes the verb's own type, never
    /// the union (E0277).
    pub async fn case(app: &Client, text: &str) {
        if let Ok(parsed) = DeferredCall::parse(text) {
            let _ = app.call_answer(&parsed).await;
        }
    }
}

#[cfg(feature = "t24_task_body_returns_a_workflow_stop")]
pub mod t24 {
    use crate::fixtures::*;
    use horsies::{Attempt, AttemptStop, EndRunCancelled};
    /// A task body takes no end request: `AttemptStop` has no conversion from the cancelled end of a durable body
    /// (E0277).
    pub fn case(
        _attempt: Attempt,
        ended: EndRunCancelled,
    ) -> Result<Receipt, AttemptStop<ChargeError>> {
        Err(ended)?
    }
}

#[cfg(feature = "t25_end_of_an_open_task_run")]
pub mod t25 {
    use horsies::{RunEndKind, TaskRunState, TaskRunStatus};
    /// A run-state read is a closed union by state: an open task run has no end; only `RunEnded` holds one (E0609).
    pub fn case(state: &TaskRunState) -> Option<RunEndKind> {
        match &state.state {
            TaskRunStatus::Open(open) => Some(open.end),
            TaskRunStatus::Ended(ended) => Some(ended.end),
        }
    }
}

#[cfg(feature = "t26_wrapped_reason_code")]
pub mod t26 {
    use horsies::{ReasonCode, TransientCode};
    /// `ReasonCode` is flat: one variant per code text; no variant wraps a catalog, so a code has one spelling
    /// (E0599).
    pub fn case() -> ReasonCode {
        ReasonCode::Transient(TransientCode::DatabaseUnreachable)
    }
}

#[cfg(feature = "t27_repeat_of_a_dedup_keyed_signal")]
pub mod t27 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef, SignalOutcome};
    /// A signal with a dedup key is repaired by the same call again: its `MaybeSignaled` is not `Repeatable` (E0277).
    pub async fn case(
        app: &Client,
        run: &DurableRunRef<Order, Receipt, OrderError>,
        approval: Approval,
    ) {
        if let SignalOutcome::MaybeSignaled(maybe) = app
            .signal(run, APPROVAL.with(approval).dedup_key("k"))
            .await
        {
            let _ = app.repeat(maybe).await;
        }
    }
}

#[cfg(feature = "t28_code_outside_the_exact_set")]
pub mod t28 {
    use crate::fixtures::*;
    use horsies::{Client, SendOutcome, SendReason, SendTransient, Task};
    /// A coded reason carries the exact codes of its call: `send` never gives `DatabaseStatementCompletionUnknown` (a
    /// read code), so its `SendTransient` has no such variant (E0599).
    pub async fn case(app: &Client, order: Order) -> bool {
        match app.send(Charge::call(order)).await {
            SendOutcome::NotSent(SendReason::TransientError(error)) => {
                matches!(
                    error.code,
                    SendTransient::DatabaseStatementCompletionUnknown
                )
            }
            _ => false,
        }
    }
}

#[cfg(feature = "t29_transient_error_in_a_caller_transaction")]
pub mod t29 {
    use crate::fixtures::*;
    use horsies::{CallerTransaction, Task, TransactionSendReason};
    /// A fault of a statement on the caller connection aborts the caller's transaction: a call there answers
    /// `CallerTransactionFailed` with that code as its cause, never `TransientError` (E0599).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) -> bool {
        matches!(
            tx.send(Charge::call(order)).await,
            Err(TransactionSendReason::TransientError(_))
        )
    }
}

#[cfg(feature = "t30_end_of_an_open_keyed_run")]
pub mod t30 {
    use horsies::{KeyedRun, RunEndKind};
    /// A keyed run is a closed union by state: an open keyed run has no end; only `KeyedRunEnded` holds one (E0609).
    pub fn case<R>(keyed: &KeyedRun<R>) -> RunEndKind {
        match keyed {
            KeyedRun::Open(open) => open.end,
            KeyedRun::Ended(ended) => ended.end,
        }
    }
}

#[cfg(feature = "t31_end_of_an_open_step")]
pub mod t31 {
    use horsies::{RunEndKind, StepFacts};
    /// A step is a closed union by state: an open step has no end; only `StepEnded` holds one (E0609).
    pub fn case(step: &StepFacts) -> RunEndKind {
        match step {
            StepFacts::Open(open) => open.end,
            StepFacts::Ended(ended) => ended.end,
            StepFacts::Skipped(_) | StepFacts::Released(_) => RunEndKind::Cancelled,
        }
    }
}

#[cfg(feature = "t33_end_of_a_skipped_step")]
pub mod t33 {
    use horsies::{RunEndKind, StepFacts};
    /// A step is a closed union by state: a skipped step ran no run and has no end; only `StepEnded` holds one
    /// (E0609).
    pub fn case(step: &StepFacts) -> RunEndKind {
        match step {
            StepFacts::Skipped(skipped) => skipped.end,
            StepFacts::Ended(ended) => ended.end,
            StepFacts::Open(_) | StepFacts::Released(_) => RunEndKind::Cancelled,
        }
    }
}

#[cfg(feature = "t37_run_of_a_step_with_no_run")]
pub mod t37 {
    use horsies::{RunId, StepEnded};
    /// The run of an ended step is a closed union: a step kind with no run (`StepRun::StepHasNoRun`) holds none, so the
    /// run is read only after a match on `StepHasRun` (E0609).
    pub fn case(step: &StepEnded) -> &RunId {
        &step.run.run
    }
}

#[cfg(feature = "t38_run_not_made_yet")]
pub mod t38 {
    use horsies::{RunId, StepOpen};
    /// The run of an open step is a closed union: a step whose run is not made yet (`OpenStepRun::StepRunNotMadeYet`)
    /// holds none, so the run is read only after a match on `StepHasRun` (E0609).
    pub fn case(step: &StepOpen) -> &RunId {
        &step.run.run
    }
}

#[cfg(feature = "t32_end_of_an_open_attempt")]
pub mod t32 {
    use horsies::{AttemptEnd, AttemptFacts};
    /// An attempt is a closed union by state: an open attempt has no end; only `AttemptEnded` holds one (E0609).
    pub fn case(attempt: &AttemptFacts) -> AttemptEnd {
        match attempt {
            AttemptFacts::Open(open) => open.end.clone(),
            AttemptFacts::ReleasedAtDrain(released) => released.end.clone(),
            AttemptFacts::Ended(ended) => ended.end.clone(),
        }
    }
}

#[cfg(feature = "t39_end_of_an_attempt_released_at_a_drain")]
pub mod t39 {
    use horsies::{AttemptEnd, AttemptFacts};
    /// An attempt that its worker released at a drain is not ended, so it has no end; only `AttemptEnded` holds one
    /// (E0609). `controls::end_of_an_attempt` is the control.
    pub fn case(attempt: &AttemptFacts) -> Option<AttemptEnd> {
        match attempt {
            AttemptFacts::Open(_) => None,
            AttemptFacts::ReleasedAtDrain(released) => Some(released.end.clone()),
            AttemptFacts::Ended(ended) => Some(ended.end.clone()),
        }
    }
}

#[cfg(feature = "t40_durable_body_drops_an_outcome_with_the_lint_allowed")]
#[allow(
    unused_must_use,
    reason = "the case allows the lint: the attribute of the body must deny it again"
)]
pub mod t40 {
    use crate::fixtures::*;
    use horsies::{
        DurableFunction, DurableFunctionSpec, Execution, RunStop, Task, WorkflowContext,
    };
    use std::time::Duration;
    /// `#[horsies::workflow]` puts `#[deny(unused_must_use)]` on the body `run`: a body that drops a step outcome as a
    /// statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[horsies::workflow]
    impl DurableFunction for Drops {
        const NAME: &'static str = "drops";
        const VERSION: u16 = 1;
        type Input = Order;
        type Output = Receipt;
        type Error = OrderError;
        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(60))
        }
        async fn run(ctx: WorkflowContext, input: Order) -> Result<Receipt, RunStop<OrderError>> {
            let account = input.account.clone();
            ctx.run_step(Charge::call(input)).await;
            Ok(Receipt { id: account })
        }
    }
}

#[cfg(feature = "t41_blocking_body_drops_an_outcome_with_the_lint_allowed")]
#[allow(
    unused_must_use,
    reason = "the case allows the lint: the attribute of the body must deny it again"
)]
pub mod t41 {
    use crate::fixtures::*;
    use horsies::{
        BlockingDurableFunction, BlockingDurableFunctionSpec, Execution, RunStop, Task, blocking,
    };
    use std::time::Duration;
    /// `#[horsies::workflow]` puts `#[deny(unused_must_use)]` on the body `run` of a blocking durable function: a body
    /// that drops a step outcome as a statement does not compile, also in a module that allows the lint
    /// (`unused_must_use` denied).
    pub struct Drops;
    #[horsies::workflow]
    impl BlockingDurableFunction for Drops {
        const NAME: &'static str = "drops_blocking";
        const VERSION: u16 = 1;
        type Input = Order;
        type Output = Receipt;
        type Error = OrderError;
        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, Duration::from_secs(60))
        }
        fn run(
            ctx: blocking::WorkflowContext,
            input: Order,
        ) -> Result<Receipt, RunStop<OrderError>> {
            let account = input.account.clone();
            ctx.run_step(Charge::call(input));
            Ok(Receipt { id: account })
        }
    }
}

#[cfg(feature = "t42_graph_builder_drops_a_result_with_the_lint_allowed")]
#[allow(
    unused_must_use,
    reason = "the case allows the lint: the attribute of the body must deny it again"
)]
pub mod t42 {
    use crate::fixtures::*;
    use horsies::{Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, Task};
    /// `#[horsies::workflow]` puts `#[deny(unused_must_use)]` on the body `build` of a graph: a builder that drops a
    /// `Result` as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[horsies::workflow]
    impl Graph for Drops {
        const NAME: &'static str = "drops_graph";
        const VERSION: u16 = 1;
        type Input = Vec<Order>;
        type Output = Receipt;
        fn spec() -> GraphSpec<Self> {
            let check = vec![Order {
                account: "a".to_string(),
                cents: 1,
            }];
            GraphSpec::new(Execution::Shared, horsies::RunDeadline::NoDeadline, check)
        }
        fn build(g: &mut GraphBuilder, input: Vec<Order>) -> GraphEnd<Receipt> {
            "5".parse::<u8>();
            let first = Order {
                account: input.len().to_string(),
                cents: 0,
            };
            let node = g.task("charge", Charge::call(first));
            g.end(&node, horsies::AllOf::new().completed(&node))
        }
    }
}

#[cfg(feature = "task_body_drops_an_outcome_with_the_lint_allowed")]
#[allow(unused_must_use, reason = "the case allows the lint: the attribute of the body must deny it again")]
pub mod task_body_drops_an_outcome {
    use crate::fixtures::*;
    use horsies::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
    use std::time::Duration;
    /// `#[horsies::task]` puts `#[deny(unused_must_use)]` on the body `run` of an async task: a body that drops a
    /// send outcome as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[horsies::task]
    impl Task for Drops {
        const NAME: &'static str = "drops_task";
        type Input = Order;
        type Output = Receipt;
        type Error = NoError;
        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, Duration::from_secs(30))
        }
        async fn run(attempt: Attempt, input: Order) -> Result<Receipt, AttemptStop<NoError>> {
            let account = input.account.clone();
            attempt.app().send(Charge::call(input)).await;
            Ok(Receipt { id: account })
        }
    }
}

#[cfg(feature = "blocking_task_body_drops_an_outcome_with_the_lint_allowed")]
#[allow(unused_must_use, reason = "the case allows the lint: the attribute of the body must deny it again")]
pub mod blocking_task_body_drops_an_outcome {
    use crate::fixtures::*;
    use horsies::{
        AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, Task, blocking,
    };
    use std::time::Duration;
    /// `#[horsies::task]` puts `#[deny(unused_must_use)]` on the body `run` of a blocking task: a body that drops a
    /// send outcome as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[horsies::task]
    impl BlockingTask for Drops {
        const NAME: &'static str = "drops_blocking_task";
        type Input = Order;
        type Output = Receipt;
        type Error = NoError;
        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
        }
        fn run(attempt: blocking::Attempt, input: Order) -> Result<Receipt, AttemptStop<NoError>> {
            let account = input.account.clone();
            attempt.app().send(Charge::call(input));
            Ok(Receipt { id: account })
        }
    }
}

#[cfg(feature = "task_without_attribute")]
pub mod task_without_attribute {
    use crate::fixtures::*;
    use horsies::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
    use std::time::Duration;
    /// A task impl without `#[horsies::task]` misses `TASK_ATTRIBUTE`: the required attribute fails the build
    /// (E0046).
    pub struct Unattributed;
    impl Task for Unattributed {
        const NAME: &'static str = "unattributed";
        type Input = Order;
        type Output = Receipt;
        type Error = NoError;
        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, Duration::from_secs(30))
        }
        async fn run(_attempt: Attempt, _input: Order) -> Result<Receipt, AttemptStop<NoError>> {
            Ok(Receipt { id: String::new() })
        }
    }
}

#[cfg(feature = "blocking_task_without_attribute")]
pub mod blocking_task_without_attribute {
    use crate::fixtures::*;
    use horsies::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, blocking};
    use std::time::Duration;
    /// A blocking task impl without `#[horsies::task]` misses `TASK_ATTRIBUTE`: the required attribute fails the build
    /// (E0046).
    pub struct Unattributed;
    impl BlockingTask for Unattributed {
        const NAME: &'static str = "unattributed_blocking";
        type Input = Order;
        type Output = Receipt;
        type Error = NoError;
        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
        }
        fn run(_attempt: blocking::Attempt, _input: Order) -> Result<Receipt, AttemptStop<NoError>> {
            Ok(Receipt { id: String::new() })
        }
    }
}

#[cfg(feature = "t43_database_step_call_as_send")]
pub mod t43 {
    use crate::fixtures::*;
    use horsies::{Client, DatabaseStepTask};
    /// A database step task is not a queued task, so `app.send` takes only a `TaskCall` (E0308).
    pub async fn case(app: &Client, order: Order) {
        let _ = app.send(Ledger::call(order)).await;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The v9 negative cases that still apply, reshaped to v10
// ---------------------------------------------------------------------------------------------------------------------

#[cfg(feature = "t34_question_mark_on_a_task_body_write")]
pub mod t34 {
    use crate::fixtures::*;
    use horsies::{Attempt, AttemptStop, NoError, Task};
    /// `?` on a write in a task body does not compile: the write gives a flat outcome enum, not a `Result`, so no
    /// conversion into `AttemptStop` can turn a lost reply into a retried failure (E0277: the `?` operator cannot be
    /// applied to `SendOutcome`).
    pub async fn case(attempt: &Attempt, order: Order) -> Result<(), AttemptStop<NoError>> {
        let _sent = attempt.app().send(Charge::call(order)).await?;
        Ok(())
    }
}

#[cfg(feature = "t35_task_body_returns_unkeyed_maybe")]
pub mod t35 {
    use crate::fixtures::*;
    use horsies::{Attempt, AttemptStop, NoError, SendOutcome, Task};
    /// A task body returns only a failure that its next attempt can safely repeat. The `MaybeSent` of a send with no
    /// key is not one (a repeat of the body would send twice): `AttemptStop` has no conversion from it (E0277).
    /// `controls::keyed_maybe_is_returnable` is the control: the Maybe of a keyed send converts.
    pub async fn case(attempt: &Attempt, order: Order) -> Result<(), AttemptStop<NoError>> {
        match attempt.app().send(Charge::call(order)).await {
            SendOutcome::Sent(_) => Ok(()),
            SendOutcome::NotSent(reason) => Err(reason.into()),
            SendOutcome::MaybeSent(maybe) => Err(maybe.into()),
        }
    }
}

#[cfg(feature = "t36_maybe_is_not_an_error")]
pub mod t36 {
    use crate::fixtures::*;
    use horsies::{MaybeSent, TaskRunRef};
    use std::error::Error;
    /// A write that may have happened is not an error: `MaybeSent` has no `std::error::Error`, so `anyhow` and
    /// `Box<dyn Error>` cannot take it (E0277).
    pub fn case(maybe: MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>) -> Box<dyn Error> {
        Box::new(maybe)
    }
}

#[cfg(feature = "v9_01_retry_code_of_another_task")]
pub mod v9_01 {
    use crate::fixtures::*;
    use horsies::Retry;
    use std::time::Duration;
    /// A retry policy names only codes of the task's own error enum (E0308).
    pub fn case() -> Retry<ChargeError> {
        Retry::fixed(2, Duration::from_secs(1)).on(OrderError::ORDER_REJECTED)
    }
}

#[cfg(feature = "v9_02_end_hook_input_mismatch")]
pub mod v9_02 {
    use crate::fixtures::*;
    use horsies::{DurableFunctionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook's input is the `RunEndHookInput` of that workflow (E0308).
    pub fn case(spec: DurableFunctionSpec<Fulfill>) -> DurableFunctionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            BatchEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "v9_03_run_limit_key_of_another_input")]
pub mod v9_03 {
    use crate::fixtures::*;
    use horsies::TaskSpec;
    /// The key function of a run limit takes the definition's own input (E0277).
    pub fn case(spec: TaskSpec<Notify>) -> TaskSpec<Notify> {
        spec.run_limit(LIMIT.per_key("account", account_of))
    }
}

#[cfg(feature = "v9_04_reply_to_signal_without_reply")]
pub mod v9_04 {
    use crate::fixtures::*;
    use horsies::{SignalReceived, WorkflowContext};
    use std::convert::Infallible;
    /// A signal with no reply (`Infallible`) takes no reply (E0277).
    pub async fn case(
        ctx: WorkflowContext,
        received: SignalReceived<Nudge, Infallible>,
        value: Infallible,
    ) {
        ctx.reply(&received, value).await;
    }
}

#[cfg(feature = "v9_05_wait_reply_of_signal_without_reply")]
pub mod v9_05 {
    use horsies::{Client, Signaled};
    use std::convert::Infallible;
    use std::time::Duration;
    /// No reply wait can name a signal with no reply (E0277).
    pub async fn case(app: &Client, signaled: Signaled<Infallible>) {
        let _ = app.wait_reply(&signaled, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "v9_06_graph_signal_with_reply")]
pub mod v9_06 {
    use crate::fixtures::*;
    use horsies::GraphSpec;
    /// A graph signal takes no reply (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.signal(APPROVAL)
    }
}

#[cfg(feature = "v9_07_end_request_as_graph_signal")]
pub mod v9_07 {
    use crate::fixtures::*;
    use horsies::{EndRequest, GraphSpec};
    /// The end request is not a signal: a graph cannot declare it (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.signal(EndRequest)
    }
}

#[cfg(feature = "v9_09_unkeyed_send_matched_with_key_conflict")]
pub mod v9_09 {
    use crate::fixtures::*;
    use horsies::{Client, KeyedSendOutcome, Task};
    /// A send with no key never answers `KeyConflict`: its outcome is `SendOutcome`, not `KeyedSendOutcome` (E0308).
    pub async fn case(app: &Client, nudge: Nudge) {
        if let KeyedSendOutcome::KeyConflict(_) = app.send(Notify::call(nudge)).await {}
    }
}

#[cfg(feature = "v9_10_send_of_another_input")]
pub mod v9_10 {
    use crate::fixtures::*;
    use horsies::{Task, TaskCall};
    /// A call takes the task's own input type (E0308).
    pub fn case() -> TaskCall<Order, Receipt, ChargeError> {
        Charge::call(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "v9_11_published_value_of_another_type")]
pub mod v9_11 {
    use crate::fixtures::*;
    use horsies::Attempt;
    /// A published value takes its declared type (E0308).
    pub async fn case(attempt: Attempt) {
        attempt.publish(PROGRESS, "half".to_string()).await;
    }
}

#[cfg(feature = "v9_12_reply_of_another_type")]
pub mod v9_12 {
    use crate::fixtures::*;
    use horsies::{SignalReceived, WorkflowContext};
    /// A reply has the signal's reply type (E0308).
    pub async fn case(ctx: WorkflowContext, received: SignalReceived<Approval, Ack>) {
        ctx.reply(
            &received,
            Nudge {
                text: "x".to_string(),
            },
        )
        .await;
    }
}

#[cfg(feature = "v9_13_sealed_reason")]
pub mod v9_13 {
    use horsies::{ReasonSubject, RunNotFound};
    /// Only horsies makes a reason (E0639).
    pub fn case(subject: ReasonSubject) -> RunNotFound {
        RunNotFound {
            subject,
            detail: String::new(),
        }
    }
}

#[cfg(feature = "v9_14_sealed_end_run_cancelled")]
pub mod v9_14 {
    use horsies::EndRunCancelled;
    /// Only a received end request makes the cancelled end (E0451).
    pub fn case(requested_at: horsies::Timestamp) -> EndRunCancelled {
        EndRunCancelled { requested_at }
    }
}

#[cfg(feature = "v9_15_sealed_id")]
pub mod v9_15 {
    use horsies::TaskRunId;
    /// An id comes from an answer or from `parse` (E0451).
    pub fn case(text: String) -> TaskRunId {
        TaskRunId { text }
    }
}

#[cfg(feature = "v9_16_wait_first_of_nine_members")]
pub mod v9_16 {
    use crate::fixtures::*;
    use horsies::WorkflowContext;
    use std::time::Duration;
    /// `wait_first` takes at most 8 members (E0277).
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

#[cfg(feature = "v9_17_task_call_as_wait_member")]
pub mod v9_17 {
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

#[cfg(feature = "v9_18_task_wait_match_forgets_not_read")]
pub mod v9_18 {
    use crate::fixtures::*;
    use horsies::{TaskRunEndReason, WaitError};
    /// A match on a wait names every failed fact (E0004).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        match error {
            WaitError::Failed(_) => {}
            WaitError::NotCompleted(_) => {}
        }
    }
}

#[cfg(feature = "v9_20_task_cancel_with_running_steps")]
pub mod v9_20 {
    use crate::fixtures::*;
    use horsies::{Client, RunningSteps, TaskRunRef};
    /// A task run cancel takes a `CancelScope`; `RunningSteps` is for a workflow run (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.cancel(&run, RunningSteps::StopRunningSteps, "x").await;
    }
}

#[cfg(feature = "v9_21_request_end_of_task_run")]
pub mod v9_21 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    use std::time::Duration;
    /// Only a durable-function run takes an end request (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.request_end(&run, Duration::from_secs(1), "x").await;
    }
}

#[cfg(feature = "v9_22_error_code_repeated")]
pub mod v9_22 {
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

#[cfg(feature = "v9_23_error_code_text_invalid")]
pub mod v9_23 {
    use horsies::HorsiesError;
    /// A code is A-Z first, then A-Z, 0-9 or _ (derive error).
    #[derive(HorsiesError)]
    pub enum LowerCase {
        #[horsies(code = "card_declined")]
        Declined,
    }
}

#[cfg(feature = "v9_24_error_code_missing")]
pub mod v9_24 {
    use horsies::HorsiesError;
    /// Every variant names its code (derive error).
    #[derive(HorsiesError)]
    pub enum NoCode {
        Declined,
    }
}

#[cfg(feature = "v9_25_graph_end_hook_with_declared_error")]
pub mod v9_25 {
    use crate::fixtures::*;
    use horsies::{EndHook, GraphSpec, Task};
    use std::time::Duration;
    /// A graph declares no error: its end hook input is `GraphRunEndHookInput` (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.end_hook(EndHook::task(
            FulfillEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "v9_26_once_without_keep")]
pub mod v9_26 {
    use horsies::Once;
    /// A key declares its keep length (E0061).
    pub fn case() -> Once {
        Once::keep("k")
    }
}

#[cfg(feature = "v9_27_run_limit_without_when_full")]
pub mod v9_27 {
    use horsies::RunLimit;
    /// A run limit declares `WhenFull::Wait` or `WhenFull::Refuse` (E0061).
    pub const CASE: RunLimit = RunLimit::new("x", 1);
}

#[cfg(feature = "v9_28_call_not_committed_as_failure")]
pub mod v9_28 {
    use crate::fixtures::*;
    use horsies::CallAnswerReadReason;
    /// "Not committed" is an answer of `call_answer` (`CallAnswer::CallNotCommitted`), not a reason of its read (E0599).
    pub fn case(reason: CallAnswerReadReason) {
        if let CallAnswerReadReason::CallNotCommitted = reason {}
    }
}

#[cfg(feature = "v9_29_not_published_as_failure")]
pub mod v9_29 {
    use horsies::ValueReadReason;
    /// "Not published yet" is an answer (`PublishedAnswer::NotPublishedYet`), not a reason (E0599).
    pub fn case(reason: ValueReadReason) {
        if let ValueReadReason::NotPublishedYet = reason {}
    }
}

#[cfg(feature = "v9_30_end_join_on_task_wait")]
pub mod v9_30 {
    use crate::fixtures::*;
    use horsies::{TaskRunEndReason, WaitError};
    /// Only a graph run ends `EndJoinNotMet`: the reasons of a task run end have none (E0599).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        if let WaitError::NotCompleted(failure) = error {
            if let TaskRunEndReason::EndJoinNotMet(_) = failure.reason {}
        }
    }
}

#[cfg(feature = "v9_31_task_spec_without_timeout")]
pub mod v9_31 {
    use crate::fixtures::*;
    use horsies::{Execution, TaskSpec};
    /// A task declares its timeout (E0061).
    pub fn case() -> TaskSpec<Notify> {
        TaskSpec::new(Execution::Shared)
    }
}

#[cfg(feature = "v9_32_defect_in_reason_set")]
pub mod v9_32 {
    use horsies::SendReason;
    /// A programmer defect is a panic, never a reason (E0599).
    pub fn case(reason: SendReason) {
        if let SendReason::AppCallInsideWorkerChildProcess(_) = reason {}
    }
}

#[cfg(feature = "v9_33_signal_payload_of_another_signal")]
pub mod v9_33 {
    use crate::fixtures::*;
    use horsies::SignalCall;
    /// A signal takes its own payload type (E0308).
    pub fn case() -> SignalCall<Approval, Ack> {
        APPROVAL.with(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "v9_34_own_wait_member")]
pub mod v9_34 {
    use horsies::AnyWaitMember;
    /// The wait members are sealed: a program cannot add one (E0277).
    pub struct Mine;
    impl AnyWaitMember for Mine {
        type Answer = ();
    }
}

#[cfg(feature = "v9_35_workflow_registered_as_task")]
pub mod v9_35 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// The registry takes each definition by its kind (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Fulfill>()
    }
}

#[cfg(feature = "v9_36_repeat_of_an_answer")]
pub mod v9_36 {
    use crate::fixtures::*;
    use horsies::{Client, Sent, TaskRunRef};
    /// Only a lost write is repaired by `repeat` (E0277).
    pub async fn case(app: &Client, sent: Sent<TaskRunRef<Order, Receipt, ChargeError>>) {
        let _ = app.repeat(sent).await;
    }
}

#[cfg(feature = "v9_39_blocking_body_as_async")]
pub mod v9_39 {
    use crate::fixtures::*;
    use horsies::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, blocking};
    use std::time::Duration;
    /// A blocking task body is a plain `fn` (E0053).
    pub struct Wrong;
    #[horsies::task]
    impl BlockingTask for Wrong {
        const NAME: &'static str = "wrong";
        type Input = Order;
        type Output = Receipt;
        type Error = ChargeError;
        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1))
        }
        async fn run(
            _attempt: blocking::Attempt,
            _input: Order,
        ) -> Result<Receipt, AttemptStop<ChargeError>> {
            Err(ChargeError::GatewayTimeout.into())
        }
    }
}

#[cfg(feature = "v9_40_database_step_call_as_step")]
pub mod v9_40 {
    use crate::fixtures::*;
    use horsies::{DatabaseStepTask, WorkflowContext};
    /// A database step task runs only as a database step (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_step(Ledger::call(order)).await;
    }
}

#[cfg(feature = "v9_41_task_call_as_database_step")]
pub mod v9_41 {
    use crate::fixtures::*;
    use horsies::{Task, WorkflowContext};
    /// A database step runs only a database step task (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_database_step(Charge::call(order)).await;
    }
}

#[cfg(feature = "v9_42_step_end_hook_input_mismatch")]
pub mod v9_42 {
    use crate::fixtures::*;
    use horsies::{EndHook, Task, WorkflowContext};
    use std::time::Duration;
    /// A step end hook's input is the `StepEndHookInput` of that step (E0271).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let hook = EndHook::task(FulfillEnded::definition(), Some(Duration::from_secs(60)));
        let _ = ctx
            .run_step_with_end_hooks(Charge::call(order), [hook])
            .await;
    }
}

#[cfg(feature = "v9_43_graph_signal_wait_with_reply")]
pub mod v9_43 {
    use crate::fixtures::*;
    use horsies::GraphBuilder;
    use std::time::Duration;
    /// A graph signal wait takes only a signal with no reply (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("approval", APPROVAL.arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "v9_44_graph_signal_wait_of_end_request")]
pub mod v9_44 {
    use horsies::{EndRequest, GraphBuilder};
    use std::time::Duration;
    /// The end request is not a graph signal wait (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("end", EndRequest::arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "v9_45_wait_all_of_an_arrival")]
pub mod v9_45 {
    use crate::fixtures::*;
    use horsies::WorkflowContext;
    /// `wait_all` takes only pending steps and children (E0277).
    pub async fn case(ctx: WorkflowContext) {
        let _ = ctx.wait_all((APPROVAL.arrival(),)).await;
    }
}

#[cfg(feature = "v9_46_wait_all_of_nine")]
pub mod v9_46 {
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

#[cfg(feature = "v9_47_pause_of_task_run")]
pub mod v9_47 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    /// Only a workflow run is paused (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.pause(&run, "x").await;
    }
}

#[cfg(feature = "v9_48_unblock_with_text")]
pub mod v9_48 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef};
    /// An unblock names a quarantine by its id, not by text (E0308).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.unblock(&run, "q-1", "x").await;
    }
}

#[cfg(feature = "v9_49_command_match_forgets_command_reason")]
pub mod v9_49 {
    use horsies::WorkflowCommandReason as N;
    /// A match on a command's reasons names its own reason `CommandNotAllowedInState` (E0004).
    pub fn case(reason: N) -> &'static str {
        match reason {
            N::RunAlreadyEnded(_) => "ended",
            N::RunNotFound(_) | N::RunDroppedByRetention(_) | N::RunNotFoundMayStillCommit(_) => {
                "gone"
            }
            N::RunOfAnotherDefinition(_) | N::InvalidCall(_) => "call",
            N::DeployError(_) | N::TransientError(_) => "later",
        }
    }
}

#[cfg(feature = "v9_50_recorded_command_lost_reply")]
pub mod v9_50 {
    use horsies::RecordedWorkflowCommandReason;
    /// A recorded command has no lost reply: a replay gives the recorded answer (E0599).
    pub fn case(reason: RecordedWorkflowCommandReason) {
        if let RecordedWorkflowCommandReason::LostReply(_) = reason {}
    }
}

#[cfg(feature = "v9_51_client_command_on_own_run")]
pub mod v9_51 {
    use horsies::WorkflowCommandReason;
    /// A command of the client is never on its own run (E0599).
    pub fn case(reason: WorkflowCommandReason) {
        if let WorkflowCommandReason::CommandOnOwnRun(_) = reason {}
    }
}

#[cfg(feature = "v9_52_graph_child_node_reasons")]
pub mod v9_52 {
    use crate::fixtures::*;
    use horsies::{Graph, GraphBuilder, NoError, WorkNode};
    /// A graph child node can end `EndJoinNotMet`: its node reasons are `GraphNodeEndReason`, not the default
    /// `NodeEndReason` (E0308).
    pub fn case(g: &mut GraphBuilder, orders: Vec<Order>) -> WorkNode<Receipt, NoError> {
        g.child("child", Batch::call(orders))
    }
}

#[cfg(feature = "v9_53_node_outcome_end_join")]
pub mod v9_53 {
    use horsies::NodeEndReason;
    /// A task node never ends `EndJoinNotMet` (E0599).
    pub fn case(reason: NodeEndReason) {
        if let NodeEndReason::EndJoinNotMet(_) = reason {}
    }
}

#[cfg(feature = "v9_54_publish_as_of_another_type")]
pub mod v9_54 {
    use crate::fixtures::*;
    use horsies::{GraphBuilder, Task};
    /// A node publishes its value under a published value of its value type (E0308).
    pub fn case(g: &mut GraphBuilder, order: Order) {
        let node = g.task("charge", Charge::call(order));
        g.publish_as(&node, PROGRESS);
    }
}

#[cfg(feature = "v9_55_change_of_state_of_task_run")]
pub mod v9_55 {
    use crate::fixtures::*;
    use horsies::{ChangeOf, TaskRunRef};
    /// `ChangeOf::state` takes only a workflow run: a task run has no state wait (E0277).
    pub fn case(run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = ChangeOf::state(&run);
    }
}

#[cfg(feature = "v9_56_change_of_reply_without_reply")]
pub mod v9_56 {
    use horsies::{ChangeOf, Signaled};
    use std::convert::Infallible;
    /// No reply wait can name a signal with no reply (E0277).
    pub fn case(signaled: Signaled<Infallible>) {
        let _ = ChangeOf::reply(&signaled);
    }
}

#[cfg(feature = "v9_57_key_read_of_another_kind")]
pub mod v9_57 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef, RunForKeyAnswer, RunForKeyReason, Task};
    /// A key read answers a ref of its definition's run kind (E0308).
    pub async fn case(
        app: &Client,
    ) -> Result<RunForKeyAnswer<DurableRunRef<Order, Receipt, OrderError>>, RunForKeyReason> {
        app.run_for_key(Charge::definition(), "k").await
    }
}

#[cfg(feature = "v9_58_step_read_of_another_type")]
pub mod v9_58 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef, NodeOutcome, StepState, Task};
    /// A step read is typed by the definition that it names (E0308).
    pub async fn case(
        app: &Client,
        run: DurableRunRef<Order, Receipt, OrderError>,
    ) -> Option<StepState<NodeOutcome<String, ChargeError>>> {
        app.step(&run, 1, Charge::definition()).await.ok()
    }
}

#[cfg(feature = "v9_58b_caller_state_wait_of_task_run")]
pub mod v9_58b {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunRef};
    use std::time::Duration;
    /// `wait_change` takes only a workflow run: a task run has no state wait (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.wait_change(&run, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "v9_59_transaction_start_is_held")]
pub mod v9_59 {
    use crate::fixtures::*;
    use horsies::{Client, DurableFunction, DurableRunRef, Started};
    /// A start in a caller transaction is held (horsies applies it after the commit), never written inline: it
    /// answers `StartHeld`, not `Started` (E0308).
    pub async fn case(
        app: &Client,
        connection: &mut TestConnection,
        order: Order,
    ) -> Option<Started<DurableRunRef<Order, Receipt, OrderError>>> {
        let mut tx = app.transaction(connection);
        tx.start(Fulfill::call(order)).await.ok()
    }
}

#[cfg(feature = "v9_60_by_id_value_decoded")]
pub mod v9_60 {
    use crate::fixtures::*;
    use horsies::{Client, TaskRunId, TaskRunRef, TaskRunStateCode, WaitAnswer};
    use std::time::Duration;
    /// A ref by id leaves values encoded (E0308).
    pub async fn case(
        app: &Client,
        id: TaskRunId,
    ) -> Option<WaitAnswer<Receipt, TaskRunStateCode>> {
        app.wait(&TaskRunRef::of_id(id), Duration::from_secs(1))
            .await
            .ok()
    }
}

#[cfg(feature = "v9_61_schedule_target_database_step")]
pub mod v9_61 {
    use crate::fixtures::*;
    use chrono_tz::Tz;
    use horsies::{DatabaseStepTask, Schedule, SchedulePattern};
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

#[cfg(feature = "v9_62_batch_of_two_definitions")]
pub mod v9_62 {
    use crate::fixtures::*;
    use horsies::{Client, Task};
    /// A batch holds calls of one definition (E0308).
    pub async fn case(app: &Client, order: Order) {
        let _ = app
            .send_batch(vec![
                Charge::call(order),
                Notify::call(Nudge {
                    text: "x".to_string(),
                }),
            ])
            .await;
    }
}

#[cfg(feature = "v9_63_own_run_ref")]
pub mod v9_63 {
    use horsies::RunRef;
    /// The run refs are sealed: a program cannot add a target kind (E0277).
    #[derive(Debug, Clone)]
    pub struct Mine;
    impl RunRef for Mine {
        type Id = String;
        type Input = ();
        type Output = ();
        type Error = ();
        type EndReason = ();
        type ChildEndReason = ();
        type NodeEndReason = ();
        type StateCode = ();
        type State = ();
        type CancelHow = ();
        type CancelReason = horsies::TaskCancelReason;
        type NoWaitCancelReason = horsies::NoWaitTaskCancelReason;
        type RecordedCancelReason = horsies::RecordedTaskCancelReason;
        type RerunReason = horsies::TaskRerunReason;
        type KeyedRerunReason = horsies::KeyedTaskRerunReason;
        type RepeatRerunReason = horsies::RepeatTaskRerunReason;
        type TransactionRerunReason = horsies::TransactionTaskRerunReason;
        type ChangeOfEndReason = horsies::ChangeOfTaskEndReason;
        type StepOutcome = ();
        fn id(&self) -> &String {
            unimplemented!("negative case")
        }
    }
}

#[cfg(feature = "v9_64_time_bound_of_a_number")]
pub mod v9_64 {
    use horsies::WorkflowContext;
    /// A wait bound is a `Duration` or a `Timestamp`, not a number (E0277).
    pub async fn case(ctx: WorkflowContext) {
        ctx.sleep(60_u64).await;
    }
}

#[cfg(feature = "v9_65_repaired_answer_of_another_call")]
pub mod v9_65 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef, MaybeSent, StartOutcome, TaskRunRef};
    /// A repair answers with the names of the lost call: a repeat of a send answers `SendOutcome`, not `StartOutcome`
    /// (E0308).
    pub async fn case(
        app: &Client,
        lost: MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>,
    ) -> StartOutcome<DurableRunRef<Order, Receipt, OrderError>> {
        app.repeat(lost).await
    }
}

#[cfg(feature = "v9_66_output_of_workflow_run")]
pub mod v9_66 {
    use crate::fixtures::*;
    use horsies::{Client, DurableRunRef};
    use std::time::Duration;
    /// Live output belongs to a task run (E0308).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.wait_output(&run, None, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "v9_67_steps_of_task_run")]
pub mod v9_67 {
    use crate::fixtures::*;
    use horsies::{Client, PageRequest, TaskRunRef};
    /// Steps belong to a workflow run (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.steps(&run, PageRequest::first(10)).await;
    }
}

#[cfg(feature = "v9_68_untyped_lost_call_as_typed")]
pub mod v9_68 {
    use crate::fixtures::*;
    use horsies::{InvalidCall, MaybeSent, TaskRunRef};
    /// An untyped stored lost call leaves its values encoded (E0308).
    pub fn case(
        text: &str,
    ) -> Result<MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>, InvalidCall> {
        horsies::parse_lost_call(text)
    }
}

#[cfg(feature = "v9_69_end_run_cancelled_without_request")]
pub mod v9_69 {
    use horsies::{RunStop, TimeReached};
    /// Only a received end request ends the run cancelled (E0599).
    pub fn case(reached: TimeReached) -> RunStop<()> {
        reached.end_run_cancelled()
    }
}

#[cfg(feature = "v9_70_blocking_task_registered_as_async")]
pub mod v9_70 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// A blocking task registers as a blocking task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Resize>()
    }
}

#[cfg(feature = "v9_72_run_end_hook_of_step_hook_input")]
pub mod v9_72 {
    use crate::fixtures::*;
    use horsies::{DurableFunctionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook does not take a step end hook's input (E0308).
    pub fn case(spec: DurableFunctionSpec<Fulfill>) -> DurableFunctionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            ChargeStepEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "v9_73_run_summary_position")]
pub mod v9_73 {
    use horsies::TaskRunSummary;
    /// A run list gives one feed position per page; a row has none (E0609).
    pub fn case(row: TaskRunSummary) {
        let _ = row.position;
    }
}

#[cfg(feature = "v9_74_history_row_position")]
pub mod v9_74 {
    use horsies::{HistoryRow, Page};
    /// A history row has no feed position: only the feed gives positions (E0609).
    pub fn case(page: Page<HistoryRow>) {
        for row in page.items {
            let _ = row.position;
        }
    }
}

#[cfg(feature = "v9_75_fire_refused_other_code")]
pub mod v9_75 {
    use horsies::FireRefusalCode;
    /// A refused fire has one of five causes only (E0599).
    pub fn case() -> FireRefusalCode {
        FireRefusalCode::KeyConflict
    }
}

#[cfg(feature = "v9_76_blocking_database_step_registered_as_async")]
pub mod v9_76 {
    use crate::fixtures::*;
    use horsies::Definitions;
    /// A blocking database step task registers as a blocking database step task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().database_step_task::<BlockingLedger>()
    }
}

#[cfg(feature = "v9_77_feed_declared_error_has_no_data")]
pub mod v9_77 {
    use horsies::TaskRunEndCause;
    /// A declared error in a feed or history event has its code only, never its data (E0609).
    pub fn case(cause: TaskRunEndCause) -> Option<String> {
        match cause {
            TaskRunEndCause::DeclaredError(declared) => Some(declared.data.text),
            _ => None,
        }
    }
}

#[cfg(feature = "v9_78_quarantined_event_has_no_detail")]
pub mod v9_78 {
    use horsies::WorkflowRunEvent;
    /// A quarantined event has no `detail`: read the run's `Quarantine` for it (E0026).
    pub fn case(event: WorkflowRunEvent) -> Option<String> {
        match event {
            WorkflowRunEvent::Quarantined { detail, .. } => Some(detail),
            _ => None,
        }
    }
}

#[cfg(feature = "v9_79_workflow_end_cause_misses_built_in")]
pub mod v9_79 {
    use horsies::WorkflowRunEndCause;
    /// A match on a workflow run end cause names `BuiltIn` too (E0004).
    pub fn case(cause: WorkflowRunEndCause) -> &'static str {
        match cause {
            WorkflowRunEndCause::Failure(_) => "failure",
            WorkflowRunEndCause::Cancel(_) => "cancel",
            WorkflowRunEndCause::Deadline(_) => "deadline",
            WorkflowRunEndCause::DeclaredError(_) => "declared",
        }
    }
}

#[cfg(feature = "v9_80_run_limit_key_code_is_not_deploy_code")]
pub mod v9_80 {
    use horsies::DeployCode;
    /// A run limit key refusal is an `InvalidCall` code, never a `DeployCode` (E0599).
    pub fn case() -> DeployCode {
        DeployCode::RunLimitHasNoKeyField
    }
}

#[cfg(feature = "v9_81_state_change_cause_misses_quarantine_lift")]
pub mod v9_81 {
    use horsies::StateChangeCause as C;
    /// A match on a state change cause names the two quarantine-lift causes too (E0004).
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

#[cfg(feature = "v9_82_transaction_call_reason_misses_deploy")]
pub mod v9_82 {
    use horsies::TransactionSendReason as N;
    /// A match on the reasons of a call in a caller transaction names `DeployError` too (E0004). (v9 named
    /// `TransientError`; v10 has none there: a fault of the caller connection is `CallerTransactionFailed`.)
    pub fn case(reason: N) -> &'static str {
        match reason {
            N::CallerTransactionFailed(_) => "failed",
            N::InvalidCall(_) => "invalid",
        }
    }
}

#[cfg(feature = "v9_83_settings_unreadable_is_not_an_invalid_call_code")]
pub mod v9_83 {
    use horsies::InvalidCallCode;
    /// An unreadable connection setting is a `DeployCode`, never an `InvalidCallCode` (E0599).
    pub fn case() -> InvalidCallCode {
        InvalidCallCode::DatabaseConnectionSettingsUnreadable
    }
}

#[cfg(feature = "v9_84_signal_or_start_reason_misses_key_kept_forever")]
pub mod v9_84 {
    use horsies::SignalOrStartReason as N;
    /// A match on the reasons of `signal_or_start` names `KeyRunEndedKeyKeptForever` too (E0004).
    pub fn case(reason: N) -> &'static str {
        match reason {
            N::KeyRunEnding(_) => "ending",
            N::KeyRunEndedInsideWindow(_) => "window",
            N::RunLimitFull(_) => "limit",
            N::SignalBufferFull(_) => "buffer",
            N::SignalDedupKeyConflict(_) => "dedup",
            N::InvalidCall(_) => "invalid",
            N::DeployError(_) => "deploy",
            N::TransientError(_) => "transient",
        }
    }
}

#[cfg(feature = "v9_85_key_kept_forever_has_no_window_end")]
pub mod v9_85 {
    use horsies::KeyRunEndedKeyKeptForever as K;
    /// A key kept forever has no window end (E0609).
    pub fn case(kept: &K) -> horsies::Timestamp {
        kept.window_ends_at
    }
}

#[cfg(feature = "v9_86_step_end_hooks_never_answers_value_erased")]
pub mod v9_86 {
    use horsies::DurableStepEndHooksReadReason;
    /// `step_end_hooks` reads no value, so its reasons have no `ValueErased` (E0599).
    pub fn case(reason: DurableStepEndHooksReadReason) {
        if let DurableStepEndHooksReadReason::ValueErased(_) = reason {}
    }
}

#[cfg(feature = "v9_87_state_wait_never_answers_token_of_another_run")]
pub mod v9_87 {
    use horsies::StateWaitReason;
    /// `wait_change` with no token never answers `TokenOfAnotherRun` (E0599).
    pub fn case(reason: StateWaitReason) {
        if let StateWaitReason::TokenOfAnotherRun(_) = reason {}
    }
}

#[cfg(feature = "v9_88_inline_step_call_has_no_deadline")]
pub mod v9_88 {
    use crate::fixtures::*;
    use horsies::{Deadline, Task};
    use std::time::Duration;
    /// An inline step call has no `deadline` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::inline_call(order)
            .deadline(Deadline::first_attempt_start_by(Duration::from_secs(60)));
    }
}

#[cfg(feature = "v9_89_inline_step_call_has_no_priority")]
pub mod v9_89 {
    use crate::fixtures::*;
    use horsies::Task;
    /// An inline step call has no `priority` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::inline_call(order).priority(1);
    }
}

#[cfg(feature = "v9_90_database_step_has_no_connection_type")]
pub mod v9_90 {
    use crate::fixtures::*;
    use horsies::{CallerTransaction, DatabaseStepSpec, DatabaseStepTask, NoError};
    use std::time::Duration;
    pub struct Chosen;
    /// A database step task has no associated `Connection` type: its body gets `StepConnection` (E0437).
    impl DatabaseStepTask for Chosen {
        const NAME: &'static str = "chosen";
        type Input = Order;
        type Output = u64;
        type Error = NoError;
        type Connection = TestConnection;
        fn spec() -> DatabaseStepSpec<Self> {
            DatabaseStepSpec::new(Duration::from_secs(5))
        }
        async fn run(_tx: &mut CallerTransaction<'_>, _input: Order) -> Result<u64, NoError> {
            Ok(1)
        }
    }
}

#[cfg(feature = "v9_91_keyed_item_in_unkeyed_transaction_batch")]
pub mod v9_91 {
    use crate::fixtures::*;
    use horsies::{CallerTransaction, Once, Task};
    use std::time::Duration;
    /// A keyed item cannot go into `send_batch`: its items are calls, and `send_batch_keyed` takes call and key
    /// (E0308).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) {
        let _ = tx
            .send_batch(vec![(Charge::call(order), Once::keep("k", Duration::ZERO))])
            .await;
    }
}

#[cfg(feature = "v9_08_request_end_match_forgets_a_reason")]
pub mod v9_08 {
    use horsies::RequestEndReason;
    /// `request_end` refuses with the closed `RequestEndReason`: a match that names one reason leaves the others
    /// unhandled (E0004).
    pub fn case(reason: RequestEndReason) {
        match reason {
            RequestEndReason::CommandNotAllowedInState(_) => {}
        }
    }
}

#[cfg(feature = "v9_19_held_send_read_as_the_sent_answer")]
pub mod v9_19 {
    use crate::fixtures::*;
    use horsies::{DeferredSend, SendHeld, Sent, TaskRunRef};
    /// A send held in an outbox transaction is not a `Sent`: its answer is read with `call_answer` after the apply
    /// (E0308).
    pub fn case(
        held: SendHeld<
            TaskRunRef<Order, Receipt, ChargeError>,
            DeferredSend<TaskRunRef<Order, Receipt, ChargeError>>,
        >,
    ) -> Sent<TaskRunRef<Order, Receipt, ChargeError>> {
        held
    }
}
