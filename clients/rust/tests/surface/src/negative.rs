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
    use perennial::{Client, KeyedSendOutcome, Once, Task};
    use std::time::Duration;
    /// A `match` after `send_keyed` that leaves out the answer `KeyConflict` fails (E0004).
    pub async fn case(app: &Client, order: Order) -> u16 {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_) | KeyedSendOutcome::AlreadySent(_) => 202,
            KeyedSendOutcome::NotSent(_reason) => 503,
            KeyedSendOutcome::MaybeKeyedSent(_maybe) => 202,
        }
    }
}

#[cfg(feature = "t02_or_pattern_answer_and_failure")]
pub mod t02 {
    use crate::fixtures::*;
    use perennial::{Client, KeyedSendOutcome, Once, Task};
    use std::time::Duration;
    /// One arm cannot bind the answer `KeyConflict` and the failure `NotSent`: two types, no shared base (E0308).
    pub async fn case(app: &Client, order: Order) -> String {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_) | KeyedSendOutcome::AlreadySent(_) => "sent".to_string(),
            KeyedSendOutcome::KeyConflict(either) | KeyedSendOutcome::NotSent(either) => {
                format!("{either:?}")
            }
            KeyedSendOutcome::MaybeKeyedSent(_maybe) => "not confirmed yet".to_string(),
        }
    }
}

#[cfg(feature = "t03_err_enum_is_not_a_reason")]
pub mod t03 {
    use crate::fixtures::*;
    use perennial::{Client, KeyedSendOutcome, Once, Reason, Task};
    use std::time::Duration;
    fn status_for(reason: &impl Reason) -> String {
        format!("{}: {}", reason.code(), reason.retry())
    }
    /// The outcome enum of a write is not a `Reason`, so a general arm cannot answer "maybe" as "not" (E0277).
    pub async fn case(app: &Client, order: Order) -> String {
        let key = Once::keep(format!("charge-{}", order.account), Duration::from_secs(60));
        match app.send_keyed(Charge::call(order), key).await {
            KeyedSendOutcome::Sent(_)
            | KeyedSendOutcome::AlreadySent(_)
            | KeyedSendOutcome::KeyConflict(_) => "answered".to_string(),
            other => status_for(&other),
        }
    }
}

#[cfg(feature = "t04_dropped_send")]
pub mod t04 {
    use crate::fixtures::*;
    use perennial::{Client, Task};
    /// A bare `app.send(..).await;` drops a `#[must_use]` outcome enum (`unused_must_use` denied).
    pub async fn case(app: &Client, nudge: Nudge) -> u16 {
        app.send(Notify::call(nudge)).await;
        202
    }
}

#[cfg(feature = "t05_dropped_step")]
pub mod t05 {
    use crate::fixtures::*;
    use perennial::{Task, WorkflowContext};
    /// A bare `ctx.run_step(..).await;` drops a step outcome: the refund case of the held-out dispute program
    /// (`unused_must_use` denied).
    pub async fn case(ctx: &WorkflowContext, order: Order) -> &'static str {
        ctx.run_step(Charge::step_call(order)).await;
        "REFUND_BUYER"
    }
}

#[cfg(feature = "t06_question_mark_on_declared_error")]
pub mod t06 {
    use crate::fixtures::*;
    use perennial::{RunStop, Task, WorkflowContext};
    /// `?` on a step with a declared error compiles only in a body that declares the same error type: the author maps
    /// another one, so a declared error that a task adds later fails the build on that line (E0277).
    pub async fn case(ctx: &WorkflowContext, order: Order) -> Result<Receipt, RunStop<OrderError>> {
        let receipt = ctx.run_step(Charge::step_call(order)).await?;
        Ok(receipt)
    }
}

#[cfg(feature = "t07_request_end_on_graph_run")]
pub mod t07 {
    use crate::fixtures::*;
    use perennial::{Client, Graph, WorkflowRunId};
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
    use perennial::{Client, Once, Task};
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
    use perennial::{Client, Reason, SendOutcome, Task, sets::SendReason};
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
    use perennial::{Client, Task};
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
    use perennial::{Task, WorkflowContext};
    /// A bound outcome that the code never reads fails the build (`unused_variables` denied by the program
    /// template).
    pub async fn case(ctx: &WorkflowContext, order: Order) {
        let refunded = ctx.run_step(Charge::step_call(order)).await;
    }
}

#[cfg(feature = "t12_unkeyed_send_has_no_key_conflict")]
pub mod t12 {
    use perennial::SendOutcome;
    /// A send with no key has no `KeyConflict` outcome: `SendOutcome` has no such variant (E0599).
    pub fn case<R>(outcome: SendOutcome<R>) {
        if let SendOutcome::KeyConflict(_) = outcome {}
    }
}

#[cfg(feature = "t13_test_runtime_outside_its_scope")]
pub mod t13 {
    use crate::fixtures::*;
    use perennial::{Definitions, TestRuntime, TestSettings};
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
    use perennial::{DurableFunction, DurableFunctionSpec, Execution, RunStop, WorkflowContext};
    use std::time::Duration;
    /// A durable function impl without `#[perennial::workflow]` misses `BODY_FACTS`, so its body is never unscanned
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
    use perennial::Once;
    use std::time::Duration;
    /// A bare length is never a public argument whose meaning the name does not state: `Once::new(key, length)` is
    /// gone; `Once::keep(key, length)` names it (E0599).
    pub fn case() -> Once {
        Once::new("k", Duration::from_secs(60))
    }
}

#[cfg(feature = "t16_start_by_with_a_bare_length")]
pub mod t16 {
    use crate::fixtures::*;
    use perennial::Task;
    use std::time::Duration;
    /// `start_by` takes `StartBy::FirstAttempt(..)` or `StartBy::EveryAttempt(..)`, not a bare length (E0308).
    pub fn case(order: Order) {
        let _ = Charge::call(order).start_by(Duration::from_secs(60));
    }
}

#[cfg(feature = "t17_wait_answer_still_open_in_err")]
pub mod t17 {
    use crate::fixtures::*;
    use perennial::{WaitError, sets::TaskRunEndReason};
    /// `StillOpen` is an answer of `wait`, on the `Ok` side: `WaitError` has no `StillOpen` (E0599).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        if let WaitError::StillOpen(_) = error {}
    }
}

#[cfg(feature = "t18_publish_has_no_outcome")]
pub mod t18 {
    use crate::fixtures::*;
    use perennial::WorkflowContext;
    /// `publish` gives no outcome (Perennial records a failure there, and the run goes on): there is nothing to match
    /// (E0308).
    pub async fn case(ctx: &WorkflowContext) {
        match ctx.publish(STAGE, "charging".to_string()).await {
            Ok(()) => {}
            Err(_) => {}
        }
    }
}

#[cfg(feature = "t20_node_id_on_durable_function_run")]
pub mod t20 {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef, Task};
    /// A step read takes the address of its form: a step number on a durable-function run, never a node id
    /// (E0277).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.step(&run, "charge", Charge::definition()).await;
    }
}

#[cfg(feature = "t21_repeat_of_a_held_keyed_maybe")]
pub mod t21 {
    use crate::fixtures::*;
    use perennial::{Client, HeldAnswer, HeldKeyedSend, KeyedSendOutcome, TaskRunRef};
    /// The maybe of a held call has `OutcomeUnknowable`: the record that could tell is gone, so it is not `Repeatable`
    /// (E0277).
    pub async fn case(app: &Client, call: HeldKeyedSend<TaskRunRef<Order, Receipt, ChargeError>>) {
        if let Ok(HeldAnswer::Resolved(KeyedSendOutcome::MaybeKeyedSent(maybe))) =
            app.held_answer(&call).await
        {
            let _ = app.repeat(maybe).await;
        }
    }
}

#[cfg(feature = "t22_held_answer_of_another_verb")]
pub mod t22 {
    use crate::fixtures::*;
    use perennial::{Client, HeldAnswer, HeldSend, KeyedSendOutcome, TaskRunRef};
    /// `held_answer` gives the outcome of its own verb: an unkeyed held send never answers `KeyConflict` (E0308).
    pub async fn case(app: &Client, call: HeldSend<TaskRunRef<Order, Receipt, ChargeError>>) {
        if let Ok(HeldAnswer::Resolved(KeyedSendOutcome::KeyConflict(_))) =
            app.held_answer(&call).await
        {}
    }
}

#[cfg(feature = "t23_parsed_held_call_without_its_verb")]
pub mod t23 {
    use perennial::{AnyHeldCall, Client};
    /// A parsed held call is the closed union of the held verbs: `held_answer` takes the verb's own type, never
    /// the union (E0277).
    pub async fn case(app: &Client, text: &str) {
        if let Ok(parsed) = text.parse::<AnyHeldCall>() {
            let _ = app.held_answer(&parsed).await;
        }
    }
}

#[cfg(feature = "t24_task_body_returns_a_workflow_stop")]
pub mod t24 {
    use crate::fixtures::*;
    use perennial::{Attempt, AttemptStop, EndRunCancelled};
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
    use perennial::{RunEndKind, TaskRunFacts, TaskRunState};
    /// A run-state read is a closed union by state: an open task run has no end; only `RunEnded` holds one (E0609).
    pub fn case(state: &TaskRunFacts) -> Option<RunEndKind> {
        match &state.state {
            TaskRunState::Open(open) => Some(open.end),
            TaskRunState::Ended(ended) => Some(ended.end),
        }
    }
}

#[cfg(feature = "t26_wrapped_reason_code")]
pub mod t26 {
    use perennial::{ReasonCode, TransientCode};
    /// `ReasonCode` is flat: one variant per code text; no variant wraps a catalog, so a code has one spelling
    /// (E0599).
    pub fn case() -> ReasonCode {
        ReasonCode::Transient(TransientCode::DatabaseUnreachable)
    }
}

#[cfg(feature = "t27_unkeyed_outcome_of_a_dedup_keyed_signal")]
pub mod t27 {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef, SignalOutcome};
    /// A signal with a dedup key gives `KeyedSignalOutcome`, whose maybe is `MaybeKeyedSignaled` (E0308).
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
    use perennial::{
        Client, SendOutcome, Task,
        sets::{SendReason, SendTransient},
    };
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
    use perennial::sets::TxSendReason;
    use perennial::{CallerTransaction, Task};
    /// A fault of a statement on the caller connection aborts the caller's transaction: a call there answers
    /// `CallerTransactionFailed` with that code as its cause, never `TransientError` (E0599).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) -> bool {
        matches!(
            tx.now().send(Charge::call(order)).await,
            Err(TxSendReason::TransientError(_))
        )
    }
}

#[cfg(feature = "t30_end_of_an_open_keyed_run")]
pub mod t30 {
    use perennial::{KeyedRun, RunEndKind};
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
    use perennial::{RunEndKind, StepFacts};
    /// A step is a closed union by state: an open step has no end; only `StepEnded` holds one (E0609).
    pub fn case(step: &StepFacts) -> RunEndKind {
        match step {
            StepFacts::Open(open) => open.end,
            StepFacts::Ended(ended) => ended.end,
            StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => RunEndKind::Cancelled,
        }
    }
}

#[cfg(feature = "t33_end_of_a_skipped_step")]
pub mod t33 {
    use perennial::{RunEndKind, StepFacts};
    /// A step is a closed union by state: a skipped step ran no run and has no end; only `StepEnded` holds one
    /// (E0609).
    pub fn case(step: &StepFacts) -> RunEndKind {
        match step {
            StepFacts::Skipped(skipped) => skipped.end,
            StepFacts::Ended(ended) => ended.end,
            StepFacts::Open(_) | StepFacts::KeptRunning(_) => RunEndKind::Cancelled,
        }
    }
}

#[cfg(feature = "t37_run_of_a_step_with_no_run")]
pub mod t37 {
    use perennial::{RunId, StepEnded};
    /// The run of an ended step is a closed union: a step kind with no run (`StepRun::StepHasNoRun`) holds none, so the
    /// run is read only after a match on `StepHasRun` (E0609).
    pub fn case(step: &StepEnded) -> &RunId {
        &step.run.run_id
    }
}

#[cfg(feature = "t38_run_not_made_yet")]
pub mod t38 {
    use perennial::{RunId, StepOpen};
    /// The run of an open step is a closed union: a step whose run is not made yet (`OpenStepRun::StepRunNotMadeYet`)
    /// holds none, so the run is read only after a match on `StepHasRun` (E0609).
    pub fn case(step: &StepOpen) -> &RunId {
        &step.run.run_id
    }
}

#[cfg(feature = "t32_end_of_an_open_attempt")]
pub mod t32 {
    use perennial::{AttemptEnd, AttemptFacts};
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
    use perennial::{AttemptEnd, AttemptFacts};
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
    use perennial::{
        DurableFunction, DurableFunctionSpec, Execution, RunStop, Task, WorkflowContext,
    };
    use std::time::Duration;
    /// `#[perennial::workflow]` puts `#[deny(unused_must_use)]` on the body `run`: a body that drops a step outcome as a
    /// statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[perennial::workflow]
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
            ctx.run_step(Charge::step_call(input)).await;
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
    use perennial::{
        BlockingDurableFunction, BlockingDurableFunctionSpec, Execution, RunStop, Task, blocking,
    };
    use std::time::Duration;
    /// `#[perennial::workflow]` puts `#[deny(unused_must_use)]` on the body `run` of a blocking durable function: a body
    /// that drops a step outcome as a statement does not compile, also in a module that allows the lint
    /// (`unused_must_use` denied).
    pub struct Drops;
    #[perennial::workflow]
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
            ctx.run_step(Charge::step_call(input));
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
    use perennial::{Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, Task};
    /// `#[perennial::workflow]` puts `#[deny(unused_must_use)]` on the body `build` of a graph: a builder that drops a
    /// `Result` as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[perennial::workflow]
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
            GraphSpec::new(Execution::Shared, perennial::RunDeadline::NoDeadline, check)
        }
        fn build(g: &mut GraphBuilder, input: Vec<Order>) -> GraphEnd<Receipt> {
            "5".parse::<u8>();
            let first = Order {
                account: input.len().to_string(),
                cents: 0,
            };
            let node = g.task("charge", Charge::node_call(first));
            g.end(&node, perennial::AllOf::new().completed(&node))
        }
    }
}

#[cfg(feature = "task_body_drops_an_outcome_with_the_lint_allowed")]
#[allow(
    unused_must_use,
    reason = "the case allows the lint: the attribute of the body must deny it again"
)]
pub mod task_body_drops_an_outcome {
    use crate::fixtures::*;
    use perennial::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
    use std::time::Duration;
    /// `#[perennial::task]` puts `#[deny(unused_must_use)]` on the body `run` of an async task: a body that drops a
    /// send outcome as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[perennial::task]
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
#[allow(
    unused_must_use,
    reason = "the case allows the lint: the attribute of the body must deny it again"
)]
pub mod blocking_task_body_drops_an_outcome {
    use crate::fixtures::*;
    use perennial::{
        AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, Task, blocking,
    };
    use std::time::Duration;
    /// `#[perennial::task]` puts `#[deny(unused_must_use)]` on the body `run` of a blocking task: a body that drops a
    /// send outcome as a statement does not compile, also in a module that allows the lint (`unused_must_use` denied).
    pub struct Drops;
    #[perennial::task]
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
    use perennial::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
    use std::time::Duration;
    /// A task impl without `#[perennial::task]` misses `TASK_ATTRIBUTE`: the required attribute fails the build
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
    use perennial::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, blocking};
    use std::time::Duration;
    /// A blocking task impl without `#[perennial::task]` misses `TASK_ATTRIBUTE`: the required attribute fails the build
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
        fn run(
            _attempt: blocking::Attempt,
            _input: Order,
        ) -> Result<Receipt, AttemptStop<NoError>> {
            Ok(Receipt { id: String::new() })
        }
    }
}

#[cfg(feature = "t43_database_step_call_as_send")]
pub mod t43 {
    use crate::fixtures::*;
    use perennial::{Client, DatabaseStepTask};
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
    use perennial::{Attempt, AttemptStop, NoError, Task};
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
    use perennial::{Attempt, AttemptStop, NoError, SendOutcome, Task};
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
    use perennial::{MaybeSent, TaskRunRef};
    use std::error::Error;
    /// A write that may have happened is not an error: `MaybeSent` has no `std::error::Error`, so `anyhow` and
    /// `Box<dyn Error>` cannot take it (E0277).
    pub fn case(maybe: MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>) -> Box<dyn Error> {
        Box::new(maybe)
    }
}

#[cfg(feature = "retry_code_of_another_task")]
pub mod retry_code_of_another_task {
    use crate::fixtures::*;
    use perennial::Retry;
    use std::time::Duration;
    /// A retry policy names only codes of the task's own error enum (E0308).
    pub fn case() -> Retry<ChargeError> {
        Retry::fixed(2, Duration::from_secs(1)).on(OrderError::ORDER_REJECTED)
    }
}

#[cfg(feature = "end_hook_input_mismatch")]
pub mod end_hook_input_mismatch {
    use crate::fixtures::*;
    use perennial::{DurableFunctionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook's input is the `RunEndHookInput` of that workflow (E0308).
    pub fn case(spec: DurableFunctionSpec<Fulfill>) -> DurableFunctionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            BatchEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "reply_to_signal_without_reply")]
pub mod reply_to_signal_without_reply {
    use crate::fixtures::*;
    use perennial::{SignalReceived, WorkflowContext};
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

#[cfg(feature = "wait_reply_of_signal_without_reply")]
pub mod wait_reply_of_signal_without_reply {
    use perennial::{Client, Signaled};
    use std::convert::Infallible;
    use std::time::Duration;
    /// No reply wait can name a signal with no reply (E0277).
    pub async fn case(app: &Client, signaled: Signaled<Infallible>) {
        let _ = app.wait_reply(&signaled, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "graph_signal_with_reply")]
pub mod graph_signal_with_reply {
    use crate::fixtures::*;
    use perennial::GraphSpec;
    /// A graph signal takes no reply (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.signal(APPROVAL)
    }
}

#[cfg(feature = "end_request_as_graph_signal")]
pub mod end_request_as_graph_signal {
    use crate::fixtures::*;
    use perennial::{EndRequest, GraphSpec};
    /// The end request is not a signal: a graph cannot declare it (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.signal(EndRequest)
    }
}

#[cfg(feature = "unkeyed_send_matched_with_key_conflict")]
pub mod unkeyed_send_matched_with_key_conflict {
    use crate::fixtures::*;
    use perennial::{Client, KeyedSendOutcome, Task};
    /// A send with no key never answers `KeyConflict`: its outcome is `SendOutcome`, not `KeyedSendOutcome` (E0308).
    pub async fn case(app: &Client, nudge: Nudge) {
        if let KeyedSendOutcome::KeyConflict(_) = app.send(Notify::call(nudge)).await {}
    }
}

#[cfg(feature = "send_of_another_input")]
pub mod send_of_another_input {
    use crate::fixtures::*;
    use perennial::{Task, TaskCall};
    /// A call takes the task's own input type (E0308).
    pub fn case() -> TaskCall<Order, Receipt, ChargeError> {
        Charge::call(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "published_value_of_another_type")]
pub mod published_value_of_another_type {
    use crate::fixtures::*;
    use perennial::Attempt;
    /// A published value takes its declared type (E0308).
    pub async fn case(attempt: Attempt) {
        attempt.publish(PROGRESS, "half".to_string()).await;
    }
}

#[cfg(feature = "reply_of_another_type")]
pub mod reply_of_another_type {
    use crate::fixtures::*;
    use perennial::{SignalReceived, WorkflowContext};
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

#[cfg(feature = "sealed_reason")]
pub mod sealed_reason {
    use perennial::{ReasonSubject, RunNotFound};
    /// Only Perennial makes a reason (E0639).
    pub fn case(subject: ReasonSubject) -> RunNotFound {
        RunNotFound {
            subject,
            detail: String::new(),
        }
    }
}

#[cfg(feature = "sealed_end_run_cancelled")]
pub mod sealed_end_run_cancelled {
    use perennial::EndRunCancelled;
    /// Only a received end request makes the cancelled end (E0451).
    pub fn case(requested_at: perennial::Timestamp) -> EndRunCancelled {
        EndRunCancelled { requested_at }
    }
}

#[cfg(feature = "sealed_id")]
pub mod sealed_id {
    use perennial::TaskRunId;
    /// An id comes from an answer or from `parse` (E0451).
    pub fn case() -> TaskRunId {
        TaskRunId {
            core: unreachable!(),
        }
    }
}

#[cfg(feature = "wait_first_of_nine_members")]
pub mod wait_first_of_nine_members {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// `wait_first!` takes at most 8 members: the message says "this one has 9".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            m0 = NUDGE.arrival() => read(m0),
            m1 = NUDGE.arrival() => read(m1),
            m2 = NUDGE.arrival() => read(m2),
            m3 = NUDGE.arrival() => read(m3),
            m4 = NUDGE.arrival() => read(m4),
            m5 = NUDGE.arrival() => read(m5),
            m6 = NUDGE.arrival() => read(m6),
            m7 = NUDGE.arrival() => read(m7),
            m8 = NUDGE.arrival() => read(m8),
            timeout => {},
        });
    }
}

#[cfg(feature = "wait_first_of_one_member")]
pub mod wait_first_of_one_member {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// `wait_first!` takes 2 members or more: the message says "this one has 1".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            m0 = NUDGE.arrival() => read(m0),
            timeout => {},
        });
    }
}

#[cfg(feature = "wait_first_with_a_repeated_name")]
pub mod wait_first_with_a_repeated_name {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// Each member of a `wait_first!` has its own name: the message says "two members have the name `nudge`".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            nudge = NUDGE.arrival() => read(nudge),
            nudge = NUDGE.arrival() => read(nudge),
            timeout => {},
        });
    }
}

#[cfg(feature = "wait_first_with_the_name_underscore")]
pub mod wait_first_with_the_name_underscore {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// `_` is no name of a member of `wait_first!`: the message says "`_` names no member".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            _ = NUDGE.arrival() => {},
            nudge = NUDGE.arrival() => read(nudge),
            timeout => {},
        });
    }
}

#[cfg(feature = "wait_first_with_a_name_outside_ascii")]
pub mod wait_first_with_a_name_outside_ascii {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// A name of a member of `wait_first!` is an ASCII identifier: the message says "has a character outside".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            größe = NUDGE.arrival() => read(größe),
            nudge = NUDGE.arrival() => read(nudge),
            timeout => {},
        });
    }
}

#[cfg(feature = "wait_first_without_a_timeout_arm")]
pub mod wait_first_without_a_timeout_arm {
    use crate::fixtures::*;
    use perennial::{WorkflowContext, wait_first};
    use std::time::Duration;
    fn read<T>(_answer: T) {}
    /// A `wait_first!` says what happens when its time bound passes: the message says "the last arm is missing".
    pub async fn case(ctx: WorkflowContext) {
        wait_first!(ctx, until = Duration::from_secs(1), {
            nudge = NUDGE.arrival() => read(nudge),
            other = NUDGE.arrival() => read(other),
        });
    }
}

#[cfg(feature = "wait_first_list_and_stop_others_is_gone")]
pub mod wait_first_list_and_stop_others_is_gone {
    use crate::fixtures::*;
    use perennial::WorkflowContext;
    use std::time::Duration;
    /// The option of a list wait is `ctx.unfinished(Unfinished::Stop).wait_first_list(..)`; no method of its own has it (E0599).
    pub async fn case(ctx: WorkflowContext) {
        let _ = ctx
            .wait_first_list_and_stop_others(vec![NUDGE.arrival()], Duration::from_secs(1))
            .await;
    }
}

#[cfg(feature = "task_call_as_wait_member")]
pub mod task_call_as_wait_member {
    use crate::fixtures::*;
    use perennial::{Task, WorkflowContext};
    use std::time::Duration;
    /// A wait member is an arrival, a `ChangeOf` or a pending step, not a call (E0277).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.wait(Charge::call(order), Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "task_wait_match_forgets_not_read")]
pub mod task_wait_match_forgets_not_read {
    use crate::fixtures::*;
    use perennial::{WaitError, sets::TaskRunEndReason};
    /// A match on a wait names every failed fact (E0004).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        match error {
            WaitError::Failed(_) => {}
            WaitError::NotCompleted(_) => {}
        }
    }
}

#[cfg(feature = "task_cancel_with_running_steps")]
pub mod task_cancel_with_running_steps {
    use crate::fixtures::*;
    use perennial::{Client, RunningSteps, TaskRunRef};
    /// A task run cancel takes a `CancelScope`; `RunningSteps` is for a workflow run (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.cancel(&run, RunningSteps::StopRunningSteps, "x").await;
    }
}

#[cfg(feature = "request_end_of_task_run")]
pub mod request_end_of_task_run {
    use crate::fixtures::*;
    use perennial::{Client, TaskRunRef};
    use std::time::Duration;
    /// Only a durable-function run takes an end request (E0308).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.request_end(&run, Duration::from_secs(1), "x").await;
    }
}

#[cfg(feature = "error_code_repeated")]
pub mod error_code_repeated {
    use perennial::PerennialError;
    /// No two variants share a code (derive error).
    #[derive(PerennialError)]
    pub enum Twice {
        #[perennial(code = "SAME")]
        First,
        #[perennial(code = "SAME")]
        Second,
    }
}

#[cfg(feature = "error_code_text_invalid")]
pub mod error_code_text_invalid {
    use perennial::PerennialError;
    /// A code is A-Z first, then A-Z, 0-9 or _ (derive error).
    #[derive(PerennialError)]
    pub enum LowerCase {
        #[perennial(code = "card_declined")]
        Declined,
    }
}

#[cfg(feature = "error_code_missing")]
pub mod error_code_missing {
    use perennial::PerennialError;
    /// Every variant names its code (derive error).
    #[derive(PerennialError)]
    pub enum NoCode {
        Declined,
    }
}

#[cfg(feature = "graph_end_hook_with_declared_error")]
pub mod graph_end_hook_with_declared_error {
    use crate::fixtures::*;
    use perennial::{EndHook, GraphSpec, Task};
    use std::time::Duration;
    /// A graph declares no error: its end hook input is `GraphRunEndHookInput` (E0308).
    pub fn case(spec: GraphSpec<Batch>) -> GraphSpec<Batch> {
        spec.end_hook(EndHook::task(
            FulfillEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "once_without_keep")]
pub mod once_without_keep {
    use perennial::Once;
    /// A key declares its keep length (E0061).
    pub fn case() -> Once {
        Once::keep("k")
    }
}

#[cfg(feature = "run_limit_without_when_full")]
pub mod run_limit_without_when_full {
    use perennial::RunLimit;
    /// A run limit declares `WhenFull::Wait` or `WhenFull::Refuse` (E0061).
    pub const CASE: RunLimit = RunLimit::new("x", 1);
}

#[cfg(feature = "call_not_committed_as_failure")]
pub mod call_not_committed_as_failure {
    use crate::fixtures::*;
    use perennial::sets::HeldAnswerReadReason;
    /// "Not committed" is an answer of `held_answer` (`HeldAnswer::CallNotCommitted`), not a reason of its read (E0599).
    pub fn case(reason: HeldAnswerReadReason) {
        if let HeldAnswerReadReason::CallNotCommitted = reason {}
    }
}

#[cfg(feature = "not_published_as_failure")]
pub mod not_published_as_failure {
    use perennial::sets::PublishedReadReason;
    /// "Not published yet" is an answer (`PublishedReadAnswer::NotPublishedYet`), not a reason (E0599).
    pub fn case(reason: PublishedReadReason) {
        if let PublishedReadReason::NotPublishedYet = reason {}
    }
}

#[cfg(feature = "end_join_on_task_wait")]
pub mod end_join_on_task_wait {
    use crate::fixtures::*;
    use perennial::{WaitError, sets::TaskRunEndReason};
    /// Only a graph run ends `EndJoinNotMet`: the reasons of a task run end have none (E0599).
    pub fn case(error: WaitError<ChargeError, TaskRunEndReason>) {
        if let WaitError::NotCompleted(failure) = error {
            if let TaskRunEndReason::EndJoinNotMet(_) = failure.reason {}
        }
    }
}

#[cfg(feature = "task_spec_without_timeout")]
pub mod task_spec_without_timeout {
    use crate::fixtures::*;
    use perennial::{Execution, TaskSpec};
    /// A task declares its timeout (E0061).
    pub fn case() -> TaskSpec<Notify> {
        TaskSpec::new(Execution::Shared)
    }
}

#[cfg(feature = "defect_in_reason_set")]
pub mod defect_in_reason_set {
    use perennial::sets::SendReason;
    /// A programmer defect is a panic, never a reason (E0599).
    pub fn case(reason: SendReason) {
        if let SendReason::AppCallInsideWorkerChildProcess(_) = reason {}
    }
}

#[cfg(feature = "signal_payload_of_another_signal")]
pub mod signal_payload_of_another_signal {
    use crate::fixtures::*;
    use perennial::SignalCall;
    /// A signal takes its own payload type (E0308).
    pub fn case() -> SignalCall<Approval, Ack> {
        APPROVAL.with(Nudge {
            text: "x".to_string(),
        })
    }
}

#[cfg(feature = "own_wait_member")]
pub mod own_wait_member {
    use perennial::AnyWaitMember;
    /// The wait members are sealed: a program cannot add one (E0277).
    pub struct Mine;
    impl AnyWaitMember for Mine {
        type Answer = ();
    }
}

#[cfg(feature = "signal_as_member_of_a_bounded_wait")]
pub mod signal_as_member_of_a_bounded_wait {
    use crate::fixtures::*;
    use std::time::Duration;
    /// A signal ends a wait for all members early; it is no member of one (E0277).
    pub async fn case(ctx: perennial::WorkflowContext) {
        let _ = ctx
            .wait_all_until((APPROVAL.arrival(),), Duration::from_secs(1))
            .await;
    }
}

#[cfg(feature = "change_as_early_signal")]
pub mod change_as_early_signal {
    use crate::fixtures::*;
    use perennial::{ChangeOf, RunRef};
    use std::time::Duration;
    /// Only a signal or the end request ends a wait for all members early (E0277).
    pub async fn case<R: RunRef>(ctx: perennial::WorkflowContext, run: R) {
        let _ = ctx
            .wait_all_or_signal(
                (ChangeOf::end(&run),),
                ChangeOf::end(&run),
                Duration::from_secs(1),
            )
            .await;
    }
}

#[cfg(feature = "workflow_registered_as_task")]
pub mod workflow_registered_as_task {
    use crate::fixtures::*;
    use perennial::Definitions;
    /// The registry takes each definition by its kind (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Fulfill>()
    }
}

#[cfg(feature = "repeat_of_a_rerun_by_a_body")]
pub mod repeat_of_a_rerun_by_a_body {
    use crate::fixtures::*;
    use perennial::{Attempt, MaybeRerun, TaskRunRef};
    /// A rerun is no call of `attempt.app()`, so its `repeat` does not take a lost one (E0277).
    pub async fn case(
        attempt: &Attempt,
        maybe: MaybeRerun<TaskRunRef<Order, Receipt, ChargeError>>,
    ) {
        let _ = attempt.app().repeat(maybe).await;
    }
}

#[cfg(feature = "repeat_of_an_answer")]
pub mod repeat_of_an_answer {
    use crate::fixtures::*;
    use perennial::{Client, Sent, TaskRunRef};
    /// Only a lost write is repaired by `repeat` (E0277).
    pub async fn case(app: &Client, sent: Sent<TaskRunRef<Order, Receipt, ChargeError>>) {
        let _ = app.repeat(sent).await;
    }
}

#[cfg(feature = "blocking_body_as_async")]
pub mod blocking_body_as_async {
    use crate::fixtures::*;
    use perennial::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, blocking};
    use std::time::Duration;
    /// A blocking task body is a plain `fn` (E0053).
    pub struct Wrong;
    #[perennial::task]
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

#[cfg(feature = "database_step_call_as_step")]
pub mod database_step_call_as_step {
    use crate::fixtures::*;
    use perennial::{DatabaseStepTask, WorkflowContext};
    /// A database step task runs only as a database step (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_step(Ledger::call(order)).await;
    }
}

#[cfg(feature = "task_call_as_database_step")]
pub mod task_call_as_database_step {
    use crate::fixtures::*;
    use perennial::{Task, WorkflowContext};
    /// A database step runs only a database step task (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_database_step(Charge::call(order)).await;
    }
}

#[cfg(feature = "step_end_hook_input_mismatch")]
pub mod step_end_hook_input_mismatch {
    use crate::fixtures::*;
    use perennial::{EndHook, Task, WorkflowContext};
    use std::time::Duration;
    /// A step end hook's input is the `StepEndHookInput` of that step (E0271).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let hook = EndHook::task(FulfillEnded::definition(), Some(Duration::from_secs(60)));
        let _ = ctx
            .run_step_with_end_hooks(Charge::step_call(order), [hook])
            .await;
    }
}

#[cfg(feature = "graph_signal_wait_with_reply")]
pub mod graph_signal_wait_with_reply {
    use crate::fixtures::*;
    use perennial::GraphBuilder;
    use std::time::Duration;
    /// A graph signal wait takes only a signal with no reply (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("approval", APPROVAL.arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "graph_signal_wait_of_end_request")]
pub mod graph_signal_wait_of_end_request {
    use perennial::{EndRequest, GraphBuilder};
    use std::time::Duration;
    /// The end request is not a graph signal wait (E0308).
    pub fn case(g: &mut GraphBuilder) {
        let _ = g.signal_wait("end", EndRequest::arrival(), Duration::from_secs(60));
    }
}

#[cfg(feature = "graph_end_of_a_sleep_node")]
pub mod graph_end_of_a_sleep_node {
    use perennial::{AllOf, GraphBuilder, GraphEnd};
    use std::time::Duration;
    /// A sleep has no value, so it is no output of a graph (E0277).
    pub fn case(g: &mut GraphBuilder) -> GraphEnd<()> {
        let pause = g.sleep("pause", Duration::from_secs(60));
        g.end(&pause, AllOf::new().completed(&pause))
    }
}

#[cfg(feature = "graph_end_of_a_join_node")]
pub mod graph_end_of_a_join_node {
    use perennial::{AllOf, GraphBuilder, GraphEnd};
    use std::time::Duration;
    /// A join has no value, so it is no output of a graph (E0277).
    pub fn case(g: &mut GraphBuilder) -> GraphEnd<()> {
        let pause = g.sleep("pause", Duration::from_secs(60));
        let gate = g.join("gate", AllOf::new().completed(&pause));
        g.end(&gate, AllOf::new().completed(&gate))
    }
}

#[cfg(feature = "wait_all_of_an_arrival")]
pub mod wait_all_of_an_arrival {
    use crate::fixtures::*;
    use perennial::WorkflowContext;
    /// `wait_all` takes only pending steps and children (E0277).
    pub async fn case(ctx: WorkflowContext) {
        let _ = ctx.wait_all((APPROVAL.arrival(),)).await;
    }
}

#[cfg(feature = "wait_all_of_nine")]
pub mod wait_all_of_nine {
    use crate::fixtures::*;
    use perennial::{Task, WorkflowContext};
    /// `wait_all` takes at most 8 members; `wait_all_list` takes more (E0277).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let p = ctx.start_step(Charge::step_call(order)).await;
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

#[cfg(feature = "pause_of_task_run")]
pub mod pause_of_task_run {
    use crate::fixtures::*;
    use perennial::{Client, TaskRunRef};
    /// Only a workflow run is paused (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.pause(&run, "x").await;
    }
}

#[cfg(feature = "unblock_with_text")]
pub mod unblock_with_text {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef};
    /// An unblock names a quarantine by its id, not by text (E0308).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.unblock(&run, "q-1", "x").await;
    }
}

#[cfg(feature = "command_match_forgets_command_reason")]
pub mod command_match_forgets_command_reason {
    use perennial::sets::WorkflowCommandReason as N;
    /// A match on a command's reasons names its own reason `CommandNotAllowedInState` (E0004).
    pub fn case(reason: N) -> &'static str {
        match reason {
            N::RunAlreadyEnded(_) => "ended",
            N::RunNotFound(_)
            | N::RunDroppedByRetention(_)
            | N::RunDroppedOutsideRetention(_)
            | N::RunNotFoundMayStillCommit(_) => "gone",
            N::RunOfAnotherDefinition(_) | N::InvalidCall(_) => "call",
            N::DeployError(_) | N::TransientError(_) => "later",
        }
    }
}

#[cfg(feature = "recorded_command_lost_reply")]
pub mod recorded_command_lost_reply {
    use perennial::sets::RecordedWorkflowCommandReason;
    /// A recorded command has no lost reply: a replay gives the recorded answer (E0599).
    pub fn case(reason: RecordedWorkflowCommandReason) {
        if let RecordedWorkflowCommandReason::LostReply(_) = reason {}
    }
}

#[cfg(feature = "client_command_on_own_run")]
pub mod client_command_on_own_run {
    use perennial::sets::WorkflowCommandReason;
    /// A command of the client is never on its own run (E0599).
    pub fn case(reason: WorkflowCommandReason) {
        if let WorkflowCommandReason::CommandOnOwnRun(_) = reason {}
    }
}

#[cfg(feature = "graph_child_node_reasons")]
pub mod graph_child_node_reasons {
    use crate::fixtures::*;
    use perennial::{Graph, GraphBuilder, NoError, WorkNode};
    /// A graph child node can end `EndJoinNotMet`: its node reasons are `GraphNodeEndReason`, not the default
    /// `NodeEndReason` (E0308).
    pub fn case(g: &mut GraphBuilder, orders: Vec<Order>) -> WorkNode<Receipt, NoError> {
        g.child("child", Batch::child_call(orders))
    }
}

#[cfg(feature = "node_outcome_end_join")]
pub mod node_outcome_end_join {
    use perennial::sets::NodeEndReason;
    /// A task node never ends `EndJoinNotMet` (E0599).
    pub fn case(reason: NodeEndReason) {
        if let NodeEndReason::EndJoinNotMet(_) = reason {}
    }
}

#[cfg(feature = "publish_as_of_another_type")]
pub mod publish_as_of_another_type {
    use crate::fixtures::*;
    use perennial::{GraphBuilder, Task};
    /// A node publishes its value under a published value of its value type (E0308).
    pub fn case(g: &mut GraphBuilder, order: Order) {
        let node = g.task("charge", Charge::node_call(order));
        g.publish_as(&node, PROGRESS);
    }
}

#[cfg(feature = "change_of_state_of_task_run")]
pub mod change_of_state_of_task_run {
    use crate::fixtures::*;
    use perennial::{ChangeOf, TaskRunRef};
    /// `ChangeOf::state` takes only a workflow run: a task run has no state wait (E0277).
    pub fn case(run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = ChangeOf::state(&run);
    }
}

#[cfg(feature = "change_of_reply_without_reply")]
pub mod change_of_reply_without_reply {
    use perennial::{ChangeOf, Signaled};
    use std::convert::Infallible;
    /// No reply wait can name a signal with no reply (E0277).
    pub fn case(signaled: Signaled<Infallible>) {
        let _ = ChangeOf::reply(&signaled);
    }
}

#[cfg(feature = "key_read_of_another_kind")]
pub mod key_read_of_another_kind {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef, RunForKeyAnswer, Task, sets::RunForKeyReason};
    /// A key read answers a ref of its definition's run kind (E0308).
    pub async fn case(
        app: &Client,
    ) -> Result<RunForKeyAnswer<DurableRunRef<Order, Receipt, OrderError>>, RunForKeyReason> {
        app.run_for_key(Charge::definition(), "k").await
    }
}

#[cfg(feature = "step_read_of_another_type")]
pub mod step_read_of_another_type {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef, NodeOutcome, StepState, Task};
    /// A step read is typed by the definition that it names (E0308).
    pub async fn case(
        app: &Client,
        run: DurableRunRef<Order, Receipt, OrderError>,
    ) -> Option<StepState<NodeOutcome<String, ChargeError>>> {
        app.step(&run, 1, Charge::definition()).await.ok()
    }
}

#[cfg(feature = "signal_wait_read_on_a_durable_function_run")]
pub mod signal_wait_read_on_a_durable_function_run {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef};
    /// Only a graph has signal wait nodes: a step read of a durable-function run takes no signal (E0277).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.step(&run, 1_u32, NUDGE).await;
    }
}

#[cfg(feature = "caller_state_wait_of_task_run")]
pub mod caller_state_wait_of_task_run {
    use crate::fixtures::*;
    use perennial::{Client, TaskRunRef};
    use std::time::Duration;
    /// `wait_change` takes only a workflow run: a task run has no state wait (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.wait_change(&run, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "transaction_start_exists_only_at_the_commit")]
pub mod transaction_start_exists_only_at_the_commit {
    use crate::fixtures::*;
    use perennial::{Client, DurableFunction, DurableRunRef, Started};
    /// A start in a caller transaction makes a run only if the transaction commits: it answers `StartedOnCommit`, not
    /// `Started` (E0308).
    pub async fn case(
        app: &Client,
        connection: &mut TestConnection,
        order: Order,
    ) -> Option<Started<DurableRunRef<Order, Receipt, OrderError>>> {
        let mut tx = app.transaction(connection);
        tx.now().start(Fulfill::call(order)).await.ok()
    }
}

#[cfg(feature = "by_id_value_decoded")]
pub mod by_id_value_decoded {
    use crate::fixtures::*;
    use perennial::{Client, TaskRunId, TaskRunRef, TaskRunStateCode, WaitAnswer};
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

#[cfg(feature = "schedule_with_no_set")]
pub mod schedule_with_no_set {
    use perennial::{Definitions, Schedule};
    /// A schedule has an owner: definitions take a `ScheduleSet`, not a schedule (E0308).
    pub fn case(schedule: Schedule) -> Definitions {
        Definitions::new().schedules(schedule)
    }
}

#[cfg(feature = "cluster_settings_on_a_worker")]
pub mod cluster_settings_on_a_worker {
    use perennial::{Cluster, Worker};
    /// The settings of the database are not an option of one worker (E0599).
    pub fn case() -> Worker {
        Worker::new("w").cluster(Cluster::new())
    }
}

#[cfg(feature = "schedule_target_database_step")]
pub mod schedule_target_database_step {
    use crate::fixtures::*;
    use chrono_tz::Tz;
    use perennial::{DatabaseStepTask, Schedule, SchedulePattern};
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

#[cfg(feature = "batch_of_two_definitions")]
pub mod batch_of_two_definitions {
    use crate::fixtures::*;
    use perennial::{Client, Task};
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

#[cfg(feature = "own_run_ref")]
pub mod own_run_ref {
    use perennial::RunRef;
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
        type Facts = ();
        type CancelHow = ();
        type CancelReason = perennial::sets::TaskCancelReason;
        type NoWaitCancelReason = perennial::sets::NoWaitTaskCancelReason;
        type RecordedCancelReason = perennial::sets::RecordedTaskCancelReason;
        type RerunReason = perennial::sets::TaskRerunReason;
        type KeyedRerunReason = perennial::sets::KeyedTaskRerunReason;
        type RepeatRerunReason = perennial::sets::RepeatTaskRerunReason;
        type TransactionRerunReason = perennial::sets::TxTaskRerunReason;
        type ChangeOfEndReason = perennial::sets::ChangeOfTaskEndReason;
        type StepOutcome = ();
        fn id(&self) -> &String {
            unimplemented!("negative case")
        }
    }
}

#[cfg(feature = "time_bound_of_a_number")]
pub mod time_bound_of_a_number {
    use perennial::WorkflowContext;
    /// A wait bound is a `Duration` or a `Timestamp`, not a number (E0277).
    pub async fn case(ctx: WorkflowContext) {
        ctx.sleep(60_u64).await;
    }
}

#[cfg(feature = "repaired_answer_of_another_call")]
pub mod repaired_answer_of_another_call {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef, MaybeSent, StartOutcome, TaskRunRef};
    /// A repair answers with the names of the lost call: a repeat of a send answers `SendOutcome`, not `StartOutcome`
    /// (E0308).
    pub async fn case(
        app: &Client,
        lost: MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>,
    ) -> StartOutcome<DurableRunRef<Order, Receipt, OrderError>> {
        app.repeat(lost).await
    }
}

#[cfg(feature = "output_of_workflow_run")]
pub mod output_of_workflow_run {
    use crate::fixtures::*;
    use perennial::{Client, DurableRunRef};
    use std::time::Duration;
    /// Live output belongs to a task run (E0308).
    pub async fn case(app: &Client, run: DurableRunRef<Order, Receipt, OrderError>) {
        let _ = app.wait_output(&run, None, Duration::from_secs(1)).await;
    }
}

#[cfg(feature = "steps_of_task_run")]
pub mod steps_of_task_run {
    use crate::fixtures::*;
    use perennial::{Client, PageRequest, TaskRunRef};
    /// Steps belong to a workflow run (E0277).
    pub async fn case(app: &Client, run: TaskRunRef<Order, Receipt, ChargeError>) {
        let _ = app.steps(&run, PageRequest::first(10)).await;
    }
}

#[cfg(feature = "untyped_lost_call_as_typed")]
pub mod untyped_lost_call_as_typed {
    use crate::fixtures::*;
    use perennial::{InvalidCall, MaybeSent, TaskRunRef};
    /// An untyped stored lost call leaves its values encoded (E0308).
    pub fn case(
        text: &str,
    ) -> Result<MaybeSent<TaskRunRef<Order, Receipt, ChargeError>>, InvalidCall> {
        text.parse::<perennial::LostCall>()
    }
}

#[cfg(feature = "end_run_cancelled_without_request")]
pub mod end_run_cancelled_without_request {
    use perennial::{RunStop, TimeReached};
    /// Only a received end request ends the run cancelled (E0599).
    pub fn case(reached: TimeReached) -> RunStop<()> {
        reached.end_run_cancelled()
    }
}

#[cfg(feature = "blocking_task_registered_as_async")]
pub mod blocking_task_registered_as_async {
    use crate::fixtures::*;
    use perennial::Definitions;
    /// A blocking task registers as a blocking task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().task::<Resize>()
    }
}

#[cfg(feature = "run_end_hook_of_step_hook_input")]
pub mod run_end_hook_of_step_hook_input {
    use crate::fixtures::*;
    use perennial::{DurableFunctionSpec, EndHook, Task};
    use std::time::Duration;
    /// A run end hook does not take a step end hook's input (E0308).
    pub fn case(spec: DurableFunctionSpec<Fulfill>) -> DurableFunctionSpec<Fulfill> {
        spec.end_hook(EndHook::task(
            ChargeStepEnded::definition(),
            Some(Duration::from_secs(60)),
        ))
    }
}

#[cfg(feature = "run_summary_position")]
pub mod run_summary_position {
    use perennial::TaskRunSummary;
    /// A run list gives one feed position per page; a row has none (E0609).
    pub fn case(row: TaskRunSummary) {
        let _ = row.position;
    }
}

#[cfg(feature = "history_row_position")]
pub mod history_row_position {
    use perennial::{HistoryRow, Page};
    /// A history row has no feed position: only the feed gives positions (E0609).
    pub fn case(page: Page<HistoryRow>) {
        for row in page.items {
            let _ = row.position;
        }
    }
}

#[cfg(feature = "fire_refused_other_code")]
pub mod fire_refused_other_code {
    use perennial::FireRefusalCode;
    /// A refused fire has one of five causes only (E0599).
    pub fn case() -> FireRefusalCode {
        FireRefusalCode::KeyConflict
    }
}

#[cfg(feature = "blocking_database_step_registered_as_async")]
pub mod blocking_database_step_registered_as_async {
    use crate::fixtures::*;
    use perennial::Definitions;
    /// A blocking database step task registers as a blocking database step task (E0277).
    pub fn case() -> Definitions {
        Definitions::new().database_step_task::<BlockingLedger>()
    }
}

#[cfg(feature = "feed_declared_error_has_no_data")]
pub mod feed_declared_error_has_no_data {
    use perennial::TaskRunEndCause;
    /// A declared error in a feed or history event has its code only, never its data (E0609).
    pub fn case(cause: TaskRunEndCause) -> Option<String> {
        match cause {
            TaskRunEndCause::DeclaredError(declared) => Some(declared.data.text),
            _ => None,
        }
    }
}

#[cfg(feature = "quarantined_event_has_no_detail")]
pub mod quarantined_event_has_no_detail {
    use perennial::WorkflowRunEvent;
    /// A quarantined event has no `detail`: read the run's `Quarantine` for it (E0026).
    pub fn case(event: WorkflowRunEvent) -> Option<String> {
        match event {
            WorkflowRunEvent::Quarantined { detail, .. } => Some(detail),
            _ => None,
        }
    }
}

#[cfg(feature = "workflow_end_cause_misses_built_in")]
pub mod workflow_end_cause_misses_built_in {
    use perennial::WorkflowRunEndCause;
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

#[cfg(feature = "run_limit_key_code_is_not_deploy_code")]
pub mod run_limit_key_code_is_not_deploy_code {
    use perennial::DeployCode;
    /// A run limit key refusal is an `InvalidCall` code, never a `DeployCode` (E0599).
    pub fn case() -> DeployCode {
        DeployCode::RunLimitHasNoKeyField
    }
}

#[cfg(feature = "state_change_cause_misses_quarantine_lift")]
pub mod state_change_cause_misses_quarantine_lift {
    use perennial::StateChangeCause as C;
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

#[cfg(feature = "transaction_call_reason_misses_deploy")]
pub mod transaction_call_reason_misses_deploy {
    use perennial::sets::TxSendReason as N;
    /// A match on the reasons of a call in a caller transaction names `DeployError` too (E0004). (v9 named
    /// `TransientError`; v10 has none there: a fault of the caller connection is `CallerTransactionFailed`.)
    pub fn case(reason: N) -> &'static str {
        match reason {
            N::CallerTransactionFailed(_) => "failed",
            N::InvalidCall(_) => "invalid",
        }
    }
}

#[cfg(feature = "settings_unreadable_is_not_an_invalid_call_code")]
pub mod settings_unreadable_is_not_an_invalid_call_code {
    use perennial::InvalidCallCode;
    /// An unreadable connection setting is a `DeployCode`, never an `InvalidCallCode` (E0599).
    pub fn case() -> InvalidCallCode {
        InvalidCallCode::DatabaseConnectionSettingsUnreadable
    }
}

#[cfg(feature = "signal_or_start_reason_misses_key_kept_forever")]
pub mod signal_or_start_reason_misses_key_kept_forever {
    use perennial::sets::SignalOrStartReason as N;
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

#[cfg(feature = "repeat_of_a_dedup_keyed_signal_or_start")]
pub mod repeat_of_a_dedup_keyed_signal_or_start {
    use crate::fixtures::*;
    use perennial::{Client, DurableFunction, Once, SignalOrStartOutcome};
    use std::time::Duration;
    /// With a dedup key the same call again repairs a lost `signal_or_start`: `repeat` does not take it (E0277).
    pub async fn case(app: &Client, order: Order, approval: Approval) {
        let key = Once::keep("approve", Duration::from_secs(60));
        let signal = APPROVAL.with(approval).dedup_key("approve-1");
        if let SignalOrStartOutcome::MaybeSignaledOrStarted(maybe) =
            app.signal_or_start(Fulfill::call(order), key, signal).await
        {
            let _ = app.repeat(maybe).await;
        }
    }
}

#[cfg(feature = "key_kept_forever_has_no_window_end")]
pub mod key_kept_forever_has_no_window_end {
    use perennial::KeyRunEndedKeyKeptForever as K;
    /// A key kept forever has no window end (E0609).
    pub fn case(kept: &K) -> perennial::Timestamp {
        kept.window_ends_at
    }
}

#[cfg(feature = "step_end_hooks_never_answers_value_erased")]
pub mod step_end_hooks_never_answers_value_erased {
    use perennial::sets::DurableStepEndHooksReadReason;
    /// `step_end_hooks` reads no value, so its reasons have no `ValueErased` (E0599).
    pub fn case(reason: DurableStepEndHooksReadReason) {
        if let DurableStepEndHooksReadReason::ValueErased(_) = reason {}
    }
}

#[cfg(feature = "change_wait_never_answers_token_of_another_run")]
pub mod change_wait_never_answers_token_of_another_run {
    use perennial::sets::ChangeWaitReason;
    /// `wait_change` with no token never answers `TokenOfAnotherRun` (E0599).
    pub fn case(reason: ChangeWaitReason) {
        if let ChangeWaitReason::TokenOfAnotherRun(_) = reason {}
    }
}

#[cfg(feature = "step_call_has_no_delay")]
pub mod step_call_has_no_delay {
    use crate::fixtures::*;
    use perennial::Task;
    use std::time::Duration;
    /// A step call has no `delay` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::step_call(order).delay(Duration::from_secs(60));
    }
}

#[cfg(feature = "step_call_has_no_queue")]
pub mod step_call_has_no_queue {
    use crate::fixtures::*;
    use perennial::{Queue, Task};
    /// A step call has no `queue` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::step_call(order).queue(Queue::new("fast", 10));
    }
}

#[cfg(feature = "step_call_has_no_retention")]
pub mod step_call_has_no_retention {
    use crate::fixtures::*;
    use perennial::{Retention, Task};
    /// A step call has no `retention` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::step_call(order).retention(Retention::days(1));
    }
}

#[cfg(feature = "task_call_as_step")]
pub mod task_call_as_step {
    use crate::fixtures::*;
    use perennial::{Task, WorkflowContext};
    /// A step takes a step call, not the call of a send (E0308).
    pub async fn case(ctx: WorkflowContext, order: Order) {
        let _ = ctx.run_step(Charge::call(order)).await;
    }
}

#[cfg(feature = "lost_call_has_no_display")]
pub mod lost_call_has_no_display {
    use crate::fixtures::*;
    use perennial::{LostReply, MaybeSent, TaskRunRef};
    /// The text of a lost call holds the input of the request, so a lost call has no `Display` (E0277).
    pub fn case(maybe: &MaybeSent<TaskRunRef<Order, Receipt, ChargeError>, LostReply>) -> String {
        format!("{maybe}")
    }
}

#[cfg(feature = "rerun_helpers_are_not_public")]
pub mod rerun_helpers_are_not_public {
    use crate::fixtures::*;
    use perennial::{RunRef, Task, TaskRunId};
    /// The rerun helpers of a run ref are private to the client (E0599).
    pub fn case(id: TaskRunId) {
        let _ = Charge::ref_of(id).rerun_task_name().is_some();
    }
}

#[cfg(feature = "shared_client_state_is_not_public")]
pub mod shared_client_state_is_not_public {
    /// The state that a client shares is private to the client (E0432).
    pub fn case() {
        use perennial::ClientShared as _;
    }
}

#[cfg(feature = "host_state_is_not_public")]
pub mod host_state_is_not_public {
    /// The host state of a client is private to the client (E0603).
    pub fn case() {
        use perennial::HostState as _;
    }
}

#[cfg(feature = "blocking_connection_adapter_is_not_public")]
pub mod blocking_connection_adapter_is_not_public {
    /// The adapter of a blocking connection is private to the client (E0603).
    pub fn case() {
        use perennial::blocking::ConnectionAdapter as _;
    }
}

#[cfg(feature = "node_call_has_no_delay")]
pub mod node_call_has_no_delay {
    use crate::fixtures::*;
    use perennial::Task;
    use std::time::Duration;
    /// A node call has no `delay` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::node_call(order).delay(Duration::from_secs(60));
    }
}

#[cfg(feature = "child_call_has_no_delay")]
pub mod child_call_has_no_delay {
    use crate::fixtures::*;
    use perennial::DurableFunction;
    use std::time::Duration;
    /// A child call has no `delay` method (E0599).
    pub fn case(input: Order) {
        let _ = Fulfill::child_call(input).delay(Duration::from_secs(60));
    }
}

#[cfg(feature = "node_call_has_no_retention")]
pub mod node_call_has_no_retention {
    use crate::fixtures::*;
    use perennial::Retention;
    use perennial::Task;
    /// A node call has no `retention` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::node_call(order).retention(Retention::days(1));
    }
}

#[cfg(feature = "child_call_has_no_retention")]
pub mod child_call_has_no_retention {
    use crate::fixtures::*;
    use perennial::DurableFunction;
    use perennial::Retention;
    /// A child call has no `retention` method (E0599).
    pub fn case(input: Order) {
        let _ = Fulfill::child_call(input).retention(Retention::days(1));
    }
}

#[cfg(feature = "task_call_as_node")]
pub mod task_call_as_node {
    use crate::fixtures::*;
    use perennial::{GraphBuilder, Task};
    /// A node takes a node call, not the call of a send (E0308).
    pub fn case(g: &mut GraphBuilder, order: Order) {
        let _ = g.task("charge", Charge::call(order));
    }
}

#[cfg(feature = "start_call_as_child")]
pub mod start_call_as_child {
    use crate::fixtures::*;
    use perennial::{DurableFunction, WorkflowContext};
    /// A child takes a child call, not the call of a start (E0277).
    pub async fn case(ctx: WorkflowContext, input: Order) {
        let _ = ctx.run_child(Fulfill::call(input)).await;
    }
}

#[cfg(feature = "task_call_has_no_among")]
pub mod task_call_has_no_among {
    use crate::fixtures::*;
    use perennial::Task;
    /// The call of a send names one definition, so it has no `among` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::call(order).among([Charge::definition()]);
    }
}

#[cfg(feature = "start_call_has_no_among")]
pub mod start_call_has_no_among {
    use crate::fixtures::*;
    use perennial::DurableFunction;
    /// The call of a start names one definition, so it has no `among` method (E0599).
    pub fn case(input: Order) {
        let _ = Fulfill::call(input).among([Fulfill::definition()]);
    }
}

#[cfg(feature = "graph_child_call_has_no_delay")]
pub mod graph_child_call_has_no_delay {
    use crate::fixtures::*;
    use perennial::Graph;
    use std::time::Duration;
    /// A graph child call has no `delay` method (E0599).
    pub fn case(orders: Vec<Order>) {
        let _ = Batch::child_call(orders).delay(Duration::from_secs(60));
    }
}

#[cfg(feature = "graph_child_call_has_no_retention")]
pub mod graph_child_call_has_no_retention {
    use crate::fixtures::*;
    use perennial::{Graph, Retention};
    /// A graph child call has no `retention` method (E0599).
    pub fn case(orders: Vec<Order>) {
        let _ = Batch::child_call(orders).retention(Retention::days(1));
    }
}

#[cfg(feature = "graph_start_call_has_no_among")]
pub mod graph_start_call_has_no_among {
    use crate::fixtures::*;
    use perennial::Graph;
    /// The call of a graph start names one definition, so it has no `among` method (E0599).
    pub fn case(orders: Vec<Order>) {
        let _ = Batch::call(orders).among([Batch::definition()]);
    }
}

#[cfg(feature = "held_call_has_no_parse")]
pub mod held_call_has_no_parse {
    use perennial::AnyHeldCall;
    /// A held call is read back with `text.parse::<AnyHeldCall>()` only (E0599).
    pub fn case(text: &str) {
        let _ = AnyHeldCall::parse(text);
    }
}

#[cfg(feature = "parse_lost_call_is_gone")]
pub mod parse_lost_call_is_gone {
    /// A lost call is read back with `text.parse::<LostCall>()` only (E0425).
    pub fn case(text: &str) {
        let _ = perennial::parse_lost_call(text);
    }
}

#[cfg(feature = "rerun_helpers_are_not_public_by_a_bound")]
pub mod rerun_helpers_are_not_public_by_a_bound {
    use perennial::RunRef;
    /// A generic function cannot call a rerun helper through the bound `RunRef` (E0624).
    pub fn case<R: RunRef>(run: &R) {
        let _ = run.rerun_workflow_form().is_some();
    }
}

#[cfg(feature = "inline_step_call_has_no_start_by")]
pub mod inline_step_call_has_no_start_by {
    use crate::fixtures::*;
    use perennial::{StartBy, Task};
    use std::time::Duration;
    /// An inline step call has no `start_by` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::inline_call(order).start_by(StartBy::FirstAttempt(Duration::from_secs(60)));
    }
}

#[cfg(feature = "inline_step_call_has_no_priority")]
pub mod inline_step_call_has_no_priority {
    use crate::fixtures::*;
    use perennial::Task;
    /// An inline step call has no `priority` method (E0599).
    pub fn case(order: Order) {
        let _ = Charge::inline_call(order).priority(1);
    }
}

#[cfg(feature = "database_step_has_no_connection_type")]
pub mod database_step_has_no_connection_type {
    use crate::fixtures::*;
    use perennial::{
        CallerTransaction, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, NoError,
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
        fn spec() -> DatabaseStepSpec<Self> {
            DatabaseStepSpec::new(Duration::from_secs(5))
        }
        async fn run(
            _tx: &mut CallerTransaction<'_>,
            _input: Order,
        ) -> Result<u64, DatabaseStepStop<NoError>> {
            Ok(1)
        }
    }
}

#[cfg(feature = "keyed_item_in_unkeyed_transaction_batch")]
pub mod keyed_item_in_unkeyed_transaction_batch {
    use crate::fixtures::*;
    use perennial::{CallerTransaction, Once, Task};
    use std::time::Duration;
    /// A keyed item cannot go into `send_batch`: its items are calls, and `send_batch_keyed` takes call and key
    /// (E0308).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) {
        let _ = tx
            .now()
            .send_batch(vec![(Charge::call(order), Once::keep("k", Duration::ZERO))])
            .await;
    }
}

#[cfg(feature = "request_end_match_forgets_a_reason")]
pub mod request_end_match_forgets_a_reason {
    use perennial::sets::RequestEndReason;
    /// `request_end` refuses with the closed `RequestEndReason`: a match that names one reason leaves the others
    /// unhandled (E0004).
    pub fn case(reason: RequestEndReason) {
        match reason {
            RequestEndReason::CommandNotAllowedInState(_) => {}
        }
    }
}

#[cfg(feature = "held_send_read_as_the_sent_answer")]
pub mod held_send_read_as_the_sent_answer {
    use crate::fixtures::*;
    use perennial::{HeldSend, SendHeld, Sent, TaskRunRef};
    /// A send held in an outbox transaction is not a `Sent`: its answer is read with `held_answer` after the apply
    /// (E0308).
    pub fn case(
        held: SendHeld<
            TaskRunRef<Order, Receipt, ChargeError>,
            HeldSend<TaskRunRef<Order, Receipt, ChargeError>>,
        >,
    ) -> Sent<TaskRunRef<Order, Receipt, ChargeError>> {
        held
    }
}

#[cfg(feature = "task_body_returns_another_output_type")]
pub mod task_body_returns_another_output_type {
    use crate::fixtures::*;
    use perennial::{Attempt, AttemptStop, Execution, NoError, Task, TaskSpec};
    use std::time::Duration;
    pub struct WrongOutput;
    /// An `Ok` value of another type than the declared output does not compile (E0308).
    #[perennial::task]
    impl Task for WrongOutput {
        const NAME: &'static str = "wrong_output";
        type Input = Order;
        type Output = Receipt;
        type Error = NoError;
        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, Duration::from_secs(5))
        }
        async fn run(_attempt: Attempt, _input: Order) -> Result<Receipt, AttemptStop<NoError>> {
            Ok(42_u64)
        }
    }
}

#[cfg(feature = "keyed_signal_sent_with_no_match_key")]
pub mod keyed_signal_sent_with_no_match_key {
    use crate::fixtures::*;
    /// A signal that requires a match key has no `with`: a send gives the key by `with_match_key` (E0599).
    pub fn case(nudge: Nudge) {
        let _ = NUDGE_OF_BATCH.with(nudge);
    }
}

#[cfg(feature = "unkeyed_signal_sent_with_a_match_key")]
pub mod unkeyed_signal_sent_with_a_match_key {
    use crate::fixtures::*;
    /// A signal that takes no match key has no `with_match_key` (E0599).
    pub fn case(nudge: Nudge) {
        let _ = NUDGE.with_match_key(nudge, "batch");
    }
}

#[cfg(feature = "keyed_signal_waited_for_with_no_match_key")]
pub mod keyed_signal_waited_for_with_no_match_key {
    use crate::fixtures::*;
    /// A signal that requires a match key has no `arrival`: a wait gives the key by `arrival_matching` (E0599).
    pub fn case() {
        let _ = NUDGE_OF_BATCH.arrival();
    }
}

#[cfg(feature = "unkeyed_signal_waited_for_with_a_match_key")]
pub mod unkeyed_signal_waited_for_with_a_match_key {
    use crate::fixtures::*;
    /// A signal that takes no match key has no `arrival_matching` (E0599).
    pub fn case() {
        let _ = NUDGE.arrival_matching("batch");
    }
}

#[cfg(feature = "caller_transaction_has_no_verb")]
pub mod caller_transaction_has_no_verb {
    use crate::fixtures::*;
    use perennial::{CallerTransaction, Task};
    /// The transaction has no verb of its own: `now()` writes a send and `after_commit()` holds a keyed send (E0599).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) -> bool {
        tx.send(Charge::call(order)).await.is_ok()
    }
}

#[cfg(feature = "unkeyed_start_is_not_held_on_the_perennial_database")]
pub mod unkeyed_start_is_not_held_on_the_perennial_database {
    use crate::fixtures::*;
    use perennial::{CallerTransaction, DurableFunction};
    /// An unkeyed start is written in the transaction, so it is a call of `now()` only (E0599).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) -> bool {
        tx.after_commit().start(Fulfill::call(order)).await.is_ok()
    }
}

#[cfg(feature = "keyed_start_is_never_written_now")]
pub mod keyed_start_is_never_written_now {
    use crate::fixtures::*;
    use perennial::{CallerTransaction, DurableFunction, Once};
    /// A keyed start is held, so it is a call of `after_commit()` only (E0599).
    pub async fn case(
        tx: &mut CallerTransaction<'_, TestConnection>,
        order: Order,
        key: Once,
    ) -> bool {
        tx.now()
            .start_keyed(Fulfill::call(order), key)
            .await
            .is_ok()
    }
}

#[cfg(feature = "unkeyed_send_is_not_held_on_the_perennial_database")]
pub mod unkeyed_send_is_not_held_on_the_perennial_database {
    use crate::fixtures::*;
    use perennial::{CallerTransaction, Task};
    /// An unkeyed send is written in the transaction, so it is a call of `now()` only (E0599).
    pub async fn case(tx: &mut CallerTransaction<'_, TestConnection>, order: Order) -> bool {
        tx.after_commit().send(Charge::call(order)).await.is_ok()
    }
}

#[cfg(feature = "app_database_writes_no_call_now")]
pub mod app_database_writes_no_call_now {
    use crate::fixtures::*;
    use perennial::OutboxTransaction;
    /// Every call of an app database is held: its transaction has no `now()` (E0599).
    pub fn case(tx: &mut OutboxTransaction<'_, TestConnection>) {
        let _ = tx.now();
    }
}

#[cfg(feature = "run_of_an_attempt_is_an_id")]
pub mod run_of_an_attempt_is_an_id {
    use perennial::{Attempt, TaskRunId};
    /// A raw id is `run_id()`; a field or an accessor `run` gives a run ref (E0599).
    pub fn case(attempt: &Attempt) -> &TaskRunId {
        attempt.run()
    }
}

#[cfg(feature = "start_without_a_deadline")]
pub mod start_without_a_deadline {
    use crate::fixtures::*;
    use perennial::{DurableFunction, DurableFunctionCall, RunDeadline};
    /// Only a definition says that its runs have no deadline: a start takes a length (E0308).
    pub fn case(order: Order) -> DurableFunctionCall<Order, Receipt, OrderError> {
        Fulfill::call(order).deadline(RunDeadline::NoDeadline)
    }
}
