//! Scenario DUR-06: failure catalogue. Durable `failure_catalogue` runs one queued step per input name and returns the
//! end of each step as text. The steps fail in each built-in way: panic, return type mismatch, return not a result,
//! timeout, result too large, dropped or returned refusal, an exhausted declared error, and a retry blocked by a
//! deadline.

use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Client, Cluster, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, HorsiesError, IsolatedProcesses, NoError,
    RunStop, SendOutcome, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StartBy,
    StepEndReason, StepError, StepFacts, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, RETRY_DELAY, WORKFLOW_DEADLINE, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const STEPS: [&str; 10] = [
    "raises",
    "wrong_type",
    "unencodable",
    "returns_none",
    "times_out",
    "too_large",
    "drops_refusal",
    "returns_refusal",
    "exhausts",
    "blocked_by_deadline",
];
pub const STEP_TIMEOUT: Duration = Duration::from_secs(1);
pub const OVERRUN: Duration = Duration::from_secs(30);
pub const EXHAUST_ATTEMPTS: u32 = 3;
pub const BLOCKED_DEADLINE: Duration = Duration::from_secs(2);
pub const BLOCKED_RETRY_DELAY: Duration = Duration::from_secs(4);
pub const STORED_VALUE_LIMIT_BYTES: u64 = 64 * 1024;
pub const OVERSIZE_CHARS: usize = (STORED_VALUE_LIMIT_BYTES as usize) + 1_024;
pub const INVALID_PRIORITY: u8 = 0;
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum Flaky {
    #[horsies(code = "DUR06_FLAKY")]
    Flaky { attempt: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, horsies::HorsiesError, Serialize, Deserialize)]
pub enum Late {
    #[horsies(code = "DUR06_LATE")]
    Late { attempt: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Value {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogueIn {
    pub names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalogue {
    pub ends: Vec<String>,
}

/// A value whose encoder always fails: a return type mismatch of the client.
#[derive(Debug, Clone)]
pub struct Unencodable;

impl Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(<S::Error as serde::ser::Error>::custom(
            "the value does not encode",
        ))
    }
}

impl<'de> Deserialize<'de> for Unencodable {
    fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(<D::Error as serde::de::Error>::custom(
            "an unencodable value never decodes",
        ))
    }
}

pub trait ReasonText {
    fn reason_text(&self) -> String;
}

impl ReasonText for StepEndReason {
    fn reason_text(&self) -> String {
        match self {
            StepEndReason::BuiltInFailure(reason) => reason.code.text().to_owned(),
            StepEndReason::FailedOutcomeReturned(reason) => {
                horsies::Reason::code(reason).text().to_owned()
            }
            StepEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
            StepEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE {}", reason.code.text())
            }
        }
    }
}

impl ReasonText for horsies::NodeEndReason {
    fn reason_text(&self) -> String {
        match self {
            horsies::NodeEndReason::BuiltInFailure(reason) => reason.code.text().to_owned(),
            horsies::NodeEndReason::FailedOutcomeReturned(reason) => {
                horsies::Reason::code(reason).text().to_owned()
            }
            horsies::NodeEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            horsies::NodeEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE {}", reason.code.text())
            }
            horsies::NodeEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        }
    }
}

pub fn describe<T, E: HorsiesError, N: ReasonText>(outcome: &Result<T, StepError<E, N>>) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(error)) => match error.code() {
            "DUR06_FLAKY" => "FLAKY".to_owned(),
            "DUR06_LATE" => "LATE".to_owned(),
            other => other.to_owned(),
        },
        Err(StepError::NotCompleted(not_completed)) => not_completed.reason.reason_text(),
    }
}

fn exhaust_retry() -> horsies::Retry<Flaky> {
    horsies::Retry::fixed(EXHAUST_ATTEMPTS, RETRY_DELAY).on(Flaky::DUR06_FLAKY)
}

fn blocked_retry() -> horsies::Retry<Late> {
    horsies::Retry::fixed(2, BLOCKED_RETRY_DELAY).on(Late::DUR06_LATE)
}

fn other_retry() -> horsies::Retry<Flaky> {
    horsies::Retry::fixed(2, RETRY_DELAY).on(Flaky::DUR06_FLAKY)
}

/// `too_large` also names RESULT_TOO_LARGE: the worker must not retry a result over the size limit.
fn too_large_retry() -> horsies::Retry<Flaky> {
    other_retry().on_built_in(&[horsies::BuiltInCode::ResultTooLarge])
}

macro_rules! async_catalogue_tasks {
    ($execution:expr) => {
        pub struct Noop;

        #[horsies::task]
        impl Task for Noop {
            const NAME: &'static str = "dur06_noop";
            type Input = StepIn;
            type Output = Value;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
                let _ = attempt;
                Ok(Value { name: value.name })
            }
        }

        pub struct Raises;

        #[horsies::task]
        impl Task for Raises {
            const NAME: &'static str = "dur06_raises";
            type Input = StepIn;
            type Output = Value;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                panic!("the body raised");
            }
        }

        pub struct WrongType;

        #[horsies::task]
        impl Task for WrongType {
            const NAME: &'static str = "dur06_wrong_type";
            type Input = StepIn;
            type Output = Unencodable;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(
                attempt: Attempt,
                value: StepIn,
            ) -> Result<Unencodable, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                Ok(Unencodable)
            }
        }

        pub struct UnencodableTask;

        #[horsies::task]
        impl Task for UnencodableTask {
            const NAME: &'static str = "dur06_unencodable";
            type Input = StepIn;
            type Output = Unencodable;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(
                attempt: Attempt,
                value: StepIn,
            ) -> Result<Unencodable, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                Ok(Unencodable)
            }
        }

        pub struct ReturnsNone;

        #[horsies::task]
        impl Task for ReturnsNone {
            const NAME: &'static str = "dur06_returns_none";
            type Input = StepIn;
            type Output = Value;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                Ok(Value { name: value.name })
            }
        }

        pub struct TimesOut;

        #[horsies::task]
        impl Task for TimesOut {
            const NAME: &'static str = "dur06_times_out";
            type Input = StepIn;
            type Output = Value;
            type Error = Flaky;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, STEP_TIMEOUT).retry(other_retry())
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<Flaky>> {
                start_only(&value.name, "step", &attempt).await;
                tokio::time::sleep(OVERRUN).await;
                Ok(Value { name: value.name })
            }
        }

        pub struct TooLarge;

        #[horsies::task]
        impl Task for TooLarge {
            const NAME: &'static str = "dur06_too_large";
            type Input = StepIn;
            type Output = String;
            type Error = Flaky;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT).retry(too_large_retry())
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<String, AttemptStop<Flaky>> {
                start_only(&value.name, "step", &attempt).await;
                Ok("x".repeat(OVERSIZE_CHARS))
            }
        }

        pub struct DropsRefusal;

        #[horsies::task]
        impl Task for DropsRefusal {
            const NAME: &'static str = "dur06_drops_refusal";
            type Input = StepIn;
            type Output = Value;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                let _outcome = attempt
                    .app()
                    .send(
                        Noop::call(StepIn {
                            name: "noop".to_owned(),
                        })
                        .priority(INVALID_PRIORITY),
                    )
                    .await;
                Ok(Value { name: value.name })
            }
        }

        pub struct ReturnsRefusal;

        #[horsies::task]
        impl Task for ReturnsRefusal {
            const NAME: &'static str = "dur06_returns_refusal";
            type Input = StepIn;
            type Output = Value;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
                start_only(&value.name, "step", &attempt).await;
                match attempt
                    .app()
                    .send(
                        Noop::call(StepIn {
                            name: "noop".to_owned(),
                        })
                        .priority(INVALID_PRIORITY),
                    )
                    .await
                {
                    SendOutcome::Sent(_) => Ok(Value { name: value.name }),
                    SendOutcome::NotSent(reason) => Err(reason.into()),
                    SendOutcome::MaybeSent(other) => {
                        panic!("unexpected send outcome {other:?}")
                    }
                }
            }
        }

        pub struct Exhausts;

        #[horsies::task]
        impl Task for Exhausts {
            const NAME: &'static str = "dur06_exhausts";
            type Input = StepIn;
            type Output = Value;
            type Error = Flaky;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT).retry(exhaust_retry())
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<Flaky>> {
                start_only(&value.name, "step", &attempt).await;
                Err(Flaky::Flaky {
                    attempt: attempt.number(),
                }
                .into())
            }
        }

        pub struct Blocked;

        #[horsies::task]
        impl Task for Blocked {
            const NAME: &'static str = "dur06_blocked";
            type Input = StepIn;
            type Output = Value;
            type Error = Late;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, BODY_TIMEOUT).retry(blocked_retry())
            }

            async fn run(attempt: Attempt, value: StepIn) -> Result<Value, AttemptStop<Late>> {
                start_only(&value.name, "step", &attempt).await;
                Err(Late::Late {
                    attempt: attempt.number(),
                }
                .into())
            }
        }
    };
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_catalogue_tasks!($execution);

            pub struct FailureCatalogue;

            #[horsies::workflow]
            impl DurableFunction for FailureCatalogue {
                const NAME: &'static str = "dur06_failure_catalogue";
                const VERSION: u16 = 1;
                type Input = CatalogueIn;
                type Output = Catalogue;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: CatalogueIn,
                ) -> Result<Catalogue, RunStop<NoError>> {
                    let mut ends = Vec::new();
                    for name in value.names {
                        let input = StepIn { name: name.clone() };
                        let text = match name.as_str() {
                            "raises" => describe(&ctx.run_step(Raises::step_call(input)).await),
                            "wrong_type" => {
                                describe(&ctx.run_step(WrongType::step_call(input)).await)
                            }
                            "unencodable" => {
                                describe(&ctx.run_step(UnencodableTask::step_call(input)).await)
                            }
                            "returns_none" => {
                                describe(&ctx.run_step(ReturnsNone::step_call(input)).await)
                            }
                            "times_out" => {
                                describe(&ctx.run_step(TimesOut::step_call(input)).await)
                            }
                            "too_large" => {
                                describe(&ctx.run_step(TooLarge::step_call(input)).await)
                            }
                            "drops_refusal" => {
                                describe(&ctx.run_step(DropsRefusal::step_call(input)).await)
                            }
                            "returns_refusal" => {
                                describe(&ctx.run_step(ReturnsRefusal::step_call(input)).await)
                            }
                            "exhausts" => describe(&ctx.run_step(Exhausts::step_call(input)).await),
                            "blocked_by_deadline" => {
                                describe(
                                    &ctx.run_step(Blocked::step_call(input).start_by(
                                        StartBy::EveryAttempt(BLOCKED_DEADLINE),
                                    ))
                                    .await,
                                )
                                .await,
                            ),
                            unknown => panic!("no such step {unknown}"),
                        };
                        ends.push(text);
                    }
                    Ok(Catalogue { ends })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Noop>()
                    .task::<Raises>()
                    .task::<WrongType>()
                    .task::<UnencodableTask>()
                    .task::<ReturnsNone>()
                    .task::<TimesOut>()
                    .task::<TooLarge>()
                    .task::<DropsRefusal>()
                    .task::<ReturnsRefusal>()
                    .task::<Exhausts>()
                    .task::<Blocked>()
                    .durable_function::<FailureCatalogue>()
                    .cluster(Cluster::new().stored_value_limit_bytes(STORED_VALUE_LIMIT_BYTES))
            }

            pub fn catalogue_call(
                value: CatalogueIn,
            ) -> DurableFunctionCall<CatalogueIn, Catalogue, NoError> {
                FailureCatalogue::call(value)
            }

            pub async fn step_outcome_text(
                app: &Client,
                run: &CatalogueRef,
                number: u32,
                name: &str,
            ) -> String {
                macro_rules! read {
                    ($task:ident) => {{
                        let state = app
                            .step(run, number, $task::definition())
                            .await
                            .unwrap_or_else(|reason| panic!("step {name}: {reason}"));
                        assert!(
                            matches!(state.facts, StepFacts::Ended(_)),
                            "{name}: step facts {}",
                            state.facts
                        );
                        match &state.outcome {
                            Some(outcome) => describe(outcome),
                            None => panic!("{name}: step has no outcome"),
                        }
                    }};
                }
                match name {
                    "raises" => read!(Raises),
                    "wrong_type" => read!(WrongType),
                    "unencodable" => read!(UnencodableTask),
                    "returns_none" => read!(ReturnsNone),
                    "times_out" => read!(TimesOut),
                    "too_large" => read!(TooLarge),
                    "drops_refusal" => read!(DropsRefusal),
                    "returns_refusal" => read!(ReturnsRefusal),
                    "exhausts" => read!(Exhausts),
                    "blocked_by_deadline" => read!(Blocked),
                    other => panic!("no such step {other}"),
                }
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct Noop;

    #[horsies::task]
    impl BlockingTask for Noop {
        const NAME: &'static str = "dur06_noop";
        type Input = StepIn;
        type Output = Value;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(_attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
            Ok(Value { name: value.name })
        }
    }

    pub struct Raises;

    #[horsies::task]
    impl BlockingTask for Raises {
        const NAME: &'static str = "dur06_raises";
        type Input = StepIn;
        type Output = Value;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            panic!("the body raised");
        }
    }

    pub struct WrongType;

    #[horsies::task]
    impl BlockingTask for WrongType {
        const NAME: &'static str = "dur06_wrong_type";
        type Input = StepIn;
        type Output = Unencodable;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: StepIn,
        ) -> Result<Unencodable, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            Ok(Unencodable)
        }
    }

    pub struct UnencodableTask;

    #[horsies::task]
    impl BlockingTask for UnencodableTask {
        const NAME: &'static str = "dur06_unencodable";
        type Input = StepIn;
        type Output = Unencodable;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: StepIn,
        ) -> Result<Unencodable, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            Ok(Unencodable)
        }
    }

    pub struct ReturnsNone;

    #[horsies::task]
    impl BlockingTask for ReturnsNone {
        const NAME: &'static str = "dur06_returns_none";
        type Input = StepIn;
        type Output = Value;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            Ok(Value { name: value.name })
        }
    }

    pub struct TimesOut;

    #[horsies::task]
    impl BlockingTask for TimesOut {
        const NAME: &'static str = "dur06_times_out";
        type Input = StepIn;
        type Output = Value;
        type Error = Flaky;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, STEP_TIMEOUT).retry(other_retry())
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<Flaky>> {
            start_only_blocking(&value.name, "step", &attempt);
            std::thread::sleep(OVERRUN);
            Ok(Value { name: value.name })
        }
    }

    pub struct TooLarge;

    #[horsies::task]
    impl BlockingTask for TooLarge {
        const NAME: &'static str = "dur06_too_large";
        type Input = StepIn;
        type Output = String;
        type Error = Flaky;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(too_large_retry())
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<String, AttemptStop<Flaky>> {
            start_only_blocking(&value.name, "step", &attempt);
            Ok("x".repeat(OVERSIZE_CHARS))
        }
    }

    pub struct DropsRefusal;

    #[horsies::task]
    impl BlockingTask for DropsRefusal {
        const NAME: &'static str = "dur06_drops_refusal";
        type Input = StepIn;
        type Output = Value;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            let _outcome = attempt.app().send(
                Noop::call(StepIn {
                    name: "noop".to_owned(),
                })
                .priority(INVALID_PRIORITY),
            );
            Ok(Value { name: value.name })
        }
    }

    pub struct ReturnsRefusal;

    #[horsies::task]
    impl BlockingTask for ReturnsRefusal {
        const NAME: &'static str = "dur06_returns_refusal";
        type Input = StepIn;
        type Output = Value;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<NoError>> {
            start_only_blocking(&value.name, "step", &attempt);
            match attempt.app().send(
                Noop::call(StepIn {
                    name: "noop".to_owned(),
                })
                .priority(INVALID_PRIORITY),
            ) {
                SendOutcome::Sent(_) => Ok(Value { name: value.name }),
                SendOutcome::NotSent(reason) => Err(reason.into()),
                SendOutcome::MaybeSent(other) => panic!("unexpected send outcome {other:?}"),
            }
        }
    }

    pub struct Exhausts;

    #[horsies::task]
    impl BlockingTask for Exhausts {
        const NAME: &'static str = "dur06_exhausts";
        type Input = StepIn;
        type Output = Value;
        type Error = Flaky;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(exhaust_retry())
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<Flaky>> {
            start_only_blocking(&value.name, "step", &attempt);
            Err(Flaky::Flaky {
                attempt: attempt.number(),
            }
            .into())
        }
    }

    pub struct Blocked;

    #[horsies::task]
    impl BlockingTask for Blocked {
        const NAME: &'static str = "dur06_blocked";
        type Input = StepIn;
        type Output = Value;
        type Error = Late;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(blocked_retry())
        }

        fn run(attempt: blocking::Attempt, value: StepIn) -> Result<Value, AttemptStop<Late>> {
            start_only_blocking(&value.name, "step", &attempt);
            Err(Late::Late {
                attempt: attempt.number(),
            }
            .into())
        }
    }

    pub struct FailureCatalogue;

    #[horsies::workflow]
    impl BlockingDurableFunction for FailureCatalogue {
        const NAME: &'static str = "dur06_failure_catalogue";
        const VERSION: u16 = 1;
        type Input = CatalogueIn;
        type Output = Catalogue;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: CatalogueIn,
        ) -> Result<Catalogue, RunStop<NoError>> {
            let mut ends = Vec::new();
            for name in value.names {
                let input = StepIn { name: name.clone() };
                let text = match name.as_str() {
                    "raises" => describe(&ctx.run_step(Raises::step_call(input))),
                    "wrong_type" => describe(&ctx.run_step(WrongType::step_call(input))),
                    "unencodable" => describe(&ctx.run_step(UnencodableTask::step_call(input))),
                    "returns_none" => describe(&ctx.run_step(ReturnsNone::step_call(input))),
                    "times_out" => describe(&ctx.run_step(TimesOut::step_call(input))),
                    "too_large" => describe(&ctx.run_step(TooLarge::step_call(input))),
                    "drops_refusal" => describe(&ctx.run_step(DropsRefusal::step_call(input))),
                    "returns_refusal" => describe(&ctx.run_step(ReturnsRefusal::step_call(input))),
                    "exhausts" => describe(&ctx.run_step(Exhausts::step_call(input))),
                    "blocked_by_deadline" => describe(
                        &ctx.run_step(
                            Blocked::step_call(input)
                                .start_by(StartBy::EveryAttempt(BLOCKED_DEADLINE)),
                        ),
                    ),
                    unknown => panic!("no such step {unknown}"),
                };
                ends.push(text);
            }
            Ok(Catalogue { ends })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Noop>()
            .blocking_task::<Raises>()
            .blocking_task::<WrongType>()
            .blocking_task::<UnencodableTask>()
            .blocking_task::<ReturnsNone>()
            .blocking_task::<TimesOut>()
            .blocking_task::<TooLarge>()
            .blocking_task::<DropsRefusal>()
            .blocking_task::<ReturnsRefusal>()
            .blocking_task::<Exhausts>()
            .blocking_task::<Blocked>()
            .blocking_durable_function::<FailureCatalogue>()
            .cluster(Cluster::new().stored_value_limit_bytes(STORED_VALUE_LIMIT_BYTES))
    }

    pub fn catalogue_call(
        value: CatalogueIn,
    ) -> DurableFunctionCall<CatalogueIn, Catalogue, NoError> {
        FailureCatalogue::call(value)
    }

    pub async fn step_outcome_text(
        app: &Client,
        run: &CatalogueRef,
        number: u32,
        name: &str,
    ) -> String {
        macro_rules! read {
            ($task:ident) => {{
                let state = app
                    .step(run, number, $task::definition())
                    .await
                    .unwrap_or_else(|reason| panic!("step {name}: {reason}"));
                assert!(
                    matches!(state.facts, StepFacts::Ended(_)),
                    "{name}: step facts {}",
                    state.facts
                );
                match &state.outcome {
                    Some(outcome) => describe(outcome),
                    None => panic!("{name}: step has no outcome"),
                }
            }};
        }
        match name {
            "raises" => read!(Raises),
            "wrong_type" => read!(WrongType),
            "unencodable" => read!(UnencodableTask),
            "returns_none" => read!(ReturnsNone),
            "times_out" => read!(TimesOut),
            "too_large" => read!(TooLarge),
            "drops_refusal" => read!(DropsRefusal),
            "returns_refusal" => read!(ReturnsRefusal),
            "exhausts" => read!(Exhausts),
            "blocked_by_deadline" => read!(Blocked),
            other => panic!("no such step {other}"),
        }
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    let spec = || SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(format!("dur06-{}", mode.name()))
        .isolated(IsolatedProcesses::new(ISOLATED_PROCESSES))
        .shared_async(SharedAsyncProcesses::new(spec()))
        .shared_thread(SharedThreadProcesses::new(spec()))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn catalogue_call(
    mode: Mode,
    input: CatalogueIn,
) -> DurableFunctionCall<CatalogueIn, Catalogue, NoError> {
    match mode {
        Mode::Isolated => isolated::catalogue_call(input),
        Mode::SharedAsync => shared_async::catalogue_call(input),
        Mode::SharedThread => shared_thread::catalogue_call(input),
    }
}

pub type CatalogueRef = DurableRunRef<CatalogueIn, Catalogue, NoError>;

pub fn catalogue_ref(id: horsies::WorkflowRunId) -> CatalogueRef {
    isolated::FailureCatalogue::ref_of(id)
}

pub async fn step_outcome_text(
    mode: Mode,
    app: &Client,
    run: &CatalogueRef,
    number: u32,
    name: &str,
) -> String {
    match mode {
        Mode::Isolated => isolated::step_outcome_text(app, run, number, name).await,
        Mode::SharedAsync => shared_async::step_outcome_text(app, run, number, name).await,
        Mode::SharedThread => shared_thread::step_outcome_text(app, run, number, name).await,
    }
}

pub fn task_ref(
    name: &str,
    id: horsies::TaskRunId,
) -> TaskRunRef<serde_json::Value, serde_json::Value, serde_json::Value> {
    let task_name = match name {
        "raises" => "dur06_raises",
        "wrong_type" => "dur06_wrong_type",
        "unencodable" => "dur06_unencodable",
        "returns_none" => "dur06_returns_none",
        "times_out" => "dur06_times_out",
        "too_large" => "dur06_too_large",
        "drops_refusal" => "dur06_drops_refusal",
        "returns_refusal" => "dur06_returns_refusal",
        "exhausts" => "dur06_exhausts",
        "blocked_by_deadline" => "dur06_blocked",
        other => panic!("the catalogue has no step {other}"),
    };
    let wire = serde_json::json!({
        "id": id.to_string(),
        "task_name": task_name,
    });
    serde_json::from_value(wire).expect("a task run ref")
}
