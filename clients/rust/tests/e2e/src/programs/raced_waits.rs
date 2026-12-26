//! Scenario DUR-03, the other members of a first wait: they are stopped, or they go on.
//!
//! Durable `race(RaceIn)` starts the step `slow`, then waits for `slow` or the signal `DECIDED`: with
//! `wait_first_and_stop_others` or with `wait_first`, by the `others` of its input. After the wait it runs the step
//! `follow`, and returns the answer of the wait as text.
//!
//! - `slow` stands at the gate `slow:<label>` and then applies its effect. When it is asked to stop at the gate, it
//!   applies the effect `saw_stop` with the key `<label>:<cause>`, stands at the gate `wind_down:<label>`, and ends
//!   without its own effect. So the time between its stop request and its end is as long as the scenario needs it.
//! - `follow` stands at the gate `follow:<label>`. Its start shows that the body went on after the wait. It retries a
//!   process loss, and `slow` does too: only the stop keeps a lost attempt of `slow` from a retry.

use std::convert::Infallible;
use std::fmt::Debug;
use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, DefinitionRef, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, FirstOf2, NoError, RunStop, Signal,
    SignalReceived, StopRequestAnswer, StopRequested, Task, TaskRunId, TaskRunRef, TaskSpec,
    Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, GateTimedOut, LedgerError, StoppableGateAnswer};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, apply_blocking, effect_core,
    effect_core_blocking, loss_retry, mixed_worker, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::programs::reviews::{Done, Label, gate_name, stop_cause_text};
use crate::selection::Mode;

pub const SLOW: &str = "slow";
pub const FOLLOW: &str = "follow";
pub const SAW_STOP: &str = "saw_stop";
pub const WIND_DOWN: &str = "wind_down";

/// The bound of a wait that its time must end: long enough for the claim and the start of `slow` before it.
pub const SHORT_WINDOW: Duration = Duration::from_secs(10);

/// The bound of a wait that the signal must end: far above the run time of the scenario.
const FAR_WINDOW: Duration = Duration::from_secs(10 * 60);

/// The cancel grace of `slow` on an async or an isolated seat: above the time that a scenario holds its wind-down, so
/// that the body ends by itself. A thread seat takes no grace.
const WIND_DOWN_GRACE: Duration = Duration::from_secs(60);

const ISOLATED_PROCESSES: u32 = 4;

pub const DECIDED: Signal<Decided, Infallible> = Signal::new("dur03_decided", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decided {
    pub choice: String,
}

/// What ends the wait of `race`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EndsBy {
    Signal,
    Time,
}

impl EndsBy {
    fn window(self) -> Duration {
        match self {
            EndsBy::Signal => FAR_WINDOW,
            EndsBy::Time => SHORT_WINDOW,
        }
    }
}

/// What the wait of `race` does with the members that did not come first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Others {
    LetRun,
    Stop,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaceIn {
    pub label: String,
    pub ends_by: EndsBy,
    pub others: Others,
}

impl RaceIn {
    fn label(&self) -> Label {
        Label {
            label: self.label.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Raced {
    pub answer: String,
}

fn answer_text<S: Debug>(answer: FirstOf2<S, SignalReceived<Decided, Infallible>>) -> String {
    match answer {
        FirstOf2::First(outcome) => format!("SLOW {outcome:?}"),
        FirstOf2::Second(received) => format!("SIGNAL {}", received.payload.choice),
        FirstOf2::TimeReached(_) => "TIME".to_owned(),
    }
}

/// What the slow body does after its gate.
enum AtSlowGate {
    Open,
    AskedToStop(StopRequested),
}

fn at_slow_gate(
    answer: Result<StoppableGateAnswer, LedgerError>,
    request: StopRequestAnswer,
) -> AtSlowGate {
    match (answer, request) {
        (Ok(StoppableGateAnswer::Open), _) => AtSlowGate::Open,
        (Ok(StoppableGateAnswer::Stopped(_)), StopRequestAnswer::StopRequested(requested)) => {
            AtSlowGate::AskedToStop(requested)
        }
        (Ok(StoppableGateAnswer::Stopped(_)), StopRequestAnswer::NoStopRequest) => {
            panic!("slow: the gate answered a stop, and the attempt has no stop request")
        }
        (Ok(StoppableGateAnswer::TimedOut(GateTimedOut { gate })), _) => {
            panic!("slow: the gate {gate} was never opened")
        }
        (Err(error), _) => panic!("slow: the ledger failed: {error}"),
    }
}

fn stop_seen_key(label: &str, requested: &StopRequested) -> String {
    format!("{label}:{}", stop_cause_text(requested.cause))
}

fn done(stage: &str, label: String) -> Done {
    Done {
        stage: stage.to_owned(),
        label,
    }
}

async fn slow_body(attempt: &Attempt, label: String) -> Result<Done, AttemptStop<NoError>> {
    start_only(SLOW, &label, attempt).await;
    let stopped = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
    let answer = ledger::wait_gate_or_stop(&gate_name(SLOW, &label), stopped).await;
    match at_slow_gate(answer, attempt.stop_request()) {
        AtSlowGate::Open => {
            apply(SLOW, &label, attempt).await;
            Ok(done(SLOW, label))
        }
        AtSlowGate::AskedToStop(requested) => {
            apply(SAW_STOP, &stop_seen_key(&label, &requested), attempt).await;
            wait_at_gate(WIND_DOWN, &label, &gate_name(WIND_DOWN, &label)).await;
            Err(requested.into())
        }
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Slow;

            #[horsies::task]
            impl Task for Slow {
                const NAME: &'static str = "dur03_slow";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .retry(loss_retry())
                        .cancel_grace(WIND_DOWN_GRACE)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    slow_body(&attempt, value.label).await
                }
            }

            pub struct Follow;

            #[horsies::task]
            impl Task for Follow {
                const NAME: &'static str = "dur03_follow";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    let gate = gate_name(FOLLOW, &value.label);
                    effect_core(FOLLOW, &value.label, &attempt, Some(&gate)).await;
                    Ok(done(FOLLOW, value.label))
                }
            }

            pub struct Race;

            #[horsies::workflow]
            impl DurableFunction for Race {
                const NAME: &'static str = "dur03_race";
                const VERSION: u16 = 1;
                type Input = RaceIn;
                type Output = Raced;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(DECIDED)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: RaceIn,
                ) -> Result<Raced, RunStop<NoError>> {
                    let step = ctx.start_step(Slow::step_call(value.label())).await;
                    let members = (step, DECIDED.arrival());
                    let until = value.ends_by.window();
                    let answer = match value.others {
                        Others::LetRun => ctx.wait_first(members, until).await,
                        Others::Stop => ctx.wait_first_and_stop_others(members, until).await,
                    };
                    let _followed: Done = ctx.run_step(Follow::step_call(value.label())).await?;
                    Ok(Raced {
                        answer: answer_text(answer),
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Slow>()
                    .task::<Follow>()
                    .durable_function::<Race>()
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct Slow;

    #[horsies::task]
    impl BlockingTask for Slow {
        const NAME: &'static str = "dur03_slow";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
            let label = value.label;
            start_only_blocking(SLOW, &label, &attempt);
            let stopped = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
            let answer = ledger::wait_gate_or_stop_blocking(&gate_name(SLOW, &label), stopped);
            match at_slow_gate(answer, attempt.stop_request()) {
                AtSlowGate::Open => {
                    apply_blocking(SLOW, &label, &attempt);
                    Ok(done(SLOW, label))
                }
                AtSlowGate::AskedToStop(requested) => {
                    apply_blocking(SAW_STOP, &stop_seen_key(&label, &requested), &attempt);
                    wait_at_gate_blocking(WIND_DOWN, &label, &gate_name(WIND_DOWN, &label));
                    Err(requested.into())
                }
            }
        }
    }

    pub struct Follow;

    #[horsies::task]
    impl BlockingTask for Follow {
        const NAME: &'static str = "dur03_follow";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(attempt: blocking::Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
            let gate = gate_name(FOLLOW, &value.label);
            effect_core_blocking(FOLLOW, &value.label, &attempt, Some(&gate));
            Ok(done(FOLLOW, value.label))
        }
    }

    pub struct Race;

    #[horsies::workflow]
    impl BlockingDurableFunction for Race {
        const NAME: &'static str = "dur03_race";
        const VERSION: u16 = 1;
        type Input = RaceIn;
        type Output = Raced;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(DECIDED)
        }

        fn run(ctx: blocking::WorkflowContext, value: RaceIn) -> Result<Raced, RunStop<NoError>> {
            let step = ctx.start_step(Slow::step_call(value.label()));
            let members = (step, DECIDED.arrival());
            let until = value.ends_by.window();
            let answer = match value.others {
                Others::LetRun => ctx.wait_first(members, until),
                Others::Stop => ctx.wait_first_and_stop_others(members, until),
            };
            let _followed: Done = ctx.run_step(Follow::step_call(value.label()))?;
            Ok(Raced {
                answer: answer_text(answer),
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Slow>()
            .blocking_task::<Follow>()
            .blocking_durable_function::<Race>()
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
    mixed_worker(&format!("dur03-raced-{}", mode.name()), ISOLATED_PROCESSES)
}

pub type RaceRef = DurableRunRef<RaceIn, Raced, NoError>;
pub type StepRef = TaskRunRef<Label, Done, NoError>;

pub fn race_call(mode: Mode, input: RaceIn) -> DurableFunctionCall<RaceIn, Raced, NoError> {
    match mode {
        Mode::Isolated => isolated::Race::call(input),
        Mode::SharedAsync => shared_async::Race::call(input),
        Mode::SharedThread => shared_thread::Race::call(input),
    }
}

pub fn slow_definition() -> DefinitionRef<StepRef> {
    isolated::Slow::definition()
}

pub fn slow_ref(id: TaskRunId) -> StepRef {
    isolated::Slow::ref_of(id)
}

pub fn follow_ref(id: TaskRunId) -> StepRef {
    isolated::Follow::ref_of(id)
}
