//! Scenario DUR-01: a courier desk waits for events outside its run, each wait with an `until` bound.
//!
//! Durable `desk(DeskIn)` waits twice: first with `SHORT_BOUND`, then with `FAR_BOUND`, and returns the answer of each
//! wait as text. `awaited` names the event of the first wait:
//! - Signal: the signal `CALL`;
//! - EndRequest: the end request of the run. The open step `stand` is a second member of each wait; its body stands at
//!   the gate `STAND_GATE` until the run stops it at its return;
//! - PublishedValue: a value of `POSITION` of the task `courier`, which the desk sends. The courier stands at the gate
//!   `COURIER_GATE` before it publishes.
//!
//! Nothing comes before the test sends it or opens the gate, so only its bound can end the first wait. The second wait is
//! for the same event, but the `PublishedValue` desk waits for the signal `CALL`: a worker looks for the changes of other
//! runs only in its recovery turn (every 30 s, `check_interval_micros` of `core/model/src/core/config/recovery.rs`), and that
//! delay says nothing about a bound.
//!
//! The task `Tick` does nothing: the test sends it while the first waits run, because its notice starts a claim pass of
//! the worker. It runs on a shared async seat in every mode, so it takes no isolated process and no thread seat from the
//! desks.

use std::fmt::{self, Debug};
use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, BoundedWaitAnswer, ChangeOf, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndRequest, Execution, NoError,
    PublishedValue, RunStop, Seen, Signal, SignalReceived, StopRequestAnswer, Task, TaskRunId,
    TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy, wait_first,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, LedgerError, StoppableGateAnswer};
use crate::liveness::WAKE_UP_CRASH_LIMIT;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, mixed_worker, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

/// The bound of the first wait. It is above the linger time of a worker that names none (2 s,
/// `DEFAULT_WAKE_UP_LINGER_MICROS` of `core/model/src/core/defaults.rs`), so the wake-up of the desk with an open step ends
/// before the bound.
pub const SHORT_BOUND: Duration = Duration::from_secs(3);

/// A linger time (0 to 60 s by the configuration) that is far above the first bound and the time to the next claim.
pub const LONG_LINGER: Duration = Duration::from_secs(20);

/// The bound of the second wait: far above the time that the test takes to send the event.
pub const FAR_BOUND: Duration = Duration::from_secs(10 * 60);

pub const COURIER_GATE: &str = "courier";
pub const STAND_GATE: &str = "stand";

/// A process for each body that can run at once: three desks, the courier, the open step and a tick. A shared process
/// has `SEATS_PER_SHARED_PROCESS` seats, which is more.
pub const ISOLATED_PROCESSES: u32 = 6;

pub const POSITION: PublishedValue<i64> = PublishedValue::new("dur01_courier_position");
pub const CALL: Signal<Call, std::convert::Infallible> = Signal::new("dur01_call", 1);

/// The event outside its run that a desk waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Awaited {
    Signal,
    EndRequest,
    PublishedValue,
}

impl Awaited {
    pub const ALL: [Awaited; 3] = [
        Awaited::Signal,
        Awaited::EndRequest,
        Awaited::PublishedValue,
    ];
}

impl fmt::Display for Awaited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Awaited::Signal => "SIGNAL",
            Awaited::EndRequest => "END_REQUEST",
            Awaited::PublishedValue => "PUBLISHED_VALUE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Call {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskIn {
    pub awaited: Awaited,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskOut {
    pub awaited: Awaited,
    pub first_wait: String,
    pub second_wait: String,
}

/// The desk that sent a courier or opened a step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfDesk {
    pub desk: String,
}

/// The text of a wait that its bound ended.
pub const TIME_REACHED: &str = "TIME_REACHED";

/// The text of a wait that an end request ended.
const END_REQUESTED: &str = "END_REQUESTED";

fn call_text(answer: BoundedWaitAnswer<SignalReceived<Call, std::convert::Infallible>>) -> String {
    match answer {
        BoundedWaitAnswer::Member(received) => format!("CALL {}", received.payload.note),
        BoundedWaitAnswer::TimeReached(_) => TIME_REACHED.to_owned(),
    }
}

fn position_text<R: Debug>(answer: BoundedWaitAnswer<Result<Seen<i64>, R>>) -> String {
    match answer {
        BoundedWaitAnswer::Member(Ok(seen)) => format!("POSITION {}", seen.value),
        BoundedWaitAnswer::Member(Err(refused)) => format!("REFUSED {refused:?}"),
        BoundedWaitAnswer::TimeReached(_) => TIME_REACHED.to_owned(),
    }
}

/// The answer of the gate of `stand`: open and stopped both end its body; a gate that stays closed fails it.
fn check_stand_gate(answer: Result<StoppableGateAnswer, LedgerError>) {
    match answer {
        Ok(StoppableGateAnswer::Open | StoppableGateAnswer::Stopped(_)) => {}
        Ok(StoppableGateAnswer::TimedOut(closed)) => {
            panic!("stand: the gate {} was never opened", closed.gate)
        }
        Err(error) => panic!("stand: the ledger failed: {error}"),
    }
}

pub struct Tick;

#[perennial::task]
impl Task for Tick {
    const NAME: &'static str = "dur01_tick";
    type Input = OfDesk;
    type Output = OfDesk;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: OfDesk) -> Result<OfDesk, AttemptStop<NoError>> {
        Ok(value)
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Stand;

            #[perennial::task]
            impl Task for Stand {
                const NAME: &'static str = "dur01_stand";
                type Input = OfDesk;
                type Output = OfDesk;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: OfDesk,
                ) -> Result<OfDesk, AttemptStop<NoError>> {
                    let stopped =
                        || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
                    check_stand_gate(ledger::wait_gate_or_stop(STAND_GATE, stopped).await);
                    Ok(value)
                }
            }

            pub struct Courier;

            #[perennial::task]
            impl Task for Courier {
                const NAME: &'static str = "dur01_courier";
                type Input = OfDesk;
                type Output = OfDesk;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).publish(POSITION)
                }

                async fn run(
                    attempt: Attempt,
                    value: OfDesk,
                ) -> Result<OfDesk, AttemptStop<NoError>> {
                    wait_at_gate("courier", &value.desk, COURIER_GATE).await;
                    attempt.publish(POSITION, 1).await;
                    Ok(value)
                }
            }

            pub struct Desk;

            #[perennial::workflow]
            impl DurableFunction for Desk {
                const NAME: &'static str = "dur01_desk";
                const VERSION: u16 = 1;
                type Input = DeskIn;
                type Output = DeskOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(CALL)
                        .other_target(Courier::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: DeskIn,
                ) -> Result<DeskOut, RunStop<NoError>> {
                    let awaited = value.awaited;
                    let of_desk = OfDesk {
                        desk: awaited.to_string(),
                    };
                    let (first_wait, second_wait) = match awaited {
                        Awaited::Signal => {
                            let first = ctx.wait(CALL.arrival(), SHORT_BOUND).await;
                            let second = ctx.wait(CALL.arrival(), FAR_BOUND).await;
                            (call_text(first), call_text(second))
                        }
                        Awaited::EndRequest => {
                            let stand = ctx.start_step(Stand::step_call(of_desk)).await;
                            let first = wait_first!(ctx, until = SHORT_BOUND, {
                                _requested = EndRequest::arrival() => END_REQUESTED.to_owned(),
                                stood = stand.clone() => format!("STAND {stood:?}"),
                                timeout => TIME_REACHED.to_owned(),
                            });
                            let second = wait_first!(ctx, until = FAR_BOUND, {
                                _requested = EndRequest::arrival() => END_REQUESTED.to_owned(),
                                stood = stand => format!("STAND {stood:?}"),
                                timeout => TIME_REACHED.to_owned(),
                            });
                            (first, second)
                        }
                        Awaited::PublishedValue => {
                            let courier = ctx
                                .send(Courier::call(of_desk))
                                .await
                                .unwrap_or_else(|reason| panic!("send refused: {reason:?}"))
                                .run;
                            let first = ctx
                                .wait(ChangeOf::published(&courier, POSITION), SHORT_BOUND)
                                .await;
                            let second = ctx.wait(CALL.arrival(), FAR_BOUND).await;
                            (position_text(first), call_text(second))
                        }
                    };
                    Ok(DeskOut {
                        awaited,
                        first_wait,
                        second_wait,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Stand>()
                    .task::<Courier>()
                    .task::<Tick>()
                    .durable_function::<Desk>()
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct Stand;

    #[perennial::task]
    impl BlockingTask for Stand {
        const NAME: &'static str = "dur01_stand";
        type Input = OfDesk;
        type Output = OfDesk;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: OfDesk) -> Result<OfDesk, AttemptStop<NoError>> {
            let stopped = || matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_));
            check_stand_gate(ledger::wait_gate_or_stop_blocking(STAND_GATE, stopped));
            Ok(value)
        }
    }

    pub struct Courier;

    #[perennial::task]
    impl BlockingTask for Courier {
        const NAME: &'static str = "dur01_courier";
        type Input = OfDesk;
        type Output = OfDesk;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).publish(POSITION)
        }

        fn run(attempt: blocking::Attempt, value: OfDesk) -> Result<OfDesk, AttemptStop<NoError>> {
            wait_at_gate_blocking("courier", &value.desk, COURIER_GATE);
            attempt.publish(POSITION, 1);
            Ok(value)
        }
    }

    pub struct Desk;

    #[perennial::workflow]
    impl BlockingDurableFunction for Desk {
        const NAME: &'static str = "dur01_desk";
        const VERSION: u16 = 1;
        type Input = DeskIn;
        type Output = DeskOut;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .signal(CALL)
                .other_target(Courier::definition())
        }

        fn run(ctx: blocking::WorkflowContext, value: DeskIn) -> Result<DeskOut, RunStop<NoError>> {
            let awaited = value.awaited;
            let of_desk = OfDesk {
                desk: awaited.to_string(),
            };
            let (first_wait, second_wait) = match awaited {
                Awaited::Signal => {
                    let first = ctx.wait(CALL.arrival(), SHORT_BOUND);
                    let second = ctx.wait(CALL.arrival(), FAR_BOUND);
                    (call_text(first), call_text(second))
                }
                Awaited::EndRequest => {
                    let stand = ctx.start_step(Stand::step_call(of_desk));
                    let first = blocking::wait_first!(ctx, until = SHORT_BOUND, {
                        _requested = EndRequest::arrival() => END_REQUESTED.to_owned(),
                        stood = stand.clone() => format!("STAND {stood:?}"),
                        timeout => TIME_REACHED.to_owned(),
                    });
                    let second = blocking::wait_first!(ctx, until = FAR_BOUND, {
                        _requested = EndRequest::arrival() => END_REQUESTED.to_owned(),
                        stood = stand => format!("STAND {stood:?}"),
                        timeout => TIME_REACHED.to_owned(),
                    });
                    (first, second)
                }
                Awaited::PublishedValue => {
                    let courier = ctx
                        .send(Courier::call(of_desk))
                        .unwrap_or_else(|reason| panic!("send refused: {reason:?}"))
                        .run;
                    let first = ctx.wait(ChangeOf::published(&courier, POSITION), SHORT_BOUND);
                    let second = ctx.wait(CALL.arrival(), FAR_BOUND);
                    (position_text(first), call_text(second))
                }
            };
            Ok(DeskOut {
                awaited,
                first_wait,
                second_wait,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Stand>()
            .blocking_task::<Courier>()
            .task::<Tick>()
            .blocking_durable_function::<Desk>()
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
    mixed_worker(&format!("dur01-bounds-{}", mode.name()), ISOLATED_PROCESSES)
}

/// The same worker with wake-ups that linger for `LONG_LINGER`.
pub fn long_linger_worker(mode: Mode) -> Worker {
    mixed_worker(
        &format!("dur01-long-linger-{}", mode.name()),
        ISOLATED_PROCESSES,
    )
    .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT).linger(LONG_LINGER))
}

pub type DeskRef = DurableRunRef<DeskIn, DeskOut, NoError>;
pub type CourierRef = TaskRunRef<OfDesk, OfDesk, NoError>;

pub fn desk_call(mode: Mode, input: DeskIn) -> DurableFunctionCall<DeskIn, DeskOut, NoError> {
    match mode {
        Mode::Isolated => isolated::Desk::call(input),
        Mode::SharedAsync => shared_async::Desk::call(input),
        Mode::SharedThread => shared_thread::Desk::call(input),
    }
}

pub fn courier_ref(id: TaskRunId) -> CourierRef {
    isolated::Courier::ref_of(id)
}
