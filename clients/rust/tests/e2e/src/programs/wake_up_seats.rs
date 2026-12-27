//! Scenario MOD-05, the seat of a wake-up: durable functions that tell where their code runs.
//!
//! - `tell_seats_<mode>`, one for each seat mode, records the process of its code, sleeps past its linger, and records the
//!   process of the next wake-up.
//! - `block_a_seat` is a blocking durable function on shared seats. It records the seat of its code and runs the inline
//!   step `stand_still`, which blocks its thread at the gate `wake_up_seats_stand_still`.
//!
//! The worker has children of the three modes: `ISOLATED_CHILDREN` isolated ones, one shared async one and one shared
//! thread one, each shared one with `SHARED_SEATS` seats.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, InvalidCall, IsolatedProcesses, NoError, RunStop, SharedAsyncProcesses,
    SharedThreadProcesses, Worker, WorkflowContext, WorkflowPolicy, sets::RecordedValueInvalid,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::shared_spec;
use crate::programs::common::WORKFLOW_DEADLINE;
use crate::selection::Mode;

pub const ISOLATED_CHILDREN: u32 = 2;
pub const SHARED_SEATS: u32 = 2;

/// The child processes of the worker: the isolated ones, the shared async one and the shared thread one.
pub const CHILDREN: u32 = ISOLATED_CHILDREN + 2;

pub const STAND_STILL_GATE: &str = "wake_up_seats_stand_still";

/// Far above the time that a scenario keeps the threads blocked: the two scenarios of this program take 24 s together
/// (Python client, 16 cores, three test processes at once).
pub const STAND_STILL_TIMEOUT: Duration = Duration::from_secs(4 * 60);

/// Above `STAND_STILL_TIMEOUT`: the check asks it of every inline step (`InlineStepTimeoutNotBelowWakeUpTimeLimit`).
pub const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(5 * 60);

/// A sleep suspends the wake-up; the end of the sleep begins the next one.
pub const SLEEP: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatIn {
    pub key: String,
}

/// The process that ran each of the two wake-ups of a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PidsOfWakeUps {
    pub first: u32,
    pub second: u32,
}

/// The process and the thread that ran code of a blocking durable function.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seat {
    pub pid: u32,
    /// The identity of the thread in its process (the text of its `std::thread::ThreadId`).
    pub thread: String,
    pub thread_drives_async_code: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stood {
    pub key: String,
}

fn pid_here() -> u32 {
    std::process::id()
}

/// Whether the thread of the caller drives async code: tokio refuses, by a panic, to run a second runtime there.
fn drives_async_code() -> bool {
    std::panic::catch_unwind(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime with no driver starts")
            .block_on(async {});
    })
    .is_err()
}

/// The seat of a caller in blocking code.
fn seat_here() -> Seat {
    Seat {
        pid: pid_here(),
        thread: format!("{:?}", std::thread::current().id()),
        thread_drives_async_code: drives_async_code(),
    }
}

fn recorded<V>(outcome: Result<V, InvalidCall<RecordedValueInvalid>>) -> V {
    match outcome {
        Ok(value) => value,
        Err(refused) => panic!("the seat was not recorded: {refused:?}"),
    }
}

macro_rules! tell_seats {
    ($struct:ident, $name:literal, $execution:expr) => {
        pub struct $struct;

        #[perennial::workflow]
        impl DurableFunction for $struct {
            const NAME: &'static str = $name;
            const VERSION: u16 = 1;
            type Input = SeatIn;
            type Output = PidsOfWakeUps;
            type Error = NoError;

            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
            }

            async fn run(
                ctx: WorkflowContext,
                _value: SeatIn,
            ) -> Result<PidsOfWakeUps, RunStop<NoError>> {
                let first = recorded(ctx.record(pid_here).await);
                ctx.sleep(SLEEP).await;
                let second = recorded(ctx.record(pid_here).await);
                Ok(PidsOfWakeUps { first, second })
            }
        }
    };
}

tell_seats!(
    TellSeatsIsolated,
    "wake_up_seats_tell_isolated",
    Execution::Isolated
);
tell_seats!(
    TellSeatsSharedAsync,
    "wake_up_seats_tell_shared_async",
    Execution::Shared
);

pub struct TellSeatsSharedThread;

#[perennial::workflow]
impl BlockingDurableFunction for TellSeatsSharedThread {
    const NAME: &'static str = "wake_up_seats_tell_shared_thread";
    const VERSION: u16 = 1;
    type Input = SeatIn;
    type Output = PidsOfWakeUps;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    fn run(
        ctx: blocking::WorkflowContext,
        _value: SeatIn,
    ) -> Result<PidsOfWakeUps, RunStop<NoError>> {
        let first = recorded(ctx.record(pid_here));
        ctx.sleep(SLEEP);
        let second = recorded(ctx.record(pid_here));
        Ok(PidsOfWakeUps { first, second })
    }
}

blocking_effect_task!(
    StandStill,
    name = "wake_up_seats_stand_still",
    input = SeatIn,
    output = Stood,
    body = "stand_still",
    key = |input: &SeatIn| input.key.clone(),
    result = |input: SeatIn| Stood { key: input.key },
    gate = Some(STAND_STILL_GATE),
    spec = BlockingTaskSpec::new(Execution::Shared, STAND_STILL_TIMEOUT),
);

pub struct BlockASeat;

#[perennial::workflow]
impl BlockingDurableFunction for BlockASeat {
    const NAME: &'static str = "wake_up_seats_block_a_seat";
    const VERSION: u16 = 1;
    type Input = SeatIn;
    type Output = Seat;
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    fn run(ctx: blocking::WorkflowContext, value: SeatIn) -> Result<Seat, RunStop<NoError>> {
        // The seat is read before the context call: a blocking call drives its own future on this thread.
        let here = seat_here();
        let seat = recorded(ctx.record(move || here));
        match ctx.run_inline_step(StandStill::inline_call(value)) {
            Ok(_stood) => Ok(seat),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .blocking_task::<StandStill>()
        .durable_function::<TellSeatsIsolated>()
        .durable_function::<TellSeatsSharedAsync>()
        .blocking_durable_function::<TellSeatsSharedThread>()
        .blocking_durable_function::<BlockASeat>()
}

/// A worker with child processes of the three modes.
pub fn worker() -> Worker {
    let seats = shared_spec(1, SHARED_SEATS, MAX_DRAIN_TIME);
    Worker::new("wake-up-seats-mixed")
        .isolated(IsolatedProcesses::new(ISOLATED_CHILDREN))
        .shared_async(SharedAsyncProcesses::new(seats))
        .shared_thread(SharedThreadProcesses::new(seats))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT).wake_up_time_limit(WAKE_UP_TIME_LIMIT))
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

/// A run of the durable function of `mode` that tells the processes of its wake-ups.
pub fn tell_seats_call(mode: Mode) -> DurableFunctionCall<SeatIn, PidsOfWakeUps, NoError> {
    let input = SeatIn {
        key: mode.name().to_owned(),
    };
    match mode {
        Mode::Isolated => TellSeatsIsolated::call(input),
        Mode::SharedAsync => TellSeatsSharedAsync::call(input),
        Mode::SharedThread => TellSeatsSharedThread::call(input),
    }
}

pub fn block_a_seat_call(key: &str) -> DurableFunctionCall<SeatIn, Seat, NoError> {
    BlockASeat::call(SeatIn {
        key: key.to_owned(),
    })
}
