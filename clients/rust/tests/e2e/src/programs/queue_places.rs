//! Scenario QUE-01, the places of a capped queue, and the queue of a wake-up.
//!
//! - `hold_place` waits on the queue `CAPPED` (two places). It stands at the gate `queue_places_hold:<key>` and does not
//!   react to a stop request.
//! - `after_capped` waits on the queue `AFTER_CAPPED`, which is claimed after `CAPPED`, and completes at once. When a run
//!   of it has completed, a claim has passed over the runs that waited on `CAPPED` when it was sent.
//! - The durable function `hold_a_place_awake` has its wake-ups on `CAPPED`. It starts two `hold_place` steps, runs the
//!   inline step `stay_awake`, which stands at the gate `queue_places_stay_awake`, and then waits for the two steps.
//! - The durable functions `wait_on_east` and `wait_on_west` have their wake-ups on the queues `EAST` and `WEST`, and wait
//!   for the signal `GO`.
//!
//! The tasks run on isolated seats and the wake-ups on shared async seats. The worker `ClaimsAhead` has one task seat and
//! claims one task ahead of it; the worker `FreeTaskSeats` has `FREE_TASK_SEATS` task seats and claims nothing ahead.
//! They keep the default liveness of perennial: no scenario of this program ends a worker.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, BoundedWaitAnswer, Cap, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution,
    IsolatedProcesses, NoError, OnStopRequest, Queue, RunStop, SharedAsyncProcesses, Signal, Task,
    TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::shared_spec;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core_blocking,
};

pub const CAP: u32 = 2;
pub const FREE_TASK_SEATS: u32 = 4;
pub const WAKE_UP_SEATS: u32 = 4;
pub const STAY_AWAKE_GATE: &str = "queue_places_stay_awake";

/// Far above the time that a scenario keeps the wake-up open: the four scenarios of this program take 43 s together
/// (Python client, 16 cores, three test processes at once).
pub const STAY_AWAKE_TIMEOUT: Duration = Duration::from_secs(4 * 60);

/// Above `STAY_AWAKE_TIMEOUT`: the check asks it of every inline step (`InlineStepTimeoutNotBelowWakeUpTimeLimit`).
pub const WAKE_UP_TIME_LIMIT: Duration = Duration::from_secs(5 * 60);

/// The bound of the wait for `GO`: far above the scenario (see `STAY_AWAKE_TIMEOUT`), so only the signal ends the
/// wait.
pub const GO_WITHIN: Duration = Duration::from_secs(10 * 60);

pub const CAPPED: Queue = Queue::new("queue_places_capped", 1).cap(Cap::AtMost(CAP));
pub const AFTER_CAPPED: Queue = Queue::new("queue_places_after_capped", 90);
pub const EAST: Queue = Queue::new("queue_places_east", 20);
pub const WEST: Queue = Queue::new("queue_places_west", 21);

pub fn hold_gate(key: &str) -> String {
    format!("queue_places_hold:{key}")
}

/// The keys of the two `hold_place` steps of a run of `hold_a_place_awake`.
pub fn awake_step_keys(key: &str) -> [String; 2] {
    [format!("{key}:1"), format!("{key}:2")]
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placed {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub note: String,
}

pub const GO: Signal<Go, Infallible> = Signal::new("queue_places_go", 1);

pub struct HoldPlace;

#[perennial::task]
impl BlockingTask for HoldPlace {
    const NAME: &'static str = "queue_places_hold_place";
    type Input = PlaceIn;
    type Output = Placed;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
            .queue(CAPPED)
            .on_stop_request(OnStopRequest::LeaveToBody)
    }

    fn run(attempt: blocking::Attempt, value: PlaceIn) -> Result<Placed, AttemptStop<NoError>> {
        let gate = hold_gate(&value.key);
        effect_core_blocking("hold_place", &value.key, &attempt, Some(&gate));
        Ok(Placed { key: value.key })
    }
}

async_effect_task!(
    AfterCapped,
    name = "queue_places_after_capped",
    input = PlaceIn,
    output = Placed,
    body = "after_capped",
    key = |input: &PlaceIn| input.key.clone(),
    result = |input: PlaceIn| Placed { key: input.key },
    gate = None,
    spec = TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).queue(AFTER_CAPPED),
);

async_effect_task!(
    StayAwake,
    name = "queue_places_stay_awake",
    input = PlaceIn,
    output = Placed,
    body = "stay_awake",
    key = |input: &PlaceIn| input.key.clone(),
    result = |input: PlaceIn| Placed { key: input.key },
    gate = Some(STAY_AWAKE_GATE),
    spec = TaskSpec::new(Execution::Shared, STAY_AWAKE_TIMEOUT),
);

pub struct HoldAPlaceAwake;

#[perennial::workflow]
impl DurableFunction for HoldAPlaceAwake {
    const NAME: &'static str = "queue_places_hold_a_place_awake";
    const VERSION: u16 = 1;
    type Input = PlaceIn;
    type Output = Placed;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).queue(CAPPED)
    }

    async fn run(ctx: WorkflowContext, value: PlaceIn) -> Result<Placed, RunStop<NoError>> {
        let mut steps = Vec::new();
        for key in awake_step_keys(&value.key) {
            steps.push(ctx.start_step(HoldPlace::step_call(PlaceIn { key })).await);
        }
        match ctx
            .run_inline_step(StayAwake::inline_call(value.clone()))
            .await
        {
            Ok(_stayed) => {}
            Err(failure) => return Err(failure.into()),
        }
        for outcome in ctx.wait_all_list(steps).await {
            match outcome {
                Ok(_held) => {}
                Err(failure) => return Err(failure.into()),
            }
        }
        Ok(Placed { key: value.key })
    }
}

/// A durable function whose wake-ups wait on `$queue`: it waits for the signal `GO`. The wait is in the body itself, so the
/// body passes its context to no function (`WAIT_TARGETS_NOT_DECLARED`).
macro_rules! wait_for_go_on {
    ($struct:ident, $name:literal, $queue:expr) => {
        pub struct $struct;

        #[perennial::workflow]
        impl DurableFunction for $struct {
            const NAME: &'static str = $name;
            const VERSION: u16 = 1;
            type Input = PlaceIn;
            type Output = Placed;
            type Error = NoError;

            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                    .queue($queue)
                    .signal(GO)
            }

            async fn run(ctx: WorkflowContext, value: PlaceIn) -> Result<Placed, RunStop<NoError>> {
                match ctx.wait(GO.arrival(), GO_WITHIN).await {
                    BoundedWaitAnswer::Member(_received) => Ok(Placed { key: value.key }),
                    BoundedWaitAnswer::TimeReached(_reached) => {
                        panic!("{}: no Go within {GO_WITHIN:?}", value.key)
                    }
                }
            }
        }
    };
}

wait_for_go_on!(WaitOnEast, "queue_places_wait_on_east", EAST);
wait_for_go_on!(WaitOnWest, "queue_places_wait_on_west", WEST);

pub fn definitions() -> Definitions {
    Definitions::new()
        .blocking_task::<HoldPlace>()
        .task::<AfterCapped>()
        .task::<StayAwake>()
        .durable_function::<HoldAPlaceAwake>()
        .durable_function::<WaitOnEast>()
        .durable_function::<WaitOnWest>()
}

/// The two workers of the program: how many task seats, and how many tasks claimed ahead of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerKind {
    ClaimsAhead,
    FreeTaskSeats,
}

pub fn worker(kind: WorkerKind) -> Worker {
    let worker = match kind {
        WorkerKind::ClaimsAhead => Worker::new("queue-places-claims-ahead")
            .isolated(IsolatedProcesses::new(1))
            .prefetch_buffer(1),
        WorkerKind::FreeTaskSeats => Worker::new("queue-places-free-task-seats")
            .isolated(IsolatedProcesses::new(FREE_TASK_SEATS)),
    };
    worker
        .shared_async(SharedAsyncProcesses::new(shared_spec(
            1,
            WAKE_UP_SEATS,
            MAX_DRAIN_TIME,
        )))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT).wake_up_time_limit(WAKE_UP_TIME_LIMIT))
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn hold_place_call(key: &str) -> TaskCall<PlaceIn, Placed, NoError> {
    HoldPlace::call(PlaceIn {
        key: key.to_owned(),
    })
}

pub fn after_capped_call(key: &str) -> TaskCall<PlaceIn, Placed, NoError> {
    AfterCapped::call(PlaceIn {
        key: key.to_owned(),
    })
}

pub fn hold_a_place_awake_call(key: &str) -> DurableFunctionCall<PlaceIn, Placed, NoError> {
    HoldAPlaceAwake::call(PlaceIn {
        key: key.to_owned(),
    })
}

/// The queue of the wake-ups of `wait_on_east` and `wait_on_west`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitQueue {
    East,
    West,
}

impl WaitQueue {
    pub fn name(self) -> &'static str {
        match self {
            WaitQueue::East => EAST.name(),
            WaitQueue::West => WEST.name(),
        }
    }
}

/// A run of the function whose wake-ups wait on `queue`. Its key is the name of the queue.
pub fn wait_on_call(queue: WaitQueue) -> DurableFunctionCall<PlaceIn, Placed, NoError> {
    let input = PlaceIn {
        key: queue.name().to_owned(),
    };
    match queue {
        WaitQueue::East => WaitOnEast::call(input),
        WaitQueue::West => WaitOnWest::call(input),
    }
}

pub type PlaceTaskRef = TaskRunRef<PlaceIn, Placed, NoError>;
pub type PlaceRunRef = DurableRunRef<PlaceIn, Placed, NoError>;
