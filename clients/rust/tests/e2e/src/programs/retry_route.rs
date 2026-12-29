//! Scenario DUR-03, the route of a retry: the queue, the priority and the seat kind of a step whose first attempt did not
//! end well.
//!
//! - `routed` waits on the queue `ROUTED` for a shared async seat. Its first attempt stands at the gate
//!   `retry_route_first` and then ends with `TryLater`; its second attempt completes.
//! - `sibling` waits on the same queue for the same seat kind, and completes at once.
//! - `unrouted` waits on the default queue for the same seat kind, and completes at once.
//! - `isolated_sibling` waits on the queue `ROUTED` for an isolated seat, and completes at once. It is there so that the
//!   queue has a route to an isolated seat too.
//! - The durable function `run_routed` runs `routed` as a step, with the priority `STEP_PRIORITY` in the call. Its
//!   wake-ups run on isolated seats.
//!
//! The worker has one shared async seat, so the body starts of `routed`, `sibling` and `unrouted` give their claim order,
//! and they all run in one child process.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, IsolatedProcesses, NoError, PerennialError, Queue, Retry, RunStop,
    SharedAsyncProcesses, StepError, Task, TaskCall, TaskRunId, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, WORKFLOW_DEADLINE, apply, start_only,
    wait_at_gate,
};

pub const FIRST_ATTEMPT_GATE: &str = "retry_route_first";
pub const STEP_PRIORITY: u8 = 7;

/// Between the priority of the step and the priority of the queue, which a run with no priority of its own gets: a retry
/// that lost the priority of its call goes after the sibling.
pub const SIBLING_PRIORITY: u8 = 20;

/// The time in which a scenario sends the sibling after the first attempt ended: so the sibling is due before the
/// retry. The sibling is due 0.05 to 0.15 s after that end (Python client, 16 cores, three test processes at once).
pub const RETRY_DELAY: Duration = Duration::from_secs(3);

pub const ROUTED: Queue = Queue::new("retry_route_routed", 50);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Routed {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum TryLater {
    #[perennial(code = "RETRY_ROUTE_TRY_LATER")]
    TryLater { key: String },
}

pub struct RoutedStep;

#[perennial::task]
impl Task for RoutedStep {
    const NAME: &'static str = "retry_route_routed";
    type Input = RouteIn;
    type Output = Routed;
    type Error = TryLater;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
            .retry(
                Retry::fixed(2, RETRY_DELAY)
                    .on(TryLater::RETRY_ROUTE_TRY_LATER)
                    .on_built_in(&LOSS_CODES),
            )
            .queue(ROUTED)
    }

    async fn run(attempt: Attempt, value: RouteIn) -> Result<Routed, AttemptStop<TryLater>> {
        start_only("routed", &value.key, &attempt).await;
        if attempt.number() == 1 {
            wait_at_gate("routed", &value.key, FIRST_ATTEMPT_GATE).await;
            return Err(AttemptStop::Failed(TryLater::TryLater { key: value.key }));
        }
        apply("routed", &value.key, &attempt).await;
        Ok(Routed { key: value.key })
    }
}

async_effect_task!(
    Sibling,
    name = "retry_route_sibling",
    input = RouteIn,
    output = Routed,
    body = "sibling",
    key = |input: &RouteIn| input.key.clone(),
    result = |input: RouteIn| Routed { key: input.key },
    gate = None,
    spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT).queue(ROUTED),
);

async_effect_task!(
    Unrouted,
    name = "retry_route_unrouted",
    input = RouteIn,
    output = Routed,
    body = "unrouted",
    key = |input: &RouteIn| input.key.clone(),
    result = |input: RouteIn| Routed { key: input.key },
    gate = None,
    spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
);

async_effect_task!(
    IsolatedSibling,
    name = "retry_route_isolated_sibling",
    input = RouteIn,
    output = Routed,
    body = "isolated_sibling",
    key = |input: &RouteIn| input.key.clone(),
    result = |input: RouteIn| Routed { key: input.key },
    gate = None,
    spec = TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).queue(ROUTED),
);

pub struct RunRouted;

#[perennial::workflow]
impl DurableFunction for RunRouted {
    const NAME: &'static str = "retry_route_run_routed";
    const VERSION: u16 = 1;
    type Input = RouteIn;
    type Output = Routed;
    type Error = TryLater;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: RouteIn) -> Result<Routed, RunStop<TryLater>> {
        let call = RoutedStep::step_call(value).priority(STEP_PRIORITY);
        match ctx.run_step(call).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(declared)) => Err(RunStop::Failed(declared)),
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<RoutedStep>()
        .task::<Sibling>()
        .task::<Unrouted>()
        .task::<IsolatedSibling>()
        .durable_function::<RunRouted>()
}

/// A worker with one shared async seat, and isolated seats for the wake-ups.
pub fn worker() -> Worker {
    scenario_liveness(
        Worker::new("retry-route-one-shared-seat")
            .isolated(IsolatedProcesses::new(2))
            .shared_async(SharedAsyncProcesses::new(shared_spec(1, 1, MAX_DRAIN_TIME)))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

pub fn sibling_call(key: &str) -> TaskCall<RouteIn, Routed, NoError> {
    Sibling::call(RouteIn {
        key: key.to_owned(),
    })
}

pub fn unrouted_call(key: &str) -> TaskCall<RouteIn, Routed, NoError> {
    Unrouted::call(RouteIn {
        key: key.to_owned(),
    })
}

pub fn run_routed_call(key: &str) -> DurableFunctionCall<RouteIn, Routed, TryLater> {
    RunRouted::call(RouteIn {
        key: key.to_owned(),
    })
}

pub fn routed_ref(id: TaskRunId) -> TaskRunRef<RouteIn, Routed, TryLater> {
    RoutedStep::ref_of(id)
}
