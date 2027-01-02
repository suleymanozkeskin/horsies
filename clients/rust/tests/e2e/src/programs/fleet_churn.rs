//! Scenario FLT-10 fleet churn: ten durable runs, each starts twenty queued steps under a per-creating-run limit and a
//! queue cap, then waits for two signals while the fleet loses workers.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Cap, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, IsolatedProcesses,
    MatchKeyRequired, NoError, Queue, Retry, RunStop, SharedAsyncProcesses, SharedProcessSpec,
    SharedThreadProcesses, Signal, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, start_only,
};

pub const RUNS: usize = 10;
pub const STEPS_PER_RUN: u32 = 20;
pub const SIGNALS_PER_RUN: usize = 2;
pub const STEP_TASK_NAME: &str = "flt10_step";
pub const STEP_LIMIT_NAME: &str = "flt10_churn_steps";
pub const STEP_LIMIT_MAX_OPEN: u32 = 4;
/// One more than the seats that any three of the four workers have for the
/// steps. A worker with a shared group has its async seats, and the worker with
/// isolated children alone takes shared runs into its isolated seats. So each
/// worker holds a step when the queue is full, also a worker that came later: a
/// worker whose step ends can take the next one before the others. The steps of
/// a killed worker keep their places until recovery ends them, and only for that
/// time a live worker can hold none.
pub const STEP_QUEUE_CAP: u32 = 2 * SHARED_SEATS + ISOLATED_ONLY_CHILDREN + 1;
pub const STEP_ATTEMPTS: u32 = 5;
pub const STEP_WORK: Duration = Duration::from_secs(6);
pub const WAIT_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const SHARED_SEATS: u32 = 2;
pub const MIXED_ISOLATED: u32 = 3;
pub const ISOLATED_ONLY_CHILDREN: u32 = 3;

pub const STEP_LIMIT: perennial::RunLimit = perennial::RunLimit::new(
    STEP_LIMIT_NAME,
    STEP_LIMIT_MAX_OPEN,
    perennial::WhenFull::Wait,
);
pub const STEP_QUEUE: Queue = Queue::new("flt10_churn_steps", 5).cap(Cap::AtMost(STEP_QUEUE_CAP));
pub const FLEET_SIGNAL: Signal<FleetSignal, std::convert::Infallible, MatchKeyRequired> =
    Signal::new("flt10_churn_signal", 4).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetSignal {
    pub amount: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChurnIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChurnOut {
    pub label: String,
    pub steps: u32,
    pub signals: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub label: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDone {
    pub label: String,
    pub number: u32,
}

pub fn step_key(label: &str, number: u32) -> String {
    format!("{label}:{number}")
}

pub fn expected_steps_sum() -> u32 {
    (1..=STEPS_PER_RUN).sum()
}

pub struct FleetStep;

#[perennial::task]
impl Task for FleetStep {
    const NAME: &'static str = STEP_TASK_NAME;
    type Input = StepIn;
    type Output = StepDone;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            .retry(Retry::fixed(STEP_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES))
            .run_limit(STEP_LIMIT.per_creating_run())
            .queue(STEP_QUEUE)
    }

    async fn run(attempt: Attempt, value: StepIn) -> Result<StepDone, AttemptStop<NoError>> {
        let key = step_key(&value.label, value.number);
        start_only("step", &key, &attempt).await;
        tokio::time::sleep(STEP_WORK).await;
        apply("step", &key, &attempt).await;
        Ok(StepDone {
            label: value.label,
            number: value.number,
        })
    }
}

pub struct FleetChurn;

#[perennial::workflow]
impl DurableFunction for FleetChurn {
    const NAME: &'static str = "flt10_churn";
    const VERSION: u16 = 1;
    type Input = ChurnIn;
    type Output = ChurnOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(FLEET_SIGNAL)
            .other_target(FleetStep::definition())
    }

    async fn run(ctx: WorkflowContext, value: ChurnIn) -> Result<ChurnOut, RunStop<NoError>> {
        let mut pending = Vec::new();
        for number in 1..=STEPS_PER_RUN {
            pending.push(
                ctx.start_step(FleetStep::step_call(StepIn {
                    label: value.label.clone(),
                    number,
                }))
                .await,
            );
        }
        let mut signal_total = 0;
        for _ in 0..SIGNALS_PER_RUN {
            match ctx
                .wait(FLEET_SIGNAL.arrival_matching(&value.label), WAIT_WINDOW)
                .await
            {
                BoundedWaitAnswer::Member(received) => signal_total += received.payload.amount,
                BoundedWaitAnswer::TimeReached(_) => {
                    panic!("{}: no fleet signal within the wait window", value.label)
                }
            }
        }
        let mut step_total = 0;
        let outcomes = ctx.wait_all_list(pending).await;
        for outcome in outcomes {
            match outcome {
                Ok(done) => step_total += done.number,
                Err(failure) => return Err(failure.into()),
            }
        }
        Ok(ChurnOut {
            label: value.label,
            steps: step_total,
            signals: signal_total,
        })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<FleetStep>()
        .durable_function::<FleetChurn>()
}

fn shared_spec() -> SharedProcessSpec {
    SharedProcessSpec {
        count: 1,
        seats_per_process: SHARED_SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    }
}

fn liveness(worker: Worker) -> Worker {
    worker
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
}

pub fn worker_mixed() -> Worker {
    liveness(
        Worker::new("flt10-mixed")
            .isolated(IsolatedProcesses::new(MIXED_ISOLATED))
            .shared_async(SharedAsyncProcesses::new(shared_spec()))
            .shared_thread(SharedThreadProcesses::new(shared_spec())),
    )
}

pub fn worker_isolated() -> Worker {
    liveness(
        Worker::new("flt10-isolated-only").isolated(IsolatedProcesses::new(ISOLATED_ONLY_CHILDREN)),
    )
}

pub fn worker_shared() -> Worker {
    liveness(
        Worker::new("flt10-shared-only")
            .shared_async(SharedAsyncProcesses::new(shared_spec()))
            .shared_thread(SharedThreadProcesses::new(shared_spec())),
    )
}

pub fn churn_call(value: ChurnIn) -> DurableFunctionCall<ChurnIn, ChurnOut, NoError> {
    FleetChurn::call(value)
}

pub type ChurnRef = DurableRunRef<ChurnIn, ChurnOut, NoError>;

pub fn churn_ref(id: perennial::WorkflowRunId) -> ChurnRef {
    FleetChurn::ref_of(id)
}

pub fn step_ref(id: perennial::TaskRunId) -> TaskRunRef<StepIn, StepDone, NoError> {
    FleetStep::ref_of(id)
}
