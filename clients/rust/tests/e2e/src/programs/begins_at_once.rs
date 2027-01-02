//! Program for concurrent wake-up begin live tests.
//!
//! The worker has 80 shared async seats in one child process. That derives a
//! parent pool of 8 connections (4 places for concurrent begins) and opens 4
//! connections at once in the child. All wake-ups share one queue so a test can
//! pause the queue, enqueue runs together, lock one run, and resume the queue.

use perennial::{
    Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec, Execution, NoError,
    Queue, RunStop, SharedAsyncProcesses, SharedProcessSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::WORKFLOW_DEADLINE;

/// Derives parent pool size 8 (4 begin places) and opens 4 child connections at once.
pub const SHARED_SEATS: u32 = 80;

pub const QUEUE: Queue = Queue::new("begins_at_once_queue", 20);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub key: String,
}

pub struct Quick;

#[perennial::workflow]
impl DurableFunction for Quick {
    const NAME: &'static str = "begins_at_once_quick";
    const VERSION: u16 = 1;
    type Input = RunIn;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).queue(QUEUE)
    }

    async fn run(_ctx: WorkflowContext, value: RunIn) -> Result<Done, RunStop<NoError>> {
        Ok(Done { key: value.key })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().durable_function::<Quick>()
}

pub fn worker() -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: SHARED_SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new("begins-at-once")
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn quick_call(key: &str) -> DurableFunctionCall<RunIn, Done, NoError> {
    Quick::call(RunIn {
        key: key.to_owned(),
    })
}
