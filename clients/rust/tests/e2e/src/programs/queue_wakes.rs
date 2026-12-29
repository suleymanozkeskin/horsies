//! Scenario QUE-01 queue wakes: a capped queue with one gated task and one quick task on one isolated seat.
//!
//! The tasks record body starts and effects in the ledger under the names `wake_hold` and `wake_quick`. The queue
//! `que01_wake_queue` has a cap of one attempt. A worker with one isolated seat claims one task at a time.

use perennial::{
    Attempt, AttemptStop, Cap, Definitions, Execution, IsolatedProcesses, NoError, Queue, Task,
    TaskCall, TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, SELF_STOP_AFTER, SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, GATED_BODY_TIMEOUT};

pub const QUEUE_NAME: &str = "que01_wake_queue";
pub const QUEUE: Queue = Queue::new(QUEUE_NAME, 1).cap(Cap::AtMost(1));
pub const WAKE_GATE: &str = "que01_wake_hold";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Woke {
    pub key: String,
}

async_effect_task!(
    Hold,
    name = "que01_wake_hold",
    input = WakeIn,
    output = Woke,
    body = "wake_hold",
    key = |input: &WakeIn| input.key.clone(),
    result = |input: WakeIn| Woke { key: input.key },
    gate = Some(WAKE_GATE),
    spec = TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).queue(QUEUE),
);

async_effect_task!(
    Quick,
    name = "que01_wake_quick",
    input = WakeIn,
    output = Woke,
    body = "wake_quick",
    key = |input: &WakeIn| input.key.clone(),
    result = |input: WakeIn| Woke { key: input.key },
    gate = None,
    spec = TaskSpec::new(Execution::Isolated, BODY_TIMEOUT).queue(QUEUE),
);

pub fn definitions() -> Definitions {
    Definitions::new().task::<Hold>().task::<Quick>()
}

pub fn worker() -> Worker {
    Worker::new("que01-wake")
        .isolated(IsolatedProcesses::new(1))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn hold_call(key: impl Into<String>) -> TaskCall<WakeIn, Woke, NoError> {
    Hold::call(WakeIn { key: key.into() })
}

pub fn quick_call(key: impl Into<String>) -> TaskCall<WakeIn, Woke, NoError> {
    Quick::call(WakeIn { key: key.into() })
}

pub type QuickRef = perennial::TaskRunRef<WakeIn, Woke, NoError>;
pub type HoldRef = perennial::TaskRunRef<WakeIn, Woke, NoError>;
