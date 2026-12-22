//! Scenario QUE-01 extra tasks: claim order of a retried run, a claim ahead during child death, and a stale release.

use horsies::{
    Attempt, AttemptStop, Definitions, Execution, HorsiesError, IsolatedProcesses, NoError, Retry,
    Task, TaskCall, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, SELF_STOP_AFTER, SHUTDOWN_WAIT_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, apply, start_only, wait_at_gate,
};

pub const RETRY_GATE: &str = "queue_claims_retry";
pub const PREFETCH_BUFFER: u32 = 1;

pub fn hold_gate(key: &str) -> String {
    format!("queue_claims_hold:{key}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claimed {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldIn {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum RetryLater {
    #[horsies(code = "QUEUE_CLAIM_RETRY_LATER")]
    RetryLater { key: String },
}

fn retry_policy() -> Retry<RetryLater> {
    Retry::fixed(2, RETRY_DELAY).on(RetryLater::QUEUE_CLAIM_RETRY_LATER)
}

fn hold_retry() -> Retry<NoError> {
    Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

pub mod async_program {
    use super::*;

    pub struct OrderedRetry;

    #[horsies::task]
    impl Task for OrderedRetry {
        const NAME: &'static str = "qc_ordered_retry";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = RetryLater;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(retry_policy())
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<RetryLater>> {
            start_only("claim_order", &value.key, &attempt).await;
            if attempt.number() == 1 {
                wait_at_gate("claim_order", &value.key, RETRY_GATE).await;
                return Err(AttemptStop::Failed(RetryLater::RetryLater {
                    key: value.key,
                }));
            }
            apply("claim_order", &value.key, &attempt).await;
            Ok(Claimed { key: value.key })
        }
    }

    pub struct OrderedOk;

    #[horsies::task]
    impl Task for OrderedOk {
        const NAME: &'static str = "qc_ordered_ok";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<NoError>> {
            start_only("claim_order", &value.key, &attempt).await;
            apply("claim_order", &value.key, &attempt).await;
            Ok(Claimed { key: value.key })
        }
    }

    pub struct Hold;

    #[horsies::task]
    impl Task for Hold {
        const NAME: &'static str = "qc_hold";
        type Input = HoldIn;
        type Output = Held;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(hold_retry())
        }

        async fn run(attempt: Attempt, value: HoldIn) -> Result<Held, AttemptStop<NoError>> {
            start_only("hold", &value.key, &attempt).await;
            let gate = hold_gate(&value.key);
            wait_at_gate("hold", &value.key, &gate).await;
            apply("hold", &value.key, &attempt).await;
            Ok(Held { key: value.key })
        }
    }

    pub struct Quick;

    #[horsies::task]
    impl Task for Quick {
        const NAME: &'static str = "qc_quick";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<NoError>> {
            start_only("quick", &value.key, &attempt).await;
            apply("quick", &value.key, &attempt).await;
            Ok(Claimed { key: value.key })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .task::<OrderedRetry>()
            .task::<OrderedOk>()
            .task::<Hold>()
            .task::<Quick>()
    }
}

pub fn definitions() -> Definitions {
    async_program::definitions()
}

pub fn worker(name: &str, prefetch: bool) -> Worker {
    let worker = Worker::new(name)
        .isolated(IsolatedProcesses::new(1))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT);
    if prefetch {
        worker.prefetch_buffer(PREFETCH_BUFFER)
    } else {
        worker
    }
}

pub fn ordered_retry_call(value: ClaimIn) -> TaskCall<ClaimIn, Claimed, RetryLater> {
    async_program::OrderedRetry::call(value)
}

pub fn ordered_ok_call(value: ClaimIn) -> TaskCall<ClaimIn, Claimed, NoError> {
    async_program::OrderedOk::call(value)
}

pub fn hold_call(value: HoldIn) -> TaskCall<HoldIn, Held, NoError> {
    async_program::Hold::call(value)
}

pub fn quick_call(value: ClaimIn) -> TaskCall<ClaimIn, Claimed, NoError> {
    async_program::Quick::call(value)
}

pub fn ordered_retry_ref(id: horsies::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, RetryLater> {
    async_program::OrderedRetry::ref_of(id)
}

pub fn ordered_ok_ref(id: horsies::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, NoError> {
    async_program::OrderedOk::ref_of(id)
}

pub fn hold_ref(id: horsies::TaskRunId) -> TaskRunRef<HoldIn, Held, NoError> {
    async_program::Hold::ref_of(id)
}

pub fn quick_ref(id: horsies::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, NoError> {
    async_program::Quick::ref_of(id)
}
