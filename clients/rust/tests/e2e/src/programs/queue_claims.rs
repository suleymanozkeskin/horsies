//! Scenario QUE-01 extra tasks: claim order of a retried run, a claim that no seat began, and a late release.
//!
//! - `OrderedRetry` fails with `RetryLater` on its first attempt after the gate `queue_claims_retry` opens.
//! - `OrderedOk` completes at once.
//! - `Hold` waits at the gate `queue_claims_hold:<key>`, also through a database outage, and retries on the process-loss
//!   codes.
//! - `Quick` completes at once.
//! - `QuickGated` waits at the gate `queue_claims_quick:<key>`.
//!
//! The durable function `RunQuick` runs `Quick` as a queued step. The tasks run on isolated seats, the wake-ups on shared
//! async seats.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, IsolatedProcesses, NoError, PerennialError, Retry, RunStop, SharedAsyncProcesses,
    SharedProcessSpec, StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::wait_gate_through_outages;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, apply, start_only, wait_at_gate,
};

pub const RETRY_GATE: &str = "queue_claims_retry";
const WAKE_UP_SEATS: u32 = 4;

/// Above every bound of these scenarios: while it runs, a claimed task comes back only by the stop or the death of its
/// worker.
const LONG_CLAIM_LEASE: Duration = Duration::from_secs(10 * 60);

/// Above the time between two full recovery passes of a worker (30 s, the default `check_interval` of
/// `core/model/src/core/config/recovery.rs`) and the claim lease together. The death span is above it.
const PATIENT_SELF_STOP_AFTER: Duration = Duration::from_secs(2 * 60);

/// Shorter than the gate wait of `Hold`: a patient worker that stops ends the held attempt soon.
const PATIENT_SHUTDOWN_WAIT_LIMIT: Duration = Duration::from_secs(2);

pub fn hold_gate(key: &str) -> String {
    format!("queue_claims_hold:{key}")
}

pub fn quick_gate(key: &str) -> String {
    format!("queue_claims_quick:{key}")
}

/// The gate of attempt `number` of the task `gated_retry`.
pub fn attempt_gate(key: &str, number: u32) -> String {
    format!("queue_claims_attempt:{key}:{number}")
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

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum RetryLater {
    #[perennial(code = "QUEUE_CLAIM_RETRY_LATER")]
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

    #[perennial::task]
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

    #[perennial::task]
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

    #[perennial::task]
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
            if let Some(closed) = wait_gate_through_outages(&hold_gate(&value.key)).await {
                panic!(
                    "hold {}: the gate {} was never opened",
                    value.key, closed.gate
                );
            }
            apply("hold", &value.key, &attempt).await;
            Ok(Held { key: value.key })
        }
    }

    pub struct Quick;

    #[perennial::task]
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

    pub struct QuickGated;

    #[perennial::task]
    impl Task for QuickGated {
        const NAME: &'static str = "qc_quick_gated";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<NoError>> {
            start_only("quick_gated", &value.key, &attempt).await;
            let gate = quick_gate(&value.key);
            wait_at_gate("quick_gated", &value.key, &gate).await;
            apply("quick_gated", &value.key, &attempt).await;
            Ok(Claimed { key: value.key })
        }
    }

    /// Fails with `RetryLater` on its first attempt and completes on its second. Each attempt waits at a gate of its own.
    pub struct GatedRetry;

    #[perennial::task]
    impl Task for GatedRetry {
        const NAME: &'static str = "qc_gated_retry";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = RetryLater;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(retry_policy())
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<RetryLater>> {
            start_only("gated_retry", &value.key, &attempt).await;
            let gate = attempt_gate(&value.key, attempt.number());
            wait_at_gate("gated_retry", &value.key, &gate).await;
            if attempt.number() == 1 {
                return Err(AttemptStop::Failed(RetryLater::RetryLater {
                    key: value.key,
                }));
            }
            apply("gated_retry", &value.key, &attempt).await;
            Ok(Claimed { key: value.key })
        }
    }

    pub struct RunQuick;

    #[perennial::workflow]
    impl DurableFunction for RunQuick {
        const NAME: &'static str = "qc_run_quick";
        const VERSION: u16 = 1;
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        async fn run(ctx: WorkflowContext, value: ClaimIn) -> Result<Claimed, RunStop<NoError>> {
            match ctx.run_step(Quick::step_call(value)).await {
                Ok(done) => Ok(done),
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(failure)) => Err(failure.into()),
            }
        }
    }

    /// The one task of the definitions of a peer.
    pub struct NeverSent;

    #[perennial::task]
    impl Task for NeverSent {
        const NAME: &'static str = "qc_never_sent";
        type Input = ClaimIn;
        type Output = Claimed;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: ClaimIn) -> Result<Claimed, AttemptStop<NoError>> {
            panic!(
                "no test sends this task: {}, attempt {}",
                value.key,
                attempt.number()
            )
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .task::<OrderedRetry>()
            .task::<OrderedOk>()
            .task::<Hold>()
            .task::<Quick>()
            .task::<QuickGated>()
            .task::<GatedRetry>()
            .durable_function::<RunQuick>()
    }
}

pub fn definitions() -> Definitions {
    async_program::definitions()
}

/// The definitions of a peer that takes no work of the scenarios: a worker needs at least one definition, and a seat for
/// the execution of each.
pub fn peer_definitions() -> Definitions {
    Definitions::new().task::<async_program::NeverSent>()
}

/// A worker with one seat for a task and no claim ahead.
pub fn one_seat_worker() -> Worker {
    task_worker("qc-one-seat")
}

/// A worker with one seat, and one task claimed ahead of it.
pub fn prefetch_worker() -> Worker {
    task_worker("qc-prefetch").prefetch_buffer(1)
}

/// The worker of [`prefetch_worker`] with a claim lease that does not end during a scenario.
pub fn prefetch_long_lease_worker() -> Worker {
    task_worker("qc-prefetch-long-lease")
        .prefetch_buffer(1)
        .claim_lease(LONG_CLAIM_LEASE)
}

/// A worker with one seat, and two tasks claimed ahead of it. It is patient: it stops itself, and declares a silent worker
/// dead, only after minutes. So its claim leases end, and a recovery pass gives its tasks back, while it lives on.
pub fn prefetch_two_patient_worker() -> Worker {
    task_worker("qc-prefetch-two-patient")
        .prefetch_buffer(2)
        .self_stop_after(PATIENT_SELF_STOP_AFTER)
        .shutdown_wait_limit(PATIENT_SHUTDOWN_WAIT_LIMIT)
}

/// A peer that recovers the work of other workers and takes none ([`peer_definitions`]).
pub fn peer_worker() -> Worker {
    live_worker(Worker::new("qc-peer").shared_async(shared_seats(1)))
}

/// The peer of [`peer_worker`], patient: it gives back a task whose claim lease ended long before it could declare the
/// silent worker dead.
pub fn patient_peer_worker() -> Worker {
    live_worker(Worker::new("qc-peer-patient").shared_async(shared_seats(1)))
        .self_stop_after(PATIENT_SELF_STOP_AFTER)
}

fn task_worker(name: &str) -> Worker {
    live_worker(
        Worker::new(name)
            .isolated(IsolatedProcesses::new(1))
            .shared_async(shared_seats(WAKE_UP_SEATS))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

fn shared_seats(seats_per_process: u32) -> SharedAsyncProcesses {
    SharedAsyncProcesses::new(SharedProcessSpec {
        count: 1,
        seats_per_process,
        max_drain_time: MAX_DRAIN_TIME,
    })
}

/// `worker` with the liveness of every scenario worker.
fn live_worker(worker: Worker) -> Worker {
    worker
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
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

pub fn ordered_retry_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, RetryLater> {
    async_program::OrderedRetry::ref_of(id)
}

pub fn ordered_ok_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, NoError> {
    async_program::OrderedOk::ref_of(id)
}

pub fn hold_ref(id: perennial::TaskRunId) -> TaskRunRef<HoldIn, Held, NoError> {
    async_program::Hold::ref_of(id)
}

pub fn quick_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, NoError> {
    async_program::Quick::ref_of(id)
}

pub fn quick_gated_call(value: ClaimIn) -> TaskCall<ClaimIn, Claimed, NoError> {
    async_program::QuickGated::call(value)
}

pub fn quick_gated_ref(id: perennial::TaskRunId) -> TaskRunRef<ClaimIn, Claimed, NoError> {
    async_program::QuickGated::ref_of(id)
}

pub fn gated_retry_call(value: ClaimIn) -> TaskCall<ClaimIn, Claimed, RetryLater> {
    async_program::GatedRetry::call(value)
}

pub fn run_quick_call(value: ClaimIn) -> DurableFunctionCall<ClaimIn, Claimed, NoError> {
    async_program::RunQuick::call(value)
}
