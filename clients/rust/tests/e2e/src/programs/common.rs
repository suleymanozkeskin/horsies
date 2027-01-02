//! What every scenario program shares: the retry policy of a process loss, the bounds of a body, the worker profiles,
//! and the bodies that write the ledger.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, BuiltInCode, IsolatedProcesses, PerennialError, Retry, SharedAsyncProcesses,
    SharedProcessSpec, SharedThreadProcesses, Worker, WorkflowPolicy,
};

use crate::ledger::{self, BodyAttempt, GateAnswer, LedgerError};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};

/// The process-loss codes that a step retries when the scenario says it retries a loss: the whole crash family, as
/// `perennial check` requires of a policy that retries a crash (a certain crash retry without the loss codes). It is
/// `PROCESS_LOSS_CODES` and `AttemptCrashedItsChildProcess`, which `PROCESS_LOSS_CODES` does not hold.
pub const LOSS_CODES: [BuiltInCode; 13] = [
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptCrashedItsChildProcess,
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::AttemptLostBeforeBodyStart,
    BuiltInCode::AttemptLostAsChildProcessEnded,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// The delay before a retry (the floor of a fixed retry is 1 s).
pub const RETRY_DELAY: Duration = Duration::from_secs(1);

/// Attempts of a step that retries a loss: the attempt that the kill ended, its retry, and one more.
pub const LOSS_RETRY_ATTEMPTS: u32 = 3;

/// The timeout of a body that waits at a gate: above the gate bound, so only a closed gate ends it.
pub const GATED_BODY_TIMEOUT: Duration = Duration::from_secs(ledger::GATE_BOUND.as_secs() + 60);

/// The timeout of a body that does no waiting: far above its work (a few database writes).
pub const BODY_TIMEOUT: Duration = Duration::from_secs(60);

/// The deadline of a workflow run of a scenario: far above the run time of any scenario.
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);

/// Seats of one shared child process.
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

/// Connections per shared child process for database steps (a shared group refuses a database step without them).
pub const DATABASE_STEP_CONNECTIONS: u32 = 2;

/// A retry of the process-loss codes of the scenarios.
pub fn loss_retry<E: PerennialError>() -> Retry<E> {
    Retry::fixed(LOSS_RETRY_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn liveness(worker: Worker) -> Worker {
    worker
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

fn shared_spec() -> SharedProcessSpec {
    SharedProcessSpec {
        count: 1,
        seats_per_process: SEATS_PER_SHARED_PROCESS,
        max_drain_time: MAX_DRAIN_TIME,
    }
}

/// A worker with all three child groups, so every mode's work and a shared graph's wake-ups have seats.
pub fn mixed_worker(name: &str, isolated: u32) -> Worker {
    liveness(
        Worker::new(name)
            .isolated(IsolatedProcesses::new(isolated))
            .shared_async(SharedAsyncProcesses::new(shared_spec()))
            .shared_thread(SharedThreadProcesses::new(shared_spec()))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

/// A worker with the three child groups; the shared groups hold connections for database steps.
pub fn database_step_worker(name: &str, isolated: u32) -> Worker {
    liveness(
        Worker::new(name)
            .isolated(IsolatedProcesses::new(isolated))
            .shared_async(
                SharedAsyncProcesses::new(shared_spec())
                    .database_step_connections(DATABASE_STEP_CONNECTIONS),
            )
            .shared_thread(
                SharedThreadProcesses::new(shared_spec())
                    .database_step_connections(DATABASE_STEP_CONNECTIONS),
            )
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

/// A failed ledger call fails the attempt of the body: the panic names the body, the key and the cause.
fn ledger_defect(body: &str, key: &str, error: &LedgerError) -> ! {
    panic!("{body} {key}: the ledger failed: {error}")
}

fn gate_defect(body: &str, key: &str, gate: &str) -> ! {
    panic!("{body} {key}: the gate {gate} was never opened")
}

/// The core of the bodies that record a start, wait at `gate` when they have one, and apply the effect `body` under the
/// business key `key`.
pub async fn effect_core(body: &str, key: &str, attempt: &Attempt, gate: Option<&str>) {
    let facts = BodyAttempt::of_attempt(attempt);
    if let Err(error) = ledger::record_start(body, key, &facts).await {
        ledger_defect(body, key, &error);
    }
    if let Some(gate) = gate {
        match ledger::wait_gate(gate).await {
            Ok(GateAnswer::Open) => {}
            Ok(GateAnswer::TimedOut(closed)) => gate_defect(body, key, &closed.gate),
            Err(error) => ledger_defect(body, key, &error),
        }
    }
    if let Err(error) = ledger::apply_effect(body, key, &facts).await {
        ledger_defect(body, key, &error);
    }
}

/// [`effect_core`] for a blocking body.
pub fn effect_core_blocking(
    body: &str,
    key: &str,
    attempt: &blocking::Attempt,
    gate: Option<&str>,
) {
    let facts = BodyAttempt::of_blocking_attempt(attempt);
    if let Err(error) = ledger::record_start_blocking(body, key, &facts) {
        ledger_defect(body, key, &error);
    }
    if let Some(gate) = gate {
        match ledger::wait_gate_blocking(gate) {
            Ok(GateAnswer::Open) => {}
            Ok(GateAnswer::TimedOut(closed)) => gate_defect(body, key, &closed.gate),
            Err(error) => ledger_defect(body, key, &error),
        }
    }
    if let Err(error) = ledger::apply_effect_blocking(body, key, &facts) {
        ledger_defect(body, key, &error);
    }
}

/// The record of a start only (a body that applies no effect of its own, or applies it later).
pub async fn start_only(body: &str, key: &str, attempt: &Attempt) {
    if let Err(error) = ledger::record_start(body, key, &BodyAttempt::of_attempt(attempt)).await {
        ledger_defect(body, key, &error);
    }
}

/// [`start_only`] for a blocking body.
pub fn start_only_blocking(body: &str, key: &str, attempt: &blocking::Attempt) {
    if let Err(error) =
        ledger::record_start_blocking(body, key, &BodyAttempt::of_blocking_attempt(attempt))
    {
        ledger_defect(body, key, &error);
    }
}

/// Wait at `gate` in an async body; the body fails if the gate stays closed.
pub async fn wait_at_gate(body: &str, key: &str, gate: &str) {
    match ledger::wait_gate(gate).await {
        Ok(GateAnswer::Open) => {}
        Ok(GateAnswer::TimedOut(closed)) => gate_defect(body, key, &closed.gate),
        Err(error) => ledger_defect(body, key, &error),
    }
}

/// [`wait_at_gate`] for a blocking body.
pub fn wait_at_gate_blocking(body: &str, key: &str, gate: &str) {
    match ledger::wait_gate_blocking(gate) {
        Ok(GateAnswer::Open) => {}
        Ok(GateAnswer::TimedOut(closed)) => gate_defect(body, key, &closed.gate),
        Err(error) => ledger_defect(body, key, &error),
    }
}

/// Apply the effect `effect` of `key` in an async body.
pub async fn apply(effect: &str, key: &str, attempt: &Attempt) {
    if let Err(error) = ledger::apply_effect(effect, key, &BodyAttempt::of_attempt(attempt)).await {
        ledger_defect(effect, key, &error);
    }
}

/// [`apply`] for a blocking body.
pub fn apply_blocking(effect: &str, key: &str, attempt: &blocking::Attempt) {
    if let Err(error) =
        ledger::apply_effect_blocking(effect, key, &BodyAttempt::of_blocking_attempt(attempt))
    {
        ledger_defect(effect, key, &error);
    }
}
