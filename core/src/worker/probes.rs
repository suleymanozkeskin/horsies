//! The health probes of a worker: the state that `GET /livez` and
//! `GET /readyz` of its metrics endpoint read, and their answers. Built with
//! the `metrics-endpoint` feature.
//!
//! The run of a worker has three phases: the start, the claim loop, the
//! stop. The worker sets the phase; a probe reads it and answers at once.
//! A probe never waits on the database or on the process runtime.
//!
//! `/livez`: the process loop of the worker parent is its claim loop.
//! - Start and stop: live. Each step of the start (the children, the
//!   database start, the listener, the liveness lock) and the stop (the
//!   drain timeout) has its own bound, and a step that passes it ends the
//!   run.
//! - Claim loop: before each pass, before each database step of a pass and
//!   before each wait, the loop sets the deadline of its next turn: the
//!   bound of what runs next plus [`LIVEZ_TURN_ALLOWANCE`]. The bound of a
//!   database step is the bound of the longest step of a claim pass of the
//!   worker (its statements, each to its deadline and the cancel grace after
//!   it); the bound of a wait is the poll interval or the backoff delay. Live
//!   while the clock is at or before the deadline; past it, the loop is stuck
//!   (a step that does not end by its bound, or a process runtime that does
//!   not run the loop).
//!
//! `/readyz`: the worker can claim.
//! - Start and stop: not ready.
//! - Claim loop: ready when the pools serve (no pool failure), one or more
//!   slots have a serving child, and the claim gate of the liveness rule is
//!   open. A worker whose gate is closed (its liveness is lost, an operator
//!   drain is asked, or the end path asked for a stop) claims nothing, so it
//!   is not ready.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::worker::executor::slots::board::PoolHealth;
use crate::worker::executor::slots::PoolBoard;
use crate::worker::liveness::LivenessGate;

/// The time past the bound of what the claim loop runs next (a database step
/// of a pass, or a wait) that the loop may take before `/livez` answers that
/// the loop is stuck.
// Provisional value: the telemetry overhead measurement (the no-op drain
// with the worker endpoint on, against telemetry off) sets it.
pub const LIVEZ_TURN_ALLOWANCE: Duration = Duration::from_secs(30);

/// What the readiness probe reads while the claim loop runs.
#[derive(Clone)]
pub(crate) struct ServingFacts {
    /// The board of every slot of the worker.
    pub(crate) board: Arc<PoolBoard>,
    /// The claim gate of the liveness rule of the worker.
    pub(crate) liveness: LivenessGate,
}

/// The phase of the run of a worker.
#[derive(Clone)]
enum ProbePhase {
    /// The start runs: the children, the database, the listener, the lock.
    Starting,
    /// The claim loop runs.
    Claiming(ServingFacts),
    /// The serve stop was raised: the loops end, then the stop drains.
    Stopping,
}

/// The state that the probes of one worker read. The worker writes it; the
/// endpoint thread reads it.
pub(crate) struct WorkerProbes {
    phase: Mutex<ProbePhase>,
    turns: ClaimTurns,
}

/// What `/livez` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveAnswer {
    /// The start runs; each of its steps has its own bound.
    Starting,
    /// The claim loop turned by its deadline.
    ClaimLoopTurning,
    /// The claim loop is `late_by` past the deadline of its next turn: the
    /// worker parent is stuck.
    ClaimLoopLate { late_by: Duration },
    /// The stop runs; the drain timeout bounds it.
    Stopping,
}

/// What `/readyz` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadyAnswer {
    /// The pools serve, a child serves, and the liveness lock is held.
    Ready,
    /// The start runs; the worker claims nothing yet.
    Starting,
    /// The claim loop ended; the worker claims nothing more.
    Stopping,
    /// The pools failed; the worker stops.
    PoolsFailed,
    /// No slot has a serving child: every slot boots, retires, closes or
    /// is down.
    NoChildServing,
    /// The claim gate of the liveness rule is closed.
    ClaimGateClosed,
}

/// Whether a probe passes: HTTP 200, else 503.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStatus {
    Pass,
    Fail,
}

impl LiveAnswer {
    pub fn status(&self) -> ProbeStatus {
        match self {
            Self::Starting | Self::ClaimLoopTurning | Self::Stopping => ProbeStatus::Pass,
            Self::ClaimLoopLate { .. } => ProbeStatus::Fail,
        }
    }

    /// The body of the answer: one line.
    pub fn text(&self) -> String {
        match self {
            Self::Starting => "live: the worker starts\n".to_owned(),
            Self::ClaimLoopTurning => "live: the claim loop turns\n".to_owned(),
            Self::ClaimLoopLate { late_by } => format!(
                "not live: the claim loop is {:.3}s past the deadline of its next turn\n",
                late_by.as_secs_f64()
            ),
            Self::Stopping => "live: the worker stops\n".to_owned(),
        }
    }
}

impl ReadyAnswer {
    pub fn status(&self) -> ProbeStatus {
        match self {
            Self::Ready => ProbeStatus::Pass,
            Self::Starting
            | Self::Stopping
            | Self::PoolsFailed
            | Self::NoChildServing
            | Self::ClaimGateClosed => ProbeStatus::Fail,
        }
    }

    /// The body of the answer: one line.
    pub fn text(&self) -> String {
        match self {
            Self::Ready => "ready\n".to_owned(),
            Self::Starting => "not ready: the worker starts\n".to_owned(),
            Self::Stopping => "not ready: the worker stops\n".to_owned(),
            Self::PoolsFailed => "not ready: the pools of the worker failed\n".to_owned(),
            Self::NoChildServing => "not ready: no child serves\n".to_owned(),
            Self::ClaimGateClosed => {
                "not ready: the claim gate of the worker is closed\n".to_owned()
            }
        }
    }
}

impl WorkerProbes {
    /// The probes of a worker that starts.
    pub(crate) fn starting() -> Self {
        Self {
            phase: Mutex::new(ProbePhase::Starting),
            turns: ClaimTurns::new(Instant::now()),
        }
    }

    fn set_phase(&self, phase: ProbePhase) {
        *self.phase.lock().unwrap_or_else(PoisonError::into_inner) = phase;
    }

    fn phase(&self) -> ProbePhase {
        // A poisoned lock means a panic while the phase was written; the
        // phase is still a whole value.
        self.phase
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The claim loop starts on `facts`; its first turn is due within
    /// [`LIVEZ_TURN_ALLOWANCE`].
    pub(crate) fn claiming(&self, facts: ServingFacts) {
        self.turns.turn_within(Instant::now(), LIVEZ_TURN_ALLOWANCE);
        self.set_phase(ProbePhase::Claiming(facts));
    }

    /// The worker stops: the claim loop turns no more, so its deadline counts
    /// no longer, and the worker is not ready.
    pub(crate) fn stopping(&self) {
        self.set_phase(ProbePhase::Stopping);
    }

    /// The claim loop turns again within `wait` plus
    /// [`LIVEZ_TURN_ALLOWANCE`] from now. One relaxed atomic store.
    pub(crate) fn claim_turn_within(&self, wait: Duration) {
        self.turns
            .turn_within(Instant::now(), wait.saturating_add(LIVEZ_TURN_ALLOWANCE));
    }

    /// The answer of `/livez` now.
    pub(crate) fn live(&self) -> LiveAnswer {
        self.live_at(Instant::now())
    }

    /// The answer of `/livez` at `now`.
    pub(crate) fn live_at(&self, now: Instant) -> LiveAnswer {
        match self.phase() {
            ProbePhase::Starting => LiveAnswer::Starting,
            ProbePhase::Claiming(_) => live_of_turn(self.turns.check(now)),
            ProbePhase::Stopping => LiveAnswer::Stopping,
        }
    }

    /// The answer of `/readyz` now.
    pub(crate) fn ready(&self) -> ReadyAnswer {
        match self.phase() {
            ProbePhase::Starting => ReadyAnswer::Starting,
            ProbePhase::Claiming(facts) => ready_of(
                facts.board.health(),
                facts.board.serving_slots(),
                match facts.liveness.is_claim_allowed() {
                    true => ClaimGateState::Open,
                    false => ClaimGateState::Closed,
                },
            ),
            ProbePhase::Stopping => ReadyAnswer::Stopping,
        }
    }
}

/// Whether the claim loop turned by its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnCheck {
    OnTime,
    Late(Duration),
}

/// The deadline of the next turn of the claim loop, in nanoseconds since
/// `origin`.
struct ClaimTurns {
    origin: Instant,
    turn_by_ns: AtomicU64,
}

impl ClaimTurns {
    fn new(origin: Instant) -> Self {
        Self {
            origin,
            turn_by_ns: AtomicU64::new(0),
        }
    }

    /// The next turn is due within `within` from `now`.
    fn turn_within(&self, now: Instant, within: Duration) {
        let deadline = now
            .saturating_duration_since(self.origin)
            .saturating_add(within);
        self.turn_by_ns
            .store(saturating_nanos(deadline), Ordering::Relaxed);
    }

    /// Whether `now` is at or before the deadline.
    fn check(&self, now: Instant) -> TurnCheck {
        let now_ns = saturating_nanos(now.saturating_duration_since(self.origin));
        let turn_by_ns = self.turn_by_ns.load(Ordering::Relaxed);
        match now_ns.checked_sub(turn_by_ns) {
            None | Some(0) => TurnCheck::OnTime,
            Some(late_ns) => TurnCheck::Late(Duration::from_nanos(late_ns)),
        }
    }
}

/// The nanoseconds of `duration`; 2^64 ns (about 584 years) and more read
/// as the largest value.
fn saturating_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The liveness of a claim loop whose last deadline gave `check`. Pure.
fn live_of_turn(check: TurnCheck) -> LiveAnswer {
    match check {
        TurnCheck::OnTime => LiveAnswer::ClaimLoopTurning,
        TurnCheck::Late(late_by) => LiveAnswer::ClaimLoopLate { late_by },
    }
}

/// The readiness of a worker whose claim loop runs: the health of its
/// pools, its slots with a serving child, and its claim gate. Pure.
fn ready_of(health: PoolHealth, serving_slots: usize, gate: ClaimGateState) -> ReadyAnswer {
    match (health, serving_slots, gate) {
        (PoolHealth::Failed(_), _, _) => ReadyAnswer::PoolsFailed,
        (PoolHealth::Stopping, _, _) => ReadyAnswer::Stopping,
        (PoolHealth::Serving, 0, _) => ReadyAnswer::NoChildServing,
        (PoolHealth::Serving, _, ClaimGateState::Closed) => ReadyAnswer::ClaimGateClosed,
        (PoolHealth::Serving, _, ClaimGateState::Open) => ReadyAnswer::Ready,
    }
}

/// Whether the claim gate of the liveness rule lets the worker claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimGateState {
    Open,
    Closed,
}

#[cfg(test)]
mod tests;
