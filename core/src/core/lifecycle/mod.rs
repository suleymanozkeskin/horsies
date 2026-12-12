//! 0.9.0 task attempt lifecycle model.
//!
//! - [`attempt`]: queue states (`1..=7`), claim fences, unified
//!   `horsies_end_task_run` outcomes, child-process exit facts, and
//!   solo-at-once probation decisions.
//! - [`placement`]: attempt placement and slot-wait telemetry vocabulary used
//!   by executor pools.

pub mod attempt;
pub(crate) mod placement;
#[cfg(test)]
mod sql_tests;

pub use attempt::{
    decide_solo_probation, AttemptEndDecodeError, AttemptEndOutcome, AttemptFence,
    AttemptFenceError, AttemptQueueState, ExitFacts, ExitFactsError, SoloProbationDecision,
    MAX_SUSPECT_COUNT, MAX_TASK_ATTEMPTS,
};
#[cfg(test)]
pub(crate) use placement::AttemptPlacement;
pub(crate) use placement::SlotWait;

/// Row returned from PostgreSQL did not satisfy the lifecycle wire contract.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("terminalization outcome decode failed: {0}")]
pub struct OutcomeDecodeError(pub String);
