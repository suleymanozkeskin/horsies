//! The test runtime as the clients see it: `TestRuntime.create`, its client
//! (`TestRuntime.app`), its clock, its faults and its operations.
//!
//! - [`TestRuntime`] and its types are the engine of
//!   [`crate::test_runtime`], re-exported here.
//! - [`refusal`] gives each failure of a test runtime operation its v9
//!   answer: a [`Refusal`](perennial_core_model::refusal::Refusal) with the subject
//!   `TEST_RUNTIME`, or a defect.
//! - [`wire`] is the wire form of the operations that a binding calls
//!   (`TestRuntime::run_wire`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod refusal;
pub mod wire;

pub use crate::test_runtime::{
    AsyncStandIn, AttemptView, BlockingStandIn, ClockError, CrashPoint, CreateTestRuntime,
    DatabaseStepStandIn, FaultNotMet, FaultsNotMet, RunUntilIdleError, StandInFailure,
    StandInRefused, StandInResult, StepError, StepFailure, TestClock, TestRuntime,
    TestRuntimeError, TestRuntimeInputs, DEFAULT_WAKE_UP_CRASH_LIMIT, RUN_UNTIL_IDLE_ITEMS_MAXIMUM,
    RUN_UNTIL_IDLE_ITEMS_MINIMUM,
};
pub use crate::test_runtime::{ConnectionRefused, GuardRefusal, WorkerBootRefused};
