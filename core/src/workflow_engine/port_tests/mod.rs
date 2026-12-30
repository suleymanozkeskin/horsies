//! Live PostgreSQL integration suites for the 0.9.0 graph wake-up engine:
//! first-wake-up shape build, offline `check_inputs`, joins, skip propagation,
//! dataflow between nodes, stored values under a codec and their size, durable
//! sleeps and signal waits, child workflows, pause/resume/cancel/ending drain,
//! leaf-named step reads, and the parity with the durable engine.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

pub(crate) mod dropped_leaf;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod support;

#[cfg(any(test, feature = "test-support"))]
mod gated_wake_ups;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod run_end_support;
