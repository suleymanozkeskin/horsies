//! What the things of Perennial are: names, codes, declarations, manifests, refusals and the codecs.
//!
//! An internal crate of Perennial, with no promise of a stable API. Use `perennial-engine`.

#![cfg_attr(any(test, feature = "test-support"), allow(clippy::unwrap_used))]
// Keep async futures on production paths under the clippy.toml threshold
// (`future-size-threshold = 16384`) so nested futures cannot regrow stack overflows.
#![cfg_attr(not(any(test, feature = "test-support")), deny(clippy::large_futures))]
// A function that awaits many futures of a few kilobytes passes that check and
// still has a frame of hundreds of kilobytes in a debug build
// (`stack-size-threshold`). `own_frame::in_own_frame` keeps such a frame small.
#![cfg_attr(
    not(any(test, feature = "test-support")),
    deny(clippy::large_stack_frames)
)]
// Production library code denies wildcard arms on enums; unit tests allow
// `other => panic!(...)`. Integration tests under `core/tests/` are separate
// crates that this attribute does not reach.
#![cfg_attr(
    not(any(test, feature = "test-support")),
    deny(clippy::wildcard_enum_match_arm)
)]
// Temporary while task-path, workflow-engine, and observability modules are deferred.
#![allow(dead_code, unused_imports)]
// The futures of `serve` nest deeply: the layout of a test that awaits it passes the default limit.
#![recursion_limit = "256"]

// The derives of `perennial-core-derive` name this crate by its own name.
extern crate self as perennial_core_model;

/// The allocator of the test program of this crate.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: model_test_support::allocator::CountingAllocator =
    model_test_support::allocator::CountingAllocator;
pub mod catalog;
pub mod caught_future;
pub mod check_words;
pub mod client_settings;
pub mod compiled_once;
pub mod core;
pub mod events;
pub mod line_output;
pub mod manifest;
pub mod manifest_schema;
#[cfg(any(test, feature = "test-support"))]
pub mod model_test_support;
pub mod own_frame;
pub mod process_exit;
pub mod refusal;
pub mod scheduler_manifest;
pub mod thread_end;
pub mod wire;
pub mod worker_manifest;
