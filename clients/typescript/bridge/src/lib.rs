//! The Node-API addon of the TypeScript client: the call bridge from Node and
//! Bun to perennial-core.
//!
//! Rules of the addon:
//! - Loading it starts nothing: no runtime, no thread, no connection.
//! - The addon is context-aware: the main thread and each `worker_threads`
//!   isolate load it in its own Node-API environment. A worker-thread isolate
//!   loads it for the pure functions of a task body; the core lives in the
//!   process of the main thread.
//! - Every operation runs on the core's process runtime.
//! - Every `unsafe` block states why it is sound in a `// SAFETY:` note; the
//!   lint `clippy::undocumented_unsafe_blocks` of the workspace (`Cargo.toml`
//!   at the root) refuses one without it.

#![cfg_attr(not(test), deny(clippy::large_futures))]
// The futures of `serve` nest deeply: the trait solver needs the same limit as the core to prove `Send` for them.
#![recursion_limit = "256"]
#![allow(
    clippy::needless_pass_by_value,
    reason = "napi-derive exports take owned N-API values by value"
)]
#![cfg_attr(
    test,
    allow(
        dead_code,
        reason = "napi-derive registers the exports only outside cfg(test)"
    )
)]

extern crate napi as _;

mod app_code;
mod attempt;
mod build_text;
mod call;
mod caller_tx;
mod child;
mod client;
mod declared_number;
mod durable_context;
#[cfg(all(test, not(target_env = "musl")))]
mod efficiency_alloc;
mod logging;
mod parse_config;
mod parse_definitions;
mod process_core;
mod pure;
mod run_work;
mod test_runtime;
mod type_plan;
mod value_codec;
mod values;
mod web_handler;
mod wire;

/// The allocator of musl targets (see `Cargo.toml`).
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Thread-local counting allocator for unit test allocation counts.
#[cfg(all(test, not(target_env = "musl")))]
#[global_allocator]
static TEST_ALLOCATOR: efficiency_alloc::CountingAllocator = efficiency_alloc::CountingAllocator;
