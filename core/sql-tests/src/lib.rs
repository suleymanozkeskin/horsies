//! The database tests of the core that need more than one of its layers. The crate has only test code, and it is never published.

#![cfg_attr(test, allow(clippy::unwrap_used))]
#![recursion_limit = "256"]

/// The allocator of the test program of this crate.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: perennial_core_model::model_test_support::allocator::CountingAllocator =
    perennial_core_model::model_test_support::allocator::CountingAllocator;
#[cfg(test)]
mod sql_tests;
