//! Negative cases of the Perennial API v10 Rust crate. Each case is a module behind its own feature in `negative.rs`;
//! `run_negatives.sh` checks the control (no feature) and then each case alone, and each case must be refused.

pub mod fixtures;
pub mod negative;
