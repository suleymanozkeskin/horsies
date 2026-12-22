//! The end-to-end scenarios of the Rust client, on live worker processes.
//!
//! Python is the oracle: each scenario here ports one scenario of `clients/python/tests/e2e/scenarios`, with every
//! check at the strength of the original. The scenario files are the tests of this crate (`tests/`).
//!
//! - [`harness`]: workers as processes (their own process group, their log in a file), bounded waits, the producer.
//! - [`ledger`]: what bodies did, in four tables of the scenario database.
//! - [`invariants`]: the reads of every page of a run and the checks of the catalog.
//! - [`helpers`], [`mix`]: the waits and reads that the scenarios share.
//! - [`liveness`]: the profile of the scenario workers and the bounds that follow from it.
//! - [`run_lock`]: the lock of a workflow run, held by a test.
//! - [`selection`]: the program, the seat mode and the build that a worker serves.
//! - [`programs`]: the definitions of each scenario.

pub mod flt_helpers;
pub mod generated;
pub mod harness;
pub mod helpers;
pub mod history_capture;
pub mod invariants;
pub mod ledger;
pub mod liveness;
pub mod mix;
pub mod mix_helpers;
pub mod mod_helpers;
pub mod obs_ver_helpers;
pub mod programs;
pub mod run_lock;
pub mod sch_helpers;
pub mod selection;
pub mod wrk_txn_helpers;

#[cfg(test)]
mod selftest;

/// One scenario test for each seat mode, ignored with `reason` (a scenario that a known defect stops):
/// `scenario_per_mode!(scenario, ignore = "the defect", [Isolated => name_isolated, ...])`.
#[macro_export]
macro_rules! scenario_per_mode_ignored {
    ($scenario:ident, ignore = $reason:literal, [$($mode:ident => $test:ident),+ $(,)?]) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            #[ignore = $reason]
            async fn $test() {
                $scenario($crate::selection::Mode::$mode).await
            }
        )+
    };
}

/// One scenario test for each seat mode: `scenario_per_mode!(scenario, [Isolated => name_isolated, ...])` makes a
/// test function for each pair, each running `scenario(mode)` on its own, so a scenario runs alone on a mode.
#[macro_export]
macro_rules! scenario_per_mode {
    ($scenario:ident, [$($mode:ident => $test:ident),+ $(,)?]) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $test() {
                $scenario($crate::selection::Mode::$mode).await
            }
        )+
    };
}
