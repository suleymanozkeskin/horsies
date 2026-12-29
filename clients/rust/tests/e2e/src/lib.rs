//! The end-to-end scenarios of the Rust client, on live worker processes.
//!
//! Python is the oracle: each scenario here ports one scenario of `clients/python/tests/e2e/scenarios`, with every
//! check at the strength of the original. The scenario files are the tests of this crate (`tests/`).
//!
//! - [`harness`]: workers as processes (their own process group, their log in a file), bounded waits, the producer.
//! - [`ledger`]: what bodies did, in four tables of the scenario database.
//! - [`lost_sessions`]: a database session of a live worker that the server ends inside one statement.
//! - [`invariants`]: the reads of every page of a run and the checks of the catalog.
//! - [`helpers`], [`mix`]: the waits and reads that the scenarios share.
//! - [`claim_writes`], [`exit_watch`], [`function_calls`], [`worker_outage`]: the late writes of a lost claim, the exit
//!   times of child processes, the counted calls of an SQL function, and the database outage of one worker.
//! - [`held_wake_up_end`]: a test transaction that holds the end of a wake-up, and the statements that wait for it.
//! - [`waiting_entry`]: the queue entry of a task run that waits for a claim.
//! - [`liveness`]: the profile of the scenario workers and the bounds that follow from it.
//! - [`run_lock`]: the lock of a workflow run, held by a test.
//! - [`selection`]: the program, the seat mode and the build that a worker serves.
//! - [`programs`]: the definitions of each scenario.

pub mod claim_writes;
pub mod exit_watch;
pub mod flt_helpers;
pub mod function_calls;
pub mod generated;
pub mod harness;
pub mod held_wake_up_end;
pub mod helpers;
pub mod history_capture;
pub mod invariants;
pub mod ledger;
pub mod liveness;
pub mod lost_sessions;
pub mod mix;
pub mod mix_helpers;
pub mod mod_helpers;
pub mod obs_ver_helpers;
pub mod programs;
pub mod run_lock;
pub mod sch_helpers;
pub mod selection;
pub mod waiting_entry;
pub mod worker_outage;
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
