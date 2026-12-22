//! The walks over every pair of a durable function run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_machine::RunMachine;
use super::run_starts::RunWalk;
use super::walk::{walk, Share};

/// The walk over the runs with no timer is divided over this many databases,
/// which run at the same time.
const SHARES: usize = 8;

async fn walk_share(kind: RunWalk, share: Share) {
    let machine = RunMachine::new(kind).await;
    let report = walk(&machine, share).await;
    println!("{kind:?}, {share:?}: {} pairs", report.pairs);
    machine.teardown().await;
    report.expect_no_finding();
}

/// One test for each share of the walk over the runs with no timer.
macro_rules! shares_of_the_walk {
    ($($name:ident: $index:expr,)+) => {
        $(
            #[tokio::test]
            async fn $name() {
                walk_share(RunWalk::NoTimer, Share { index: $index, of: SHARES }).await;
            }
        )+
    };
}

shares_of_the_walk! {
    every_pair_of_a_durable_run_is_as_its_table_says_share_1: 0,
    every_pair_of_a_durable_run_is_as_its_table_says_share_2: 1,
    every_pair_of_a_durable_run_is_as_its_table_says_share_3: 2,
    every_pair_of_a_durable_run_is_as_its_table_says_share_4: 3,
    every_pair_of_a_durable_run_is_as_its_table_says_share_5: 4,
    every_pair_of_a_durable_run_is_as_its_table_says_share_6: 5,
    every_pair_of_a_durable_run_is_as_its_table_says_share_7: 6,
    every_pair_of_a_durable_run_is_as_its_table_says_share_8: 7,
}

const FIRST_HALF: Share = Share { index: 0, of: 2 };
const SECOND_HALF: Share = Share { index: 1, of: 2 };

#[tokio::test]
async fn every_pair_of_a_run_with_a_deadline_is_as_its_table_says_first_half() {
    walk_share(RunWalk::Deadline, FIRST_HALF).await;
}

#[tokio::test]
async fn every_pair_of_a_run_with_a_deadline_is_as_its_table_says_second_half() {
    walk_share(RunWalk::Deadline, SECOND_HALF).await;
}

#[tokio::test]
async fn every_pair_of_a_run_with_an_end_request_is_as_its_table_says_first_half() {
    walk_share(RunWalk::EndRequest, FIRST_HALF).await;
}

#[tokio::test]
async fn every_pair_of_a_run_with_an_end_request_is_as_its_table_says_second_half() {
    walk_share(RunWalk::EndRequest, SECOND_HALF).await;
}

#[tokio::test]
async fn every_pair_of_a_run_with_a_parent_is_as_its_table_says_first_half() {
    walk_share(RunWalk::Parent, FIRST_HALF).await;
}

#[tokio::test]
async fn every_pair_of_a_run_with_a_parent_is_as_its_table_says_second_half() {
    walk_share(RunWalk::Parent, SECOND_HALF).await;
}
