//! The walks over every pair of a plain task run, with no run limit and with a
//! limit of one place.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::task_table::LimitOfTask;
use super::task_world::TaskWorld;
use super::walk::{walk, Share};

/// Each walk is divided over this many databases, which run at the same time.
const SHARES: usize = 4;

async fn walk_share(limit: LimitOfTask, index: usize) {
    let world = TaskWorld::new(limit).await;
    let report = walk(&world, Share { index, of: SHARES }).await;
    println!(
        "{limit:?}, share {index} of {SHARES}: {} pairs",
        report.pairs
    );
    world.teardown().await;
    report.expect_no_finding();
}

#[tokio::test]
async fn every_pair_of_a_task_run_is_as_its_table_says_share_1() {
    walk_share(LimitOfTask::NoLimit, 0).await;
}

#[tokio::test]
async fn every_pair_of_a_task_run_is_as_its_table_says_share_2() {
    walk_share(LimitOfTask::NoLimit, 1).await;
}

#[tokio::test]
async fn every_pair_of_a_task_run_is_as_its_table_says_share_3() {
    walk_share(LimitOfTask::NoLimit, 2).await;
}

#[tokio::test]
async fn every_pair_of_a_task_run_is_as_its_table_says_share_4() {
    walk_share(LimitOfTask::NoLimit, 3).await;
}

#[tokio::test]
async fn every_pair_of_a_limited_task_run_is_as_its_table_says_share_1() {
    walk_share(LimitOfTask::OnePlace, 0).await;
}

#[tokio::test]
async fn every_pair_of_a_limited_task_run_is_as_its_table_says_share_2() {
    walk_share(LimitOfTask::OnePlace, 1).await;
}

#[tokio::test]
async fn every_pair_of_a_limited_task_run_is_as_its_table_says_share_3() {
    walk_share(LimitOfTask::OnePlace, 2).await;
}

#[tokio::test]
async fn every_pair_of_a_limited_task_run_is_as_its_table_says_share_4() {
    walk_share(LimitOfTask::OnePlace, 3).await;
}
