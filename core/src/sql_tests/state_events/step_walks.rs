//! The walks over every pair of a step of a durable function: a step alone, and
//! one that holds the place that another step of its run waits for.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::standing::RunningSteps;
use super::step_table::{OwnerCode, OwnerCommand, StepEvent, StepWalk};
use super::step_world::StepWorld;
use super::walk::{walk, Share};
use perennial_core_model::catalog::CancelCause;

/// The walk of a step alone is divided over this many databases, which run at the
/// same time.
const SHARES_ALONE: usize = 6;
/// The same for the walk with a sibling, which has fewer pairs.
const SHARES_WITH_A_SIBLING: usize = 2;

async fn walk_share(step_walk: StepWalk, share: Share) {
    let world = Box::pin(StepWorld::new(step_walk)).await;
    let report = walk(&world, share).await;
    println!("{step_walk:?}, {share:?}: {}", report.counts());
    world.teardown().await;
    report.expect_no_finding();
}

async fn walk_alone(index: usize) {
    let of = SHARES_ALONE;
    walk_share(StepWalk::Alone, Share { index, of }).await;
}

async fn walk_with_a_sibling(index: usize) {
    let of = SHARES_WITH_A_SIBLING;
    walk_share(StepWalk::WithAWaitingSibling, Share { index, of }).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_1() {
    walk_alone(0).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_2() {
    walk_alone(1).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_3() {
    walk_alone(2).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_4() {
    walk_alone(3).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_5() {
    walk_alone(4).await;
}

#[tokio::test]
async fn every_pair_of_a_step_is_as_its_table_says_share_6() {
    walk_alone(5).await;
}

#[tokio::test]
async fn every_pair_of_a_step_with_a_waiting_sibling_is_as_its_table_says_share_1() {
    walk_with_a_sibling(0).await;
}

#[tokio::test]
async fn every_pair_of_a_step_with_a_waiting_sibling_is_as_its_table_says_share_2() {
    walk_with_a_sibling(1).await;
}

/// R32p: the end of a step that never ran names who cancelled it. The wake-up of
/// an ending owner and the begin of a claimed attempt write the same code.
#[tokio::test]
async fn a_cancelled_step_names_who_cancelled_it() {
    let cancel = StepEvent::Command(OwnerCommand::Cancel(RunningSteps::Finish));
    let turn = StepEvent::OwnerTurn;
    let cases = [
        (
            "the wake-up of the ending owner",
            vec![cancel, turn(OwnerCode::AwaitsTheStep)],
            CancelCause::CancelledByWorkflowEnding,
        ),
        (
            "a begin that meets the ending owner",
            vec![StepEvent::Claim, cancel, StepEvent::Begin],
            CancelCause::CancelledByWorkflowEnding,
        ),
        (
            "the code of the owner",
            vec![
                StepEvent::Command(OwnerCommand::Pause),
                StepEvent::Command(OwnerCommand::Resume),
                turn(OwnerCode::StopsTheStep),
            ],
            CancelCause::StoppedByWorkflowCode,
        ),
    ];
    let world = Box::pin(StepWorld::new(StepWalk::Alone)).await;
    let mut wrong = Vec::new();
    for (who, events, cause) in cases {
        let code = world.end_code_after(&events).await;
        if code.as_deref() != Some(cause.as_str()) {
            wrong.push(format!("{who} writes {code:?}, not {cause:?}"));
        }
    }
    world.teardown().await;
    assert!(wrong.is_empty(), "{}", wrong.join("; "));
}
