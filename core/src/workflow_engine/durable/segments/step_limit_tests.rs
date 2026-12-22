//! Tests of the step limit of a segment over a deploy that changes the declared
//! limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::QuarantineReason;
use crate::workflow_engine::durable::replay::ReplayCursor;
use crate::workflow_engine::durable::step_attempt_tests::turn;
use crate::workflow_engine::durable::tests::{recorded_now_step, DurableFixture};
use crate::workflow_engine::durable::{
    DurableBodyResult, DurableReplayOp, DurableRunOptions, DurableTurnOutcome,
};

/// The declared step limit before and after the deploy.
const LIMIT_BEFORE: i32 = 10;
const LIMIT_AFTER: i32 = 3;

/// Runs the next wake-up of the parent run in a build that declares
/// `segment_limit`. The code records the time `times` times, and starts a new
/// segment when one step is left.
async fn deployed_turn(
    fx: &DurableFixture,
    segment_limit: i32,
    times: usize,
) -> DurableTurnOutcome {
    let options = DurableRunOptions {
        max_steps_per_segment: segment_limit,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    turn(fx, &options, move |ctx| {
        Box::pin(async move {
            for _time in 0..times {
                if ctx.segment_steps_left() <= 1 {
                    return ctx.new_segment(b"{}".to_vec(), None);
                }
                let _now = ctx.now().await?;
            }
            Ok(DurableBodyResult::Yield)
        })
    })
    .await
    .expect("the wake-up runs")
}

/// The code did not change. The segment is longer than the new limit: it goes on
/// up to the limit that it got, and the next segment has the new limit.
#[tokio::test]
async fn a_deploy_that_lowers_the_step_limit_holds_from_the_next_segment() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let before = deployed_turn(&fx, LIMIT_BEFORE, 5).await;
    assert!(
        matches!(before, DurableTurnOutcome::Yield { steps_recorded: 5 }),
        "{before:?}"
    );

    let after = deployed_turn(&fx, LIMIT_AFTER, 6).await;
    assert!(
        matches!(after, DurableTurnOutcome::Yield { steps_recorded: 1 }),
        "the longer segment goes on: {after:?}"
    );
    for (times, steps) in [(20, 3), (20, 2)] {
        let seam = deployed_turn(&fx, LIMIT_AFTER, times).await;
        let DurableTurnOutcome::NewSegment { steps_recorded, .. } = seam else {
            panic!("the code starts a new segment at its limit: {seam:?}");
        };
        assert_eq!(steps_recorded, steps);
    }
}

/// A larger declared limit gives the segment more steps, and the body still
/// counts the steps left by the limit that the segment got.
#[test]
fn a_segment_holds_the_larger_one_of_its_two_limits() {
    for (declared, stored, holds) in [(3, 2, 3), (2, 3, 3)] {
        let mut cursor = ReplayCursor::new(1, 0, Some(declared), vec![], vec![]);
        cursor.keep_stored_step_limit(stored);
        assert_eq!(cursor.segment_steps_left(), stored);
        for step_seq in 1..=holds {
            let _new = cursor
                .advance(&DurableReplayOp::Now)
                .expect("the segment has room");
            cursor.register_persisted_step(recorded_now_step(step_seq), None);
        }
        let full = cursor
            .advance(&DurableReplayOp::Now)
            .expect_err("the segment is full");
        assert_eq!(full.reason(), QuarantineReason::SegmentFull);
    }
}
