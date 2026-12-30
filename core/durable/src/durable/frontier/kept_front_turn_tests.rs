//! Tests of the turns of one lingering wake-up that share the ended front of
//! their segment ([`KeptFront`]): each turn has the record that a full read gives.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::kept_front::KeptFront;
use super::*;
use crate::durable::tests::DurableFixture;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The queued steps of the body, one after the other.
const STEPS: u8 = 4;

/// Runs [`STEPS`] queued steps, one after the other, and gives their outputs.
async fn steps_in_a_row(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let mut outputs = Vec::new();
    for _ in 0..STEPS {
        let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
        match ctx.run_task(request).await? {
            DurableStepOutcome::Succeeded(output) => outputs.extend(output),
            ended @ (DurableStepOutcome::Failed { .. }
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::KeptRunning { .. }) => panic!("the step ended {ended:?}"),
        }
    }
    Ok(DurableBodyResult::Completed(outputs))
}

/// One turn of the wake-up `begun` over the front `kept`.
async fn turn(fx: &DurableFixture, begun: &BegunWakeUp, kept: &KeptFront) -> DurableTurnOutcome {
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(Duration::from_secs(60)),
        kept_front: kept.clone(),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let pool = Arc::clone(&fx.pool);
    run_durable_wake_up(pool, StatementLog::Off, begun, &options, |ctx| {
        Box::pin(steps_in_a_row(ctx))
    })
    .await
    .expect("the turn runs")
    .outcome
}

/// A later turn of a wake-up gives its body the input bytes that the first turn
/// decoded: no second read, decode or copy of them.
#[tokio::test]
async fn a_later_turn_gives_the_body_the_kept_input() {
    let fx = DurableFixture::new().await;
    let input = [b"\"", vec![b'a'; 64 * 1024].as_slice(), b"\""].concat();
    let _run = fx.start_parent(&input).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let kept = KeptFront::default();
    let seen = Arc::new(Mutex::new(Vec::new()));
    for _turn in 0..3 {
        let options = DurableRunOptions {
            linger: LingerWindow::open_for(Duration::from_secs(60)),
            kept_front: kept.clone(),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        let (seen, expected) = (Arc::clone(&seen), input.clone());
        let report = run_durable_wake_up(
            Arc::clone(&fx.pool),
            StatementLog::Off,
            &begun,
            &options,
            move |ctx| {
                assert_eq!(ctx.input(), expected);
                seen.lock()
                    .expect("the seen inputs")
                    .push(ctx.input().as_ptr() as usize);
                Box::pin(steps_in_a_row(ctx))
            },
        )
        .await
        .expect("the turn runs");
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Lingering { .. }),
            "{:?}",
            report.outcome
        );
    }
    // `kept` holds the bytes for the whole test, so no other buffer can have their address.
    let held = kept.input().expect("a turn kept the input").plain.as_ptr() as usize;
    assert_eq!(*seen.lock().expect("the seen inputs"), vec![held; 3]);
}

/// After each end of a step, the turn that reads only the later steps knows what a
/// turn that reads the whole segment knows, and the body gets each output once.
#[tokio::test]
async fn a_turn_over_the_kept_front_has_the_record_of_a_full_read() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let kept = KeptFront::default();
    let first = turn(&fx, &begun, &kept).await;
    assert!(
        matches!(first, DurableTurnOutcome::Lingering { .. }),
        "{first:?}"
    );
    for ended in 1..STEPS {
        let _task = fx.complete_one_queued_task(&[b'0' + ended]).await;
        // The first turn takes the end from the inbox, the second reads it as ended.
        for _ in 0..2 {
            let again = turn(&fx, &begun, &kept).await;
            assert!(
                matches!(again, DurableTurnOutcome::Lingering { .. }),
                "{again:?}"
            );
        }
        let full = KeptFront::default();
        let _outcome = turn(&fx, &begun, &full).await;
        assert_eq!(kept.through(0), i32::from(ended));
        assert_eq!(full.through(0), i32::from(ended));
        assert_eq!(
            kept.steps_with(0, Vec::new()),
            full.steps_with(0, Vec::new())
        );
        assert_eq!(
            kept.outcomes_with(0, Vec::new()),
            full.outcomes_with(0, Vec::new())
        );
    }
    let _task = fx.complete_one_queued_task(&[b'0' + STEPS]).await;
    let last = turn(&fx, &begun, &kept).await;
    assert!(
        matches!(last, DurableTurnOutcome::Completed { .. }),
        "{last:?}"
    );
}
