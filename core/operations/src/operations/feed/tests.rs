//! Tests of the feed operations: each refusal code, the window of a read, the
//! wait of a read and its end at close.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;

use super::*;
use crate::operations::commands::test_kit::{
    app_on, defect_of, refusal_of, run_first, run_under, seam_of, LostReplyHooks,
};
use crate::operations::CoreOperation;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::refusal::{CallField, DefectCause, RefusalKind};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::good_reads::LastGoodRead;
use perennial_core_store::feed::position::FeedPosition;
use perennial_core_store::feed::reader::FeedReadError;
use perennial_core_store::feed::sequencer::{sequence_once, SequenceBatch, SequenceScope};
use perennial_core_store::feed::support::{feed_fixture, send_plain};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn reader(text: &str) -> FeedReaderName {
    FeedReaderName::parse(text).expect("a reader name")
}

fn lag() -> FeedMaxLag {
    FeedMaxLag::new(Duration::from_secs(60)).expect("a lag")
}

fn end_of(group: i64) -> FeedPositionText {
    FeedPositionText::end_of_group(group)
}

async fn sequence(fx: &TaskSendFixture) {
    let _moved = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
}

fn register(name: &str, start: FeedStartAt) -> RegisterFeedReader {
    RegisterFeedReader {
        name: reader(name),
        start,
        max_lag: lag(),
    }
}

fn read(name: &str, after: FeedPositionText, wait: Duration) -> ReadFeed {
    ReadFeed {
        name: reader(name),
        after,
        max_wait: MaxWait(wait),
    }
}

/// A read that met a fault is tried again with the rest of its bound, and it notes
/// its good looks, from which the retry counts.
#[tokio::test]
async fn a_try_of_a_read_waits_only_for_the_rest_of_the_bound_of_the_call() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    let registered = run_first(&on, register("rest", FeedStartAt::Now))
        .await
        .expect("registers");
    let max_wait = Duration::from_secs(60);
    let op = read("rest", registered.position, max_wait);
    assert_eq!(op.outside_wait(), OutsideWait::AtMost(max_wait));
    let rest = WaitTry::alone(Duration::from_millis(300));
    let good_reads = rest.good_reads.clone();

    let started = Instant::now();
    let answer = op
        .apply_try_of_wait(&on, CallMode::FIRST_FROM_APP, rest)
        .await
        .expect("the try reads");

    let took = started.elapsed();
    assert!(matches!(answer, FeedReadAnswer::Empty { .. }), "{answer:?}");
    assert!(
        took >= Duration::from_millis(250) && took < Duration::from_secs(20),
        "{took:?}"
    );
    assert_ne!(good_reads.last(), LastGoodRead::None);
}

#[tokio::test]
async fn a_reader_registers_once_and_a_second_registration_answers_the_stored_position() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    let first = run_first(&on, register("r", FeedStartAt::Now))
        .await
        .expect("registers");
    assert_eq!(first.position, end_of(0));
    assert!(!first.already_registered);
    let second = run_first(&on, register("r", FeedStartAt::Oldest))
        .await
        .expect("answers");
    assert!(second.already_registered);
    assert_eq!(second.position, first.position);
}

#[tokio::test]
async fn a_start_position_outside_the_feed_is_refused_with_its_own_code() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    let refusal =
        refusal_of(run_first(&on, register("ahead", FeedStartAt::After(end_of(50)))).await);
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::FeedStartPositionOutOfRange,
            field: CallField::Start
        }
    );
}

#[tokio::test]
async fn a_reader_is_removed_once_and_a_second_removal_finds_it_absent() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, register("gone", FeedStartAt::Now))
        .await
        .expect("registers");
    let first = run_first(
        &on,
        UnregisterFeedReader {
            name: reader("gone"),
        },
    )
    .await
    .expect("removes");
    assert!(!first.already_absent);
    let second = run_first(
        &on,
        UnregisterFeedReader {
            name: reader("gone"),
        },
    )
    .await
    .expect("answers");
    assert!(second.already_absent);
}

#[tokio::test]
async fn a_read_of_a_reader_that_is_not_registered_is_refused() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    let refusal = refusal_of(run_first(&on, read("nobody", end_of(0), Duration::ZERO)).await);
    assert_eq!(refusal.kind, RefusalKind::FeedReaderNotRegistered);
}

#[tokio::test]
async fn a_read_after_a_position_above_the_feed_is_refused_as_ahead() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, register("ahead", FeedStartAt::Now))
        .await
        .expect("registers");
    let refusal = refusal_of(run_first(&on, read("ahead", end_of(99), Duration::ZERO)).await);
    assert_eq!(refusal.kind, RefusalKind::FeedPositionAheadOfReader);
}

#[tokio::test]
async fn a_read_with_no_event_and_no_wait_answers_empty_at_its_position() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, register("idle", FeedStartAt::Now))
        .await
        .expect("registers");
    let answer = run_first(&on, read("idle", end_of(0), Duration::ZERO))
        .await
        .expect("reads");
    assert_eq!(
        answer,
        FeedReadAnswer::Empty {
            position: end_of(0)
        }
    );
}

#[tokio::test]
async fn a_read_gives_the_events_after_its_position_decoded_and_the_next_read_finds_none() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, register("window", FeedStartAt::Now))
        .await
        .expect("registers");
    let _run = send_plain(&fx, "event").await;
    sequence(&fx).await;
    let answer = run_first(&on, read("window", end_of(0), Duration::ZERO))
        .await
        .expect("reads");
    let FeedReadAnswer::Window(window) = answer else {
        panic!("expected a window")
    };
    assert_eq!(window.events.len(), 1);
    assert_eq!(window.last_position, window.events[0].position);
    let next = run_first(&on, read("window", window.last_position, Duration::ZERO))
        .await
        .expect("reads");
    assert_eq!(
        next,
        FeedReadAnswer::Empty {
            position: window.last_position
        }
    );
}

#[tokio::test]
async fn a_waiting_read_ends_when_a_group_arrives_before_its_wait_is_over() {
    let fx = feed_fixture().await;
    let on = Arc::new(app_on(fx.pool.url()).await);
    run_first(&on, register("wait", FeedStartAt::Now))
        .await
        .expect("registers");
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            run_first(&on, read("wait", end_of(0), Duration::from_secs(30))).await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let started = Instant::now();
    let _run = send_plain(&fx, "late").await;
    sequence(&fx).await;
    let answer = waiting.await.expect("the task ends").expect("reads");
    assert!(matches!(answer, FeedReadAnswer::Window(_)));
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn the_close_of_the_client_ends_a_waiting_read_with_a_defect() {
    let fx = feed_fixture().await;
    let on = Arc::new(app_on(fx.pool.url()).await);
    run_first(&on, register("closing", FeedStartAt::Now))
        .await
        .expect("registers");
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            AssertUnwindSafe(run_first(
                &on,
                read("closing", end_of(0), Duration::from_secs(60)),
            ))
            .catch_unwind()
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    on.calls().cancel();
    let outcome = waiting.await.expect("the task ends");
    let payload = outcome.expect_err("the read ends with a defect");
    assert_eq!(
        defect_of(payload).cause,
        DefectCause::ClientClosedDuringCall
    );
}

#[tokio::test]
async fn a_lost_reply_of_a_read_answers_call_again() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, register("lost", FeedStartAt::Now))
        .await
        .expect("registers");
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::ReadFeed);
    let lost = refusal_of(
        run_under(
            &on,
            read("lost", end_of(0), Duration::ZERO),
            &seam_of(&hooks),
        )
        .await,
    );
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownCallAgain);
}

#[tokio::test]
async fn the_position_of_the_feed_is_the_end_of_its_last_group() {
    let fx = feed_fixture().await;
    let on = app_on(fx.pool.url()).await;
    assert_eq!(
        run_first(&on, ReadFeedPosition).await.expect("reads"),
        end_of(0)
    );
    let _run = send_plain(&fx, "position").await;
    sequence(&fx).await;
    assert_eq!(
        run_first(&on, ReadFeedPosition).await.expect("reads"),
        end_of(1)
    );
}

#[test]
fn a_gap_names_the_position_to_resume_after_and_a_position_past_a_group_end_is_ahead() {
    let site = CallSite {
        call: CallName::ReadFeed,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::CallAgain,
    };
    let resume = FeedPosition::end_of_group(7).expect("a position");
    let gap = FeedReadError::Gap {
        after: FeedPosition::end_of_group(2).expect("a position"),
        resume_after: resume,
    };
    match gap.failure(&site) {
        Failure::Refused { kind, .. } => assert_eq!(
            kind,
            RefusalKind::FeedGap {
                lowest_position: resume.to_form()
            }
        ),
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
    let past = FeedReadError::PositionPastGroupEnd {
        after: FeedPosition::of_event(1, 3).expect("a position"),
        event_count: 2,
    };
    match past.failure(&site) {
        Failure::Refused { kind, .. } => {
            assert_eq!(kind, RefusalKind::FeedPositionAheadOfReader);
        }
        Failure::Defect(defect) => panic!("expected a refusal, met {defect:?}"),
    }
}

#[test]
fn the_refusals_of_the_feed_operations_are_the_expected_sets() {
    assert!(ReadFeed::REFUSALS.contains(&RefusalCode::FeedGap));
    assert!(ReadFeed::REFUSALS.contains(&RefusalCode::FeedReaderNotRegistered));
    assert!(ReadFeed::REFUSALS.contains(&RefusalCode::FeedPositionAheadOfReader));
    assert!(RegisterFeedReader::REFUSALS.contains(&RefusalCode::OutcomeUnknownCallAgain));
    assert!(!RegisterFeedReader::REFUSALS.contains(&RefusalCode::FeedGap));
    assert!(!ReadFeedPosition::REFUSALS.contains(&RefusalCode::InputRefused));
    assert!(ReadFeedPosition::REFUSALS.contains(&RefusalCode::DatabaseUnreachable));
}
