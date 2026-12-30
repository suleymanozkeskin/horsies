//! The feed tap of a pool: the groups of a committed transaction reach the tap
//! in the order of their writes; a rolled-back transaction gives it nothing;
//! a pool with no tap reads nothing; the tap drops what passes its bound; a
//! refused read of the groups fails the commit with its own cause.

use std::sync::Arc;

use super::feed_tap::{FeedTap, TappedGroup, TAP_BYTES_MAXIMUM, TAP_GROUPS_MAXIMUM};
use super::{
    CheckoutClass, IsolationLevel, StatementFailure, TapFeedOutcome, Transience, WorkDeadline,
};
use crate::events::feed_codes::FeedEventKind;
use crate::feed::packed::decode_group;
use crate::feed::support::{event_of, feed_fixture, send_plain, PLAIN_TASK};
use crate::test_support::task_send_fixture::TaskSendFixture;

fn group_of(bytes: usize) -> TappedGroup {
    TappedGroup {
        event_count: 1,
        packed: vec![0; bytes],
    }
}

#[test]
fn the_tap_hands_over_its_groups_in_order_and_is_empty_after() {
    let tap = FeedTap::new();
    tap.keep(vec![group_of(1), group_of(2)]);
    tap.keep(vec![group_of(3)]);

    let lengths: Vec<usize> = tap.take().iter().map(|group| group.packed.len()).collect();

    assert_eq!(lengths, vec![1, 2, 3]);
    assert!(tap.take().is_empty());
    assert_eq!(tap.dropped_groups(), 0);
}

#[test]
fn the_tap_drops_and_counts_a_group_past_its_group_bound() {
    let tap = FeedTap::new();
    tap.keep((0..TAP_GROUPS_MAXIMUM + 2).map(|_| group_of(1)).collect());

    assert_eq!(tap.take().len(), TAP_GROUPS_MAXIMUM);
    assert_eq!(tap.dropped_groups(), 2);
}

#[test]
fn the_tap_drops_and_counts_a_group_past_its_byte_bound() {
    let tap = FeedTap::new();
    tap.keep(vec![group_of(TAP_BYTES_MAXIMUM), group_of(1)]);

    assert_eq!(tap.take().len(), 1);
    assert_eq!(tap.dropped_groups(), 1);
}

/// The test pool is `fx.core`: tap it, then run the production send.
fn tapped(fx: &TaskSendFixture) -> Arc<FeedTap> {
    let tap = Arc::new(FeedTap::new());
    assert_eq!(fx.core.tap_feed(Arc::clone(&tap)), TapFeedOutcome::Tapped);
    tap
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_send_gives_its_feed_group_to_the_tap() {
    let fx = feed_fixture().await;
    let tap = tapped(&fx);

    let run = send_plain(&fx, "one").await;

    let groups = tap.take();
    assert_eq!(groups.len(), 1, "one write statement, one group");
    let events = decode_group(&groups[0].packed, groups[0].event_count).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, FeedEventKind::TaskRunSent);
    assert_eq!(events[0].subject, Some(run));
    assert!(tap.take().is_empty(), "taken once");
    let _task = PLAIN_TASK;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_tap_on_one_pool_is_refused_and_the_first_keeps_the_events() {
    let fx = feed_fixture().await;
    let first = tapped(&fx);
    let second = Arc::new(FeedTap::new());

    assert_eq!(
        fx.core.tap_feed(Arc::clone(&second)),
        TapFeedOutcome::AlreadyTapped
    );
    let _run = send_plain(&fx, "one").await;

    assert_eq!(first.take().len(), 1);
    assert!(second.take().is_empty());
}

const INSERT_GROUP: &str = "INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     VALUES (pg_current_xact_id()::text::bigint, nextval('perennial.perennial_feed_pending_seq'), 1, $1)";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rolled_back_transaction_gives_the_tap_nothing_and_the_next_commit_gives_its_own() {
    let fx = feed_fixture().await;
    let tap = tapped(&fx);
    let deadline = WorkDeadline::caller_work(std::time::Duration::from_secs(30));
    let event = event_of(
        FeedEventKind::TaskRunSent,
        uuid::Uuid::from_u128(5),
        chrono::Utc::now(),
    );
    let bytes = crate::feed::packed::encode_event(&event).unwrap();
    let mut connection = fx.core.checkout(CheckoutClass::Batch).await.unwrap();

    for commit in [false, true] {
        let mut tx = connection
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .unwrap();
        tx.query_unnamed(
            "feed_tap_test_insert",
            INSERT_GROUP,
            &[super::ParameterType::Bytea],
            &[&bytes],
            deadline,
        )
        .await
        .unwrap();
        match commit {
            true => tx.commit(deadline).await.unwrap(),
            false => {
                let _rolled = tx.rollback(deadline).await;
            }
        }
        let kept = tap.take();
        assert_eq!(kept.len(), usize::from(commit), "commit: {commit}");
    }
}

/// The read of the feed groups before a commit fails for a cause that may clear
/// (here a lock that another session holds). The commit answers that cause, so
/// its caller runs the work again: nothing of the transaction committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_read_of_the_tap_fails_the_commit_with_its_own_cause() {
    let fx = feed_fixture().await;
    let tap = tapped(&fx);
    let deadline = WorkDeadline::caller_work(std::time::Duration::from_secs(30));
    let holder = crate::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute(
            "BEGIN; LOCK TABLE perennial.perennial_feed_pending IN ACCESS EXCLUSIVE MODE",
        )
        .await
        .expect("lock the feed groups");
    let mut connection = fx.core.checkout(CheckoutClass::Batch).await.unwrap();
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    tx.execute_unnamed(
        "feed_tap_test_lock_timeout",
        "SET LOCAL lock_timeout = '50ms'",
        &[],
        &[],
        deadline,
    )
    .await
    .unwrap();

    let failure = tx
        .commit(deadline)
        .await
        .expect_err("the groups cannot be read");

    assert!(
        matches!(failure, StatementFailure::StatementRefused { .. }),
        "{failure:?}"
    );
    assert_eq!(failure.statement(), "feed_tap_read_own_groups");
    assert_eq!(failure.transience(), Transience::Transient);
    assert!(tap.take().is_empty());
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("release the feed groups");
}
