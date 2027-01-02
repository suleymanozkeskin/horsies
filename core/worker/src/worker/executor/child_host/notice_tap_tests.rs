//! The notice tap of a wake-up child: with `forwarded` in its init frame, the
//! feed events that its pools commit are kept and leave as `notice_events`
//! frames; with `not_forwarded` it reads and keeps nothing.

use std::num::NonZeroU32;

use super::frame_writer::FrameWriter;
use super::host::child_broker_config;
use super::wake_up_seat::{open_wake_up_database, tell_commits, StepConnections, WakeUpDatabase};
use crate::worker::executor::protocol::{
    ChildConnection, ChildFrame, ChildPool, NoticeForwarding, PoolMaxSize, PoolMinSize,
};
use perennial_core_db::db::{Growth, KeptOpen};
use perennial_core_durable::durable::StepPool;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_operations::client_calls::attempt::AttemptAppFacts;
use perennial_core_operations::operations::wire::operation::BuildFacts;
use perennial_core_store::feed::packed::decode_group;
use perennial_core_store::feed::support::{feed_fixture, send_plain_on};

fn child_pool() -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(0).unwrap(),
        max_size: PoolMaxSize::new(2).unwrap(),
        check: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarding_child_sends_the_feed_events_that_its_pool_committed_as_notice_frames() {
    let fx = feed_fixture().await;
    let config = child_broker_config(fx.pool.url(), &ChildConnection::default(), child_pool());
    let WakeUpDatabase::Open(core) = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::Forwarded,
        StepConnections::NoneOfTheirOwn,
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .unwrap() else {
        panic!("a child with a database opens its pool");
    };

    let first = send_plain_on(core.pool(), fx.period_14d_class, "one").await;
    let second = send_plain_on(core.pool(), fx.period_14d_class, "two").await;
    let frames = core.take_notice_frames();

    assert_eq!(frames.len(), 2, "one frame for the group of each commit");
    for (frame, run) in frames.iter().zip([first, second]) {
        let ChildFrame::NoticeEvents(batch) = frame else {
            panic!("a notice_events frame: {frame:?}");
        };
        let events = decode_group(batch.packed(), batch.event_count() as i16).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, FeedEventKind::TaskRunSent);
        assert_eq!(events[0].subject, Some(run));
    }
    assert!(core.take_notice_frames().is_empty(), "each group goes once");
}

/// A database step commits on the pool of the steps: its feed events leave as
/// notice frames too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarding_child_sends_the_feed_events_that_the_pool_of_its_steps_committed() {
    let fx = feed_fixture().await;
    let config = child_broker_config(fx.pool.url(), &ChildConnection::default(), child_pool());
    let WakeUpDatabase::Open(core) = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::Forwarded,
        StepConnections::Own(NonZeroU32::MIN),
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .unwrap() else {
        panic!("a child with a database opens its pool");
    };
    let StepPool::Separate { pool: steps } = core.step_pool() else {
        panic!("a child with connections for its steps opens their pool");
    };

    let run = send_plain_on(steps, fx.period_14d_class, "one").await;
    let frames = core.take_notice_frames();

    let [ChildFrame::NoticeEvents(batch)] = frames.as_slice() else {
        panic!("one notice_events frame: {frames:?}");
    };
    let events = decode_group(batch.packed(), batch.event_count() as i16).unwrap();
    assert_eq!(events[0].subject, Some(run));
}

/// The commit of a wake-up and the commit of a database step each ring the
/// bell of the child, also when no notice is forwarded: the worker orders the
/// feed soon after both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_of_each_pool_of_a_child_rings_its_bell() {
    let fx = feed_fixture().await;
    let config = child_broker_config(fx.pool.url(), &ChildConnection::default(), child_pool());
    let WakeUpDatabase::Open(core) = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::NotForwarded,
        StepConnections::Own(NonZeroU32::MIN),
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .unwrap() else {
        panic!("a child with a database opens its pool");
    };
    let StepPool::Separate { pool: steps } = core.step_pool() else {
        panic!("a child with connections for its steps opens their pool");
    };

    for (name, pool) in [("wake-ups", core.pool()), ("database steps", steps)] {
        let _run = send_plain_on(pool, fx.period_14d_class, name).await;
        tokio::time::timeout(std::time::Duration::from_secs(10), core.next_commit())
            .await
            .unwrap_or_else(|_| panic!("the commit of the pool of the {name} rang no bell"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_does_not_forward_keeps_and_sends_nothing() {
    let fx = feed_fixture().await;
    let config = child_broker_config(fx.pool.url(), &ChildConnection::default(), child_pool());
    let WakeUpDatabase::Open(core) = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::NotForwarded,
        StepConnections::NoneOfTheirOwn,
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .unwrap() else {
        panic!("a child with a database opens its pool");
    };

    let _run = send_plain_on(core.pool(), fx.period_14d_class, "one").await;

    assert!(core.take_notice_frames().is_empty());
}

/// A database step commits on the pool of the steps. The worker hears of that
/// commit while the wake-up runs, as of one on the pool of the wake-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_on_the_pool_of_the_steps_tells_the_worker_that_the_feed_has_news() {
    let fx = feed_fixture().await;
    let config = child_broker_config(fx.pool.url(), &ChildConnection::default(), child_pool());
    let WakeUpDatabase::Open(core) = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::NotForwarded,
        StepConnections::Own(NonZeroU32::MIN),
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .unwrap() else {
        panic!("a child with a database opens its pool");
    };
    let StepPool::Separate { pool: steps } = core.step_pool() else {
        panic!("a child with connections for its steps opens their pool");
    };
    let (writer, mut queued) = FrameWriter::without_thread(8);

    let _run = send_plain_on(steps, fx.period_14d_class, "one").await;

    let told = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            frame = queued.take() => frame,
            never = tell_commits(&core, &writer) => match never {},
        }
    })
    .await
    .expect("the commit of the step rings the bell");
    assert!(matches!(told, ChildFrame::FeedWritten), "{told:?}");
}
