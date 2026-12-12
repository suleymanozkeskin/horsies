//! The parent end of the notice pipeline: a batch of packed feed events that a
//! child committed becomes a feed notice on the event queue, decoded like a
//! feed read; a batch that does not decode, or a worker with no event queue,
//! forwards nothing and the counts say so.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::events::{FeedEventNotice, FeedNotice, OriginNotice, TaskRunNotice};
use crate::feed::support::{feed_fixture, send_plain, PLAIN_TASK};
use crate::telemetry::declared::{DeclaredNames, ErrorCodeValues};
use crate::telemetry::registry::{ProcessFacts, Registry, RegistryLabels, WorkerFacts};
use crate::telemetry::worker::{EventBatch, SentEventTypes, TelemetryOn, WorkerTelemetry};
use crate::worker::executor::protocol::NoticeBatch;
use crate::worker::executor::supervisor::notice_route::NoticeSink;

const WAIT: Duration = Duration::from_secs(10);

fn registry() -> Arc<Registry> {
    Arc::new(
        Registry::for_worker(RegistryLabels {
            tasks: DeclaredNames::none(),
            queues: DeclaredNames::none(),
            workflows: DeclaredNames::none(),
            schedules: DeclaredNames::none(),
            error_codes: ErrorCodeValues::none(),
            process: ProcessFacts::Worker(WorkerFacts {
                version: "0.9.0".to_owned(),
                profile: "default".to_owned(),
                worker_id: "worker-1".to_owned(),
            }),
        })
        .unwrap(),
    )
}

fn telemetry_with_queue() -> (WorkerTelemetry, crate::telemetry::worker::EventQueue) {
    let (on, queue) = TelemetryOn::with_event_queue(
        registry(),
        NonZeroUsize::new(16).unwrap(),
        SentEventTypes::all(),
    )
    .unwrap();
    (WorkerTelemetry::On(Arc::new(on)), queue)
}

async fn until_stats(
    forwarder: &NoticeForwarder,
    what: &str,
    ready: impl Fn(NoticeStatsSnapshot) -> bool,
) -> NoticeStatsSnapshot {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let stats = forwarder.stats();
        if ready(stats) {
            return stats;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}: {stats:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The committed send of a task is one feed group; the batch of its packed
/// events becomes one `FeedNotice` of the task run that was sent, with the
/// task name that the registry holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_group_becomes_one_feed_notice_with_the_names_of_its_registries() {
    let fx = feed_fixture().await;
    let tap = Arc::new(crate::db::FeedTap::new());
    let _tapped = fx.core.tap_feed(Arc::clone(&tap));
    let run = send_plain(&fx, "one").await;
    let group = tap.take().remove(0);
    let batch =
        NoticeBatch::new(usize::try_from(group.event_count).unwrap(), group.packed).unwrap();
    let (telemetry, mut queue) = telemetry_with_queue();
    let pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
    let (forwarder, _decoder) = start_notice_forwarder(pool, StatementLog::Off, telemetry);

    forwarder.offer(batch);
    let batch = tokio::time::timeout(WAIT, queue.next_batch(NonZeroUsize::new(4).unwrap()))
        .await
        .expect("the event reaches the queue");

    let EventBatch::Events(events) = batch else {
        panic!("one event: {batch:?}");
    };
    assert_eq!(events.len(), 1);
    let crate::events::AnyEvent::FeedNotice(FeedNotice { event }) = &events[0] else {
        panic!("a feed notice: {:?}", events[0]);
    };
    let FeedEventNotice::TaskRun {
        event:
            TaskRunNotice::Sent {
                run: sent,
                task_name,
                origin,
            },
    } = event
    else {
        panic!("a task run sent: {event:?}");
    };
    assert_eq!(*sent, run);
    assert_eq!(task_name.as_str(), PLAIN_TASK);
    assert!(matches!(origin, OriginNotice::SentByCaller), "{origin:?}");
    assert_eq!(forwarder.stats().events_offered, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_does_not_decode_forwards_nothing_and_is_counted() {
    let fx = feed_fixture().await;
    let (telemetry, mut queue) = telemetry_with_queue();
    let pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
    let (forwarder, _decoder) = start_notice_forwarder(pool, StatementLog::Off, telemetry);

    forwarder.offer(NoticeBatch::new(1, vec![1, 2, 3]).unwrap());
    let stats = until_stats(&forwarder, "the batch is counted", |stats| {
        stats.groups_undecodable == 1
    })
    .await;

    assert_eq!(stats.events_offered, 0);
    assert!(queue.take_waiting(NonZeroUsize::new(4).unwrap()).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_no_event_queue_builds_no_event() {
    let fx = feed_fixture().await;
    let tap = Arc::new(crate::db::FeedTap::new());
    let _tapped = fx.core.tap_feed(Arc::clone(&tap));
    let _run = send_plain(&fx, "one").await;
    let group = tap.take().remove(0);
    let batch =
        NoticeBatch::new(usize::try_from(group.event_count).unwrap(), group.packed).unwrap();
    let pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
    let (forwarder, _decoder) =
        start_notice_forwarder(pool, StatementLog::Off, WorkerTelemetry::Off);

    forwarder.offer(batch);
    // The decode ran when a second, undecodable batch is counted after it.
    forwarder.offer(NoticeBatch::new(1, vec![0]).unwrap());
    let stats = until_stats(&forwarder, "both batches are handled", |stats| {
        stats.groups_undecodable == 1
    })
    .await;

    assert_eq!(stats.events_offered, 0);
}
