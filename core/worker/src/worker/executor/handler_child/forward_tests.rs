//! The parent end of the notice pipeline: a batch of packed feed events that a
//! child committed becomes a feed notice on the event queue, decoded like a
//! feed read; a batch that does not decode, or a worker with no event queue,
//! forwards nothing and the counts say so.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::worker::executor::protocol::NoticeBatch;
use crate::worker::executor::supervisor::notice_route::NoticeSink;
use crate::worker::telemetry::{EventBatch, SentEventTypes, TelemetryOn, WorkerTelemetry};
use crate::worker_test_support::telemetry::counted_series_of;
use perennial_core_model::events::{FeedEventNotice, FeedNotice, OriginNotice, TaskRunNotice};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::feed::support::{feed_fixture, send_plain, PLAIN_TASK};
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::declared::{DeclaredNames, ErrorCodeValues};
use perennial_core_telemetry::telemetry::registry::{
    ProcessFacts, Registry, RegistryLabels, SampleValue, WorkerFacts,
};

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

fn telemetry_with_queue() -> (WorkerTelemetry, crate::worker::telemetry::EventQueue) {
    let (telemetry, queue, _registry) = telemetry_with_queue_and_registry();
    (telemetry, queue)
}

/// As [`telemetry_with_queue`], with the registry that holds its metrics.
fn telemetry_with_queue_and_registry() -> (
    WorkerTelemetry,
    crate::worker::telemetry::EventQueue,
    Arc<Registry>,
) {
    let registry = registry();
    let (on, queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        NonZeroUsize::new(16).unwrap(),
        crate::worker::telemetry::EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::all(),
    )
    .unwrap();
    (WorkerTelemetry::On(Arc::new(on)), queue, registry)
}

/// The series of `perennial.telemetry.events.dropped` that counted a drop: each
/// cause with its count.
fn dropped_by_cause(registry: &Registry) -> Vec<(String, u64)> {
    let mut series: Vec<(String, u64)> = counted_series_of(registry, MetricId::EventsDropped)
        .into_iter()
        .map(|(labels, value)| match value {
            SampleValue::Counter(count) => (labels[0].clone(), count),
            other => panic!("a counter of the drops: {other:?}"),
        })
        .collect();
    series.sort();
    series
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
    let tap = Arc::new(perennial_core_db::db::FeedTap::new());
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
    let perennial_core_model::events::AnyEvent::FeedNotice(FeedNotice { event }) =
        events[0].event();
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
    // The decoder counts an event after it put it on the queue, so the count can come after the event.
    let stats = until_stats(&forwarder, "the event is counted", |stats| {
        stats.events_offered > 0
    })
    .await;
    assert_eq!(stats.events_offered, 1);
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
    let tap = Arc::new(perennial_core_db::db::FeedTap::new());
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

#[tokio::test]
async fn a_batch_that_finds_the_batch_queue_full_counts_its_events_as_forwarder_queue_full() {
    let (telemetry, _queue, registry) = telemetry_with_queue_and_registry();
    let (forwarder, _waiting) = NoticeForwarder::without_decoder(1, telemetry);

    forwarder.offer(NoticeBatch::new(2, vec![0]).unwrap());
    assert_eq!(dropped_by_cause(&registry), vec![]);
    forwarder.offer(NoticeBatch::new(3, vec![0]).unwrap());

    assert_eq!(
        dropped_by_cause(&registry),
        vec![("forwarder_queue_full".to_owned(), 3)]
    );
    assert_eq!(forwarder.stats().batches_dropped, 1);
}

#[tokio::test]
async fn a_batch_that_finds_the_decoder_gone_counts_no_forwarder_queue_full() {
    let (telemetry, _queue, registry) = telemetry_with_queue_and_registry();
    let (forwarder, waiting) = NoticeForwarder::without_decoder(1, telemetry);
    drop(waiting);

    forwarder.offer(NoticeBatch::new(2, vec![0]).unwrap());

    assert_eq!(dropped_by_cause(&registry), vec![]);
    assert_eq!(forwarder.stats().batches_dropped, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_that_does_not_decode_counts_its_events_as_undecodable_group() {
    let fx = feed_fixture().await;
    let (telemetry, _queue, registry) = telemetry_with_queue_and_registry();
    let pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 2));
    let (forwarder, _decoder) = start_notice_forwarder(pool, StatementLog::Off, telemetry);

    forwarder.offer(NoticeBatch::new(2, vec![1, 2, 3]).unwrap());
    let _stats = until_stats(&forwarder, "the batch is counted", |stats| {
        stats.groups_undecodable == 1
    })
    .await;

    assert_eq!(
        dropped_by_cause(&registry),
        vec![("undecodable_group".to_owned(), 2)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_whose_names_are_not_read_counts_its_events_as_name_read_failed() {
    let fx = feed_fixture().await;
    let tap = Arc::new(perennial_core_db::db::FeedTap::new());
    let _tapped = fx.core.tap_feed(Arc::clone(&tap));
    let _run = send_plain(&fx, "one").await;
    let group = tap.take().remove(0);
    let events = usize::try_from(group.event_count).unwrap();
    let batch = NoticeBatch::new(events, group.packed).unwrap();
    let (telemetry, mut queue, registry) = telemetry_with_queue_and_registry();
    let unreachable = "postgresql://postgres@127.0.0.1:1/perennial_p3_gfin_unreachable";
    let pool = Arc::new(session_core_pool_for_test_url(unreachable, 1));
    let (forwarder, _decoder) = start_notice_forwarder(pool, StatementLog::Off, telemetry);

    forwarder.offer(batch);
    let stats = until_stats(&forwarder, "the names are not read", |stats| {
        stats.groups_facts_unread == 1
    })
    .await;

    assert_eq!(stats.events_offered, 0);
    assert!(queue.take_waiting(NonZeroUsize::new(4).unwrap()).is_empty());
    assert_eq!(
        dropped_by_cause(&registry),
        vec![(
            "name_read_failed".to_owned(),
            u64::try_from(events).unwrap()
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarder_drop_counts_nothing_when_the_worker_has_no_handler_child() {
    let registry = registry();
    let on = TelemetryOn::metrics_only(Arc::clone(&registry)).unwrap();
    let telemetry = WorkerTelemetry::On(Arc::new(on));
    let (forwarder, _waiting) = NoticeForwarder::without_decoder(1, telemetry);

    forwarder.offer(NoticeBatch::new(1, vec![0]).unwrap());
    forwarder.offer(NoticeBatch::new(1, vec![0]).unwrap());

    assert_eq!(dropped_by_cause(&registry), vec![]);
    assert_eq!(forwarder.stats().batches_dropped, 1);
}
