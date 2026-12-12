//! The parent end of the notice pipeline: the feed events that this worker's
//! transactions committed, decoded and offered to the event queue of the
//! handler child.
//!
//! Sources: the wake-up children send `notice_events` frames
//! ([`NoticeForwarder`] is their [`NoticeSink`]), and the parent's own pool
//! can tap its commits the same way ([`NoticeForwarder::offer`]). Each batch
//! is the packed events of one feed group. The forwarder decodes it with the
//! feed decoder (the same decode as a feed read, with the registry names read
//! in one batched read per group and kept in a name cache), converts each
//! event into the wire event ([`notice_of`]) and offers it to the event
//! queue. Nothing waits on a handler:
//!
//! - A full batch queue drops the batch ([`NoticeStats::batches_dropped`]).
//! - A group that does not decode, a read of names that fails, or an event
//!   with no wire form drops what it covers and counts it. The feed holds
//!   every such event.
//! - Events of external client processes are not here: they are on the feed
//!   read only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;

use crate::broker::core_rows::StatementLog;
use crate::db::CorePool;
use crate::events::{notice_of, FeedNotice};
use crate::feed::decode::{decode_event, needs_of, read_facts, DecodeFacts, NameCache};
use crate::feed::packed::{decode_group, PackedEvent};
use crate::telemetry::worker::{Emitted, WorkerTelemetry};
use crate::worker::executor::protocol::NoticeBatch;
use crate::worker::executor::supervisor::notice_route::NoticeSink;

/// The most batches that wait for the decoder. A batch is the packed events
/// of one feed group: 58 bytes of head and the data and the reason of each
/// event. The bound holds a burst of the wake-ups of one worker (one batch
/// per group); a batch over it is dropped and counted.
pub const NOTICE_BATCH_QUEUE: NonZeroUsize = match NonZeroUsize::new(1_024) {
    Some(batches) => batches,
    None => panic!("1,024 is not zero"),
};

/// What the forwarder did, since it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NoticeStatsSnapshot {
    /// Batches dropped because the batch queue was full.
    pub batches_dropped: u64,
    /// Groups whose bytes did not decode.
    pub groups_undecodable: u64,
    /// Groups dropped because the read of the registry names failed.
    pub groups_facts_unread: u64,
    /// Events that no feed decode or no wire form covers.
    pub events_refused: u64,
    /// Events offered to the event queue.
    pub events_offered: u64,
}

#[derive(Debug, Default)]
struct Counts {
    batches_dropped: AtomicU64,
    groups_undecodable: AtomicU64,
    groups_facts_unread: AtomicU64,
    events_refused: AtomicU64,
    events_offered: AtomicU64,
}

impl Counts {
    fn add(counter: &AtomicU64, amount: u64) {
        let _before = counter.fetch_add(amount, Ordering::Relaxed);
    }
}

/// The sink of the notice batches of a worker.
pub struct NoticeForwarder {
    batches: mpsc::Sender<NoticeBatch>,
    counts: Arc<Counts>,
}

impl NoticeSink for NoticeForwarder {
    fn offer(&self, batch: NoticeBatch) {
        match self.batches.try_send(batch) {
            Ok(()) => {}
            Err(TrySendError::Full(_dropped) | TrySendError::Closed(_dropped)) => {
                Counts::add(&self.counts.batches_dropped, 1);
            }
        }
    }
}

impl NoticeForwarder {
    /// What the forwarder did so far.
    pub fn stats(&self) -> NoticeStatsSnapshot {
        let counts = &self.counts;
        NoticeStatsSnapshot {
            batches_dropped: counts.batches_dropped.load(Ordering::Relaxed),
            groups_undecodable: counts.groups_undecodable.load(Ordering::Relaxed),
            groups_facts_unread: counts.groups_facts_unread.load(Ordering::Relaxed),
            events_refused: counts.events_refused.load(Ordering::Relaxed),
            events_offered: counts.events_offered.load(Ordering::Relaxed),
        }
    }
}

/// The running decoder of a forwarder. Dropping it aborts the task.
pub struct NoticeDecoder {
    task: JoinHandle<()>,
}

impl Drop for NoticeDecoder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Start the forwarder of a worker on the current runtime: the batches that
/// its sink takes are decoded with the names read through `pool`, and the
/// events go to the event queue of `telemetry`.
pub fn start_notice_forwarder(
    pool: Arc<CorePool>,
    log: StatementLog,
    telemetry: WorkerTelemetry,
) -> (Arc<NoticeForwarder>, NoticeDecoder) {
    let (batches, waiting) = mpsc::channel(NOTICE_BATCH_QUEUE.get());
    let counts = Arc::new(Counts::default());
    let forwarder = Arc::new(NoticeForwarder {
        batches,
        counts: Arc::clone(&counts),
    });
    let task = tokio::spawn(decode_batches(Decoding {
        waiting,
        pool,
        log,
        telemetry,
        counts,
    }));
    (forwarder, NoticeDecoder { task })
}

struct Decoding {
    waiting: mpsc::Receiver<NoticeBatch>,
    pool: Arc<CorePool>,
    log: StatementLog,
    telemetry: WorkerTelemetry,
    counts: Arc<Counts>,
}

/// Decode each batch until the forwarder is dropped and the queue is empty.
async fn decode_batches(mut decoding: Decoding) {
    let cache = NameCache::default();
    while let Some(batch) = decoding.waiting.recv().await {
        forward_batch(&decoding, &cache, &batch).await;
    }
}

async fn forward_batch(decoding: &Decoding, cache: &NameCache, batch: &NoticeBatch) {
    let counts = &decoding.counts;
    let events = match decode_events(batch) {
        Ok(events) => events,
        Err(failure) => {
            tracing::error!(
                "a notice batch does not decode, so its events are not forwarded: {failure}"
            );
            Counts::add(&counts.groups_undecodable, 1);
            return;
        }
    };
    let needs = needs_of(&events);
    let facts = match read_facts(&decoding.pool, decoding.log, cache, &needs).await {
        Ok(facts) => facts,
        Err(failure) => {
            tracing::warn!("the names of a notice batch were not read, so its events are not forwarded: {failure}");
            Counts::add(&counts.groups_facts_unread, 1);
            return;
        }
    };
    for event in &events {
        match notice_event(event, &facts) {
            Ok(notice) => offer(decoding, notice),
            Err(failure) => {
                tracing::error!("a feed event is not forwarded: {failure}");
                Counts::add(&counts.events_refused, 1);
            }
        }
    }
}

fn decode_events(batch: &NoticeBatch) -> Result<Vec<PackedEvent>, String> {
    let count = i16::try_from(batch.event_count())
        .map_err(|_over| "the event count does not fit a smallint".to_owned())?;
    decode_group(batch.packed(), count).map_err(|failure| failure.to_string())
}

fn notice_event(event: &PackedEvent, facts: &DecodeFacts) -> Result<FeedNotice, String> {
    let feed_event = decode_event(event, facts).map_err(|failure| failure.to_string())?;
    notice_of(&feed_event).map_err(|failure| failure.to_string())
}

/// Offer `notice` to the event queue, when the worker has one that takes the
/// type.
fn offer(decoding: &Decoding, notice: FeedNotice) {
    match &decoding.telemetry {
        WorkerTelemetry::Off => {}
        WorkerTelemetry::On(on) => {
            let emitted = on.emit(|| notice);
            match emitted {
                Emitted::Offered(_) => Counts::add(&decoding.counts.events_offered, 1),
                Emitted::NotBuilt | Emitted::TypeNotSent => {}
            }
        }
    }
}
