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
//! - A full batch queue drops the batch ([`NoticeStats::batches_dropped`]) and
//!   counts its events as `forwarder_queue_full`.
//! - A group that does not decode counts its events as `undecodable_group`,
//!   and a read of names that fails counts them as `name_read_failed`
//!   (`perennial.telemetry.events.dropped{cause}`). An event with no wire form
//!   is dropped and counted in the forwarder's own counter only. The feed
//!   holds every such event.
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
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::worker::executor::protocol::{NoticeBatch, StoredNoticeCountRefused};
use crate::worker::executor::supervisor::notice_route::NoticeSink;
use crate::worker::telemetry::{Emitted, ForwarderDrop, WorkerTelemetry};
use perennial_core_db::db::{CorePool, FeedTap, TapFeedOutcome};
use perennial_core_model::events::FeedNotice;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::feed::decode::{
    decode_event, needs_of, read_facts, DecodeFacts, NameCache,
};
use perennial_core_store::feed::notices::notice_of;
use perennial_core_store::feed::packed::{decode_group, PackedEvent};

/// The most batches that wait for the decoder. A batch is the packed events
/// of one feed group: 58 bytes of head and the data and the reason of each
/// event. The bound holds a burst of the wake-ups of one worker (one batch
/// per group); a batch over it is dropped and counted.
pub const NOTICE_BATCH_QUEUE: NonZeroUsize = match NonZeroUsize::new(1_024) {
    Some(batches) => batches,
    None => panic!("1,024 is not zero"),
};

#[cfg(any(test, feature = "test-support"))]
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
    telemetry: WorkerTelemetry,
}

impl NoticeSink for NoticeForwarder {
    /// A batch that finds the batch queue full is dropped and counted. A
    /// batch that finds the decoder gone (the worker stops) is dropped and
    /// counted in the forwarder's own counter only: it is no queue-full drop.
    fn offer(&self, batch: NoticeBatch) {
        match self.batches.try_send(batch) {
            Ok(()) => {}
            Err(TrySendError::Full(dropped)) => {
                Counts::add(&self.counts.batches_dropped, 1);
                count_forwarder_drop(
                    &self.telemetry,
                    ForwarderDrop::BatchQueueFull,
                    dropped.event_count(),
                );
            }
            Err(TrySendError::Closed(_dropped)) => {
                Counts::add(&self.counts.batches_dropped, 1);
            }
        }
    }
}

/// Count `events` dropped notices of the forwarder under `cause`.
fn count_forwarder_drop(telemetry: &WorkerTelemetry, cause: ForwarderDrop, events: usize) {
    match telemetry {
        WorkerTelemetry::Off => {}
        WorkerTelemetry::On(on) => on.forwarder_dropped(cause, events),
    }
}

impl NoticeForwarder {
    #[cfg(any(test, feature = "test-support"))]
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

#[cfg(any(test, feature = "test-support"))]
impl NoticeForwarder {
    /// A forwarder whose batch queue holds `capacity` batches and has no
    /// decoder: the queued batches wait in the returned receiver.
    pub fn without_decoder(
        capacity: usize,
        telemetry: WorkerTelemetry,
    ) -> (Self, mpsc::Receiver<NoticeBatch>) {
        let (batches, waiting) = mpsc::channel(capacity);
        let forwarder = Self {
            batches,
            counts: Arc::new(Counts::default()),
            telemetry,
        };
        (forwarder, waiting)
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
        telemetry: telemetry.clone(),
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
            count_forwarder_drop(
                &decoding.telemetry,
                ForwarderDrop::UndecodableGroup,
                batch.event_count(),
            );
            return;
        }
    };
    let needs = needs_of(&events);
    let facts = match read_facts(&decoding.pool, decoding.log, cache, &needs).await {
        Ok(facts) => facts,
        Err(failure) => {
            tracing::warn!("the names of a notice batch were not read, so its events are not forwarded: {failure}");
            Counts::add(&counts.groups_facts_unread, 1);
            count_forwarder_drop(
                &decoding.telemetry,
                ForwarderDrop::NameReadFailed,
                events.len(),
            );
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

/// How often the pump of a parent tap takes the groups that the commits of
/// the parent pools kept. It is the longest delay that a committed event
/// waits before the forwarder gets it.
pub const PARENT_TAP_PUMP_INTERVAL: Duration = Duration::from_millis(50);

/// A pool that already had a tap, so the parent tap cannot take its events.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the {pool} pool of the worker already taps its feed events, so its commits cannot reach the \
     event handlers"
)]
pub struct ParentTapRefused {
    /// The name of the pool.
    pub pool: &'static str,
}

/// The tap of the parent pools of a worker and the task that gives its
/// groups to the forwarder. The events that the parent commits itself (the
/// end of a task, an incident, a scheduler fire, a reaper end) take this
/// path; the events of the children take the `notice_events` frames.
pub struct ParentTap {
    tap: Arc<FeedTap>,
    forwarder: Arc<NoticeForwarder>,
    stop: CancellationToken,
    task: super::AbortOnDrop,
}

impl ParentTap {
    /// Tap `pools` (each with its name, for an error) into one tap, and start
    /// the task that gives its groups to `forwarder` every
    /// [`PARENT_TAP_PUMP_INTERVAL`]. Runs on the current runtime.
    ///
    /// A pool that appears twice in `pools` (one pool serves two purposes) is
    /// tapped once.
    ///
    /// Errors: [`ParentTapRefused`] for the first pool that already had a
    /// tap. A pool that was tapped before it keeps the tap.
    pub fn start(
        pools: &[(&'static str, Arc<CorePool>)],
        forwarder: Arc<NoticeForwarder>,
    ) -> Result<Self, ParentTapRefused> {
        let tap = Arc::new(FeedTap::new());
        let mut tapped: Vec<&Arc<CorePool>> = Vec::with_capacity(pools.len());
        for (name, pool) in pools {
            // A worker may use one pool for two purposes: it taps once.
            if tapped.iter().any(|seen| Arc::ptr_eq(seen, pool)) {
                continue;
            }
            tapped.push(pool);
            match pool.tap_feed(Arc::clone(&tap)) {
                TapFeedOutcome::Tapped => {}
                TapFeedOutcome::AlreadyTapped => return Err(ParentTapRefused { pool: name }),
            }
        }
        let stop = CancellationToken::new();
        let task = super::AbortOnDrop(tokio::spawn(pump_tap(
            Arc::clone(&tap),
            Arc::clone(&forwarder),
            stop.clone(),
        )));
        Ok(Self {
            tap,
            forwarder,
            stop,
            task,
        })
    }

    /// Stop the pump after one last pass over the groups that the tap holds.
    /// Call it after the last commit of the parent.
    pub async fn stop(mut self) {
        self.stop.cancel();
        match (&mut self.task.0).await {
            Ok(()) => {}
            Err(joined) => {
                tracing::error!("the pump of the parent feed tap ended abnormally: {joined}");
            }
        }
        give_groups(&self.tap, &self.forwarder);
    }
}

async fn pump_tap(tap: Arc<FeedTap>, forwarder: Arc<NoticeForwarder>, stop: CancellationToken) {
    let mut dropped_seen = 0_u64;
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(PARENT_TAP_PUMP_INTERVAL) => {}
        }
        give_groups(&tap, &forwarder);
        let dropped_now = tap.dropped_groups();
        if dropped_now > dropped_seen {
            tracing::warn!(
                "the feed tap of the worker dropped {} groups at its bound; the feed holds their \
                 events",
                dropped_now - dropped_seen
            );
            dropped_seen = dropped_now;
        }
    }
}

/// Offer each group of `tap` to `forwarder` as one batch.
fn give_groups(tap: &FeedTap, forwarder: &NoticeForwarder) {
    for group in tap.take() {
        match NoticeBatch::of_stored_count(group.event_count, group.packed) {
            Ok(batch) => forwarder.offer(batch),
            Err(refused) => {
                tracing::error!("a group of the parent feed tap is not forwarded: {refused}");
                Counts::add(&forwarder.counts.groups_undecodable, 1);
                match refused {
                    StoredNoticeCountRefused::OutOfBounds(outside) => count_forwarder_drop(
                        &forwarder.telemetry,
                        ForwarderDrop::UndecodableGroup,
                        outside.count,
                    ),
                    // The number of events of the group is not known: no event
                    // is counted as dropped.
                    StoredNoticeCountRefused::Negative { .. } => {}
                }
            }
        }
    }
}
