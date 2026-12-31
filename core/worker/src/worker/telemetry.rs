//! The telemetry of a worker parent: the metric handles that its lifecycle
//! points record, and the bounded queue of its events to the handler child.
//!
//! A worker holds one [`WorkerTelemetry`], chosen at start:
//! - [`WorkerTelemetry::Off`] (the default): a point is one branch. No event
//!   is built and no metric is recorded.
//! - [`WorkerTelemetry::On`] with [`EventRoute::NoHandlerChild`]: a point
//!   records its metrics; no event is built.
//! - [`WorkerTelemetry::On`] with [`EventRoute::HandlerChildLink`]: a point
//!   also builds its event, when the handler child takes events of its type
//!   ([`SentEventTypes`]), and offers it to the event queue
//!   ([`EventLink::offer`]). An offer never waits: a full queue (at its
//!   event count or at its wire bytes) drops the event and counts
//!   `queue_full`, a closed queue drops it and counts
//!   `child_down` (`perennial.telemetry.events.dropped{cause}`). An event of
//!   a type that the child does not take is not built.
//!
//! A point never fails and never changes what the worker does. A sample
//! past the series bound of its metric is counted by the registry; an event
//! that is not queued is counted here.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};

use crate::worker::executor::protocol::{WireEvent, WireEventRefusal, MAX_EVENT_WIRE_BYTES};
use perennial_core_model::catalog::{QuarantineReason, RunEndKind, SeatEndCode};
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::core::types::status::TaskAttemptOutcome;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_model::events::{
    AnyEvent, EventTypeName, HeldCallRefusalNotice, HeldCallVerbNotice, UnionEvent,
};
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::declared;
use perennial_core_telemetry::telemetry::declared::{
    CauseCodeValue, DeclaredValue, ErrorCodeValue,
};
use perennial_core_telemetry::telemetry::labels::{
    ClaimPassResult, ClaimReleaseReason, DeadlineStep, EventDropCause, ListenerEvent,
    MemoryProcess, PassFailure, PlacementLabel, ReaperAction, RefusedBeginState, RelayResult,
    RelaySource, ReplaceReason, ResendCause, RunFamily, SignalOutcome, WakeUpUnwrittenCause,
};
use perennial_core_telemetry::telemetry::registry::{
    Counter, Gauge, HandleRefused, Histogram, ProcessFacts, Registry,
};

mod end_points;
mod feed_points;
#[cfg(test)]
mod feed_tests;
mod points;
mod recovery_points;
mod slot_points;
mod snapshot_points;
#[cfg(test)]
mod tests;
mod workflow_points;

pub(crate) use end_points::release_reason_of;
pub(crate) use feed_points::{FeedHeadRow, FeedHeaderCounts, PinnedReading};
pub(crate) use points::QueueWaitFacts;
pub(crate) use snapshot_points::SeatsInUse;
pub(crate) use workflow_points::RefusedSchedule;

/// The most events that wait in the event queue of a worker. An offer to a
/// full queue drops its event.
pub const EVENT_QUEUE_CAPACITY: NonZeroUsize = match NonZeroUsize::new(8_192) {
    Some(capacity) => capacity,
    None => panic!("8,192 is not zero"),
};

/// The most wire bytes of events that wait in the event queue of a worker:
/// 64 MiB. An offer of an event that does not fit drops it and counts
/// `queue_full`, as at the count bound.
///
/// The sum: 64 MiB / [`EVENT_QUEUE_CAPACITY`] is 8,192 bytes of wire form
/// per event. Every event type of the contract has a wire form of at most
/// 6,799 bytes except the child process incident with its suspect groups
/// (at most 65,708 bytes), so a load of events of those types fills the
/// count bound before the byte bound. A load of maximal incident events
/// holds 1,021 events. Without this bound the worst case is
/// 8,192 x [`MAX_EVENT_WIRE_BYTES`] (66 KiB), about 528 MiB.
pub const EVENT_QUEUE_BYTE_BOUND: NonZeroUsize = match NonZeroUsize::new(64 * 1024 * 1024) {
    Some(bound) => bound,
    None => panic!("64 MiB is not zero"),
};

/// The telemetry of a worker, chosen at start. Clones share one value.
#[derive(Clone, Default)]
pub enum WorkerTelemetry {
    /// No metric is recorded and no event is built.
    #[default]
    Off,
    /// The points record their metrics, and offer their events when a
    /// handler child is linked.
    On(Arc<TelemetryOn>),
}

impl std::fmt::Debug for WorkerTelemetry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => formatter.write_str("WorkerTelemetry::Off"),
            Self::On(_) => formatter.write_str("WorkerTelemetry::On"),
        }
    }
}

/// The event types that a worker sends to its handler child. A point does
/// not build an event of another type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SentEventTypes(u32);

// One bit per event type.
const _: () = assert!(EventTypeName::ALL.len() <= u32::BITS as usize);

impl SentEventTypes {
    /// Every event type.
    pub fn all() -> Self {
        Self::of(EventTypeName::ALL.iter().copied())
    }

    /// The types of `names`; a name given twice counts once.
    pub fn of(names: impl IntoIterator<Item = EventTypeName>) -> Self {
        Self(
            names
                .into_iter()
                .fold(0, |bits, name| bits | type_bit(name)),
        )
    }

    /// Whether the events of the type `name` are sent.
    pub fn sends(self, name: EventTypeName) -> bool {
        self.0 & type_bit(name) != 0
    }
}

/// The bit of `name` in a [`SentEventTypes`].
fn type_bit(name: EventTypeName) -> u32 {
    1_u32 << (name as u32)
}

/// Where the events of the points go.
pub enum EventRoute {
    /// No handler child runs: no event is built.
    NoHandlerChild,
    /// The events go to the event queue, which the writer of the handler
    /// child reads.
    HandlerChildLink(EventLink),
}

/// The telemetry of a worker that records metrics.
pub struct TelemetryOn {
    registry: Arc<Registry>,
    metrics: PointMetrics,
    events: EventRoute,
    /// The series of `perennial.tasks.not_shared` that are 1 now.
    not_shared: Mutex<Vec<(TaskLabel, PlacementLabel)>>,
}

/// Checks that `registry` carries the worker facts of a worker process.
///
/// Errors: [`HandleRefused::NoWorkerFacts`] for a registry of a process
/// that is not a worker. Pure.
fn require_worker_facts(registry: &Registry) -> Result<(), HandleRefused> {
    match &registry.labels().process {
        ProcessFacts::Worker(_) => Ok(()),
        ProcessFacts::NotAWorker => Err(HandleRefused::NoWorkerFacts),
    }
}

/// The value of the `task` label.
type TaskLabel = DeclaredValue<declared::TaskName>;
/// The value of the `queue` label.
type QueueLabel = DeclaredValue<declared::QueueName>;
/// The value of the `schedule` label.
type ScheduleLabel = DeclaredValue<declared::ScheduleName>;
/// The value of the `workflow` label.
type WorkflowLabel = DeclaredValue<declared::WorkflowName>;

/// The metric handles that the points of a worker record.
struct PointMetrics {
    attempts: Counter<(TaskLabel, ExecutionMode, TaskAttemptOutcome, ErrorCodeValue)>,
    end_not_known: Counter<(TaskLabel, QueueLabel, ExecutionMode)>,
    run_duration: Histogram<(TaskLabel, ExecutionMode, TaskAttemptOutcome)>,
    queue_duration: Histogram<(QueueLabel, ExecutionMode)>,
    slot_wait: Histogram<(ExecutionMode,)>,
    record_duration: Histogram<(ExecutionMode,)>,
    retries: Counter<(TaskLabel, QueueLabel, CauseCodeValue)>,
    claims_released: Counter<(ClaimReleaseReason,)>,
    begins_refused: Counter<(RefusedBeginState,)>,
    end_path_retries: Counter<(ResendCause,)>,
    end_path_held_bytes: Gauge<()>,
    end_path_held_ends: Gauge<()>,
    end_path_held_ends_refused: Counter<()>,
    end_path_span_ended: Counter<()>,
    claim_passes: Counter<(ClaimPassResult,)>,
    beats_failed: Counter<()>,
    listener_events: Counter<(ListenerEvent,)>,
    recovery_rows: Counter<(ReaperAction,)>,
    recovery_failures: Counter<(PassFailure,)>,
    runs_waiting_for_partition: Gauge<(DeadlineStep,)>,
    tasks_not_shared: Gauge<(TaskLabel, PlacementLabel)>,
    wake_ups: Counter<(WorkflowLabel, SeatEndCode)>,
    wake_ups_unwritten: Counter<(WakeUpUnwrittenCause,)>,
    wake_up_begins_refused: Counter<(RefusedBeginState,)>,
    wake_up_duration: Histogram<(WorkflowLabel, ExecutionMode)>,
    steps_recorded: Counter<()>,
    fires_refused: Counter<(ScheduleLabel, ScheduleRefusalCause)>,
    fires_deferred: Counter<(ScheduleLabel, FireDeferralCause)>,
    relay_commands: Counter<(RelaySource, RelayResult)>,
    held_calls_refused: Counter<(HeldCallVerbNotice, HeldCallRefusalNotice)>,
    children_started: Counter<(ExecutionMode,)>,
    children_replaced: Counter<(ExecutionMode, ReplaceReason)>,
    child_boot: Histogram<(ExecutionMode,)>,
    seats: Gauge<(ExecutionMode,)>,
    seats_in_use: Gauge<(ExecutionMode,)>,
    slots_down: Gauge<(ExecutionMode,)>,
    memory_rss: Gauge<(MemoryProcess,)>,
    pool_oversized_evictions: Counter<()>,
    feed_events: Counter<(FeedEventKind,)>,
    feed_sequencer_groups: Counter<()>,
    feed_sequencer_stalled_for: Gauge<()>,
    feed_pending_groups: Gauge<()>,
    runs_ended: Counter<(RunFamily, RunEndKind)>,
    workflow_quarantines: Counter<(QuarantineReason,)>,
    hooks_started: Counter<(RunFamily,)>,
    hooks_not_started: Counter<(HookNotStartedCause,)>,
    workflow_signals: Counter<(SignalOutcome,)>,
    retention_pinned_ranges: Gauge<()>,
    retention_pinned_oldest_open_age: Gauge<()>,
    retention_clock_not_counted: Gauge<()>,
}

impl PointMetrics {
    /// The handles of `registry`.
    ///
    /// Errors: [`HandleRefused`] when `registry` does not hold a metric of
    /// the points with the labels of the catalog.
    fn of(registry: &Registry) -> Result<Self, HandleRefused> {
        Ok(Self {
            attempts: registry.counter(MetricId::TaskAttempts)?,
            end_not_known: registry.counter(MetricId::TaskAttemptsEndNotKnown)?,
            run_duration: registry.histogram(MetricId::TaskRunDuration)?,
            queue_duration: registry.histogram(MetricId::TaskQueueDuration)?,
            slot_wait: registry.histogram(MetricId::TaskSlotWaitDuration)?,
            record_duration: registry.histogram(MetricId::TaskRecordDuration)?,
            retries: registry.counter(MetricId::TaskRetries)?,
            claims_released: registry.counter(MetricId::TaskClaimsReleased)?,
            begins_refused: registry.counter(MetricId::TaskBeginsRefused)?,
            end_path_retries: registry.counter(MetricId::EndPathRetries)?,
            end_path_held_bytes: registry.gauge(MetricId::EndPathHeldBytes)?,
            end_path_held_ends: registry.gauge(MetricId::EndPathHeldEnds)?,
            end_path_held_ends_refused: registry.counter(MetricId::EndPathHeldEndsRefused)?,
            end_path_span_ended: registry.counter(MetricId::EndPathSpanEnded)?,
            claim_passes: registry.counter(MetricId::ClaimPasses)?,
            beats_failed: registry.counter(MetricId::BeatsFailed)?,
            listener_events: registry.counter(MetricId::ListenerEvents)?,
            recovery_rows: registry.counter(MetricId::RecoveryRows)?,
            recovery_failures: registry.counter(MetricId::RecoveryPassFailures)?,
            runs_waiting_for_partition: registry
                .gauge(MetricId::RecoveryRunsWaitingForPartition)?,
            tasks_not_shared: registry.gauge(MetricId::TasksNotShared)?,
            wake_ups: registry.counter(MetricId::WorkflowWakeUps)?,
            wake_ups_unwritten: registry.counter(MetricId::WorkflowWakeUpsUnwritten)?,
            wake_up_begins_refused: registry.counter(MetricId::WorkflowWakeUpBeginsRefused)?,
            wake_up_duration: registry.histogram(MetricId::WorkflowWakeUpDuration)?,
            steps_recorded: registry.counter(MetricId::WorkflowStepsRecorded)?,
            fires_refused: registry.counter(MetricId::ScheduleFiresRefused)?,
            fires_deferred: registry.counter(MetricId::ScheduleFiresDeferred)?,
            relay_commands: registry.counter(MetricId::RelayCommands)?,
            held_calls_refused: registry.counter(MetricId::HeldCallsRefused)?,
            children_started: registry.counter(MetricId::ChildrenStarted)?,
            children_replaced: registry.counter(MetricId::ChildrenReplaced)?,
            child_boot: registry.histogram(MetricId::ChildBootDuration)?,
            seats: registry.gauge(MetricId::Seats)?,
            seats_in_use: registry.gauge(MetricId::SeatsInUse)?,
            slots_down: registry.gauge(MetricId::SlotsDown)?,
            memory_rss: registry.gauge(MetricId::MemoryRss)?,
            pool_oversized_evictions: registry.counter(MetricId::PoolOversizedEvictions)?,
            feed_events: registry.counter(MetricId::FeedEvents)?,
            feed_sequencer_groups: registry.counter(MetricId::FeedSequencerGroups)?,
            feed_sequencer_stalled_for: registry.gauge(MetricId::FeedSequencerStalledFor)?,
            feed_pending_groups: registry.gauge(MetricId::FeedPendingGroups)?,
            runs_ended: registry.counter(MetricId::RunsEnded)?,
            workflow_quarantines: registry.counter(MetricId::WorkflowQuarantines)?,
            hooks_started: registry.counter(MetricId::WorkflowHooksStarted)?,
            hooks_not_started: registry.counter(MetricId::WorkflowHooksNotStarted)?,
            workflow_signals: registry.counter(MetricId::WorkflowSignals)?,
            retention_pinned_ranges: registry.gauge(MetricId::RetentionPinnedRanges)?,
            retention_pinned_oldest_open_age: registry
                .gauge(MetricId::RetentionPinnedOldestOpenAge)?,
            retention_clock_not_counted: registry.gauge(MetricId::RetentionClockNotCounted)?,
        })
    }
}

/// What a point did with its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Emitted {
    /// No handler child is linked: the event was not built.
    NotBuilt,
    /// The handler child takes no event of this type: the event was not
    /// built.
    TypeNotSent,
    /// The event was built and offered to the event queue.
    Offered(Offer),
}

impl TelemetryOn {
    /// Telemetry that records the metrics of `registry` and builds no event.
    ///
    /// Errors: [`HandleRefused`] when `registry` does not hold a metric of
    /// the points with the labels of the catalog, or has no worker facts
    /// ([`HandleRefused::NoWorkerFacts`]): a registry that
    /// [`Registry::for_worker`] did not build. Nothing is changed.
    pub fn metrics_only(registry: Arc<Registry>) -> Result<Self, HandleRefused> {
        require_worker_facts(&registry)?;
        Ok(Self {
            metrics: PointMetrics::of(&registry)?,
            registry,
            events: EventRoute::NoHandlerChild,
            not_shared: Mutex::default(),
        })
    }

    /// Telemetry that records the metrics of `registry` and offers each
    /// event of a type in `sent` to a queue of at most `capacity` events
    /// and at most `byte_bound` bytes of wire form.
    /// The writer of the handler child reads the queue that this returns.
    ///
    /// Errors: as [`TelemetryOn::metrics_only`], and when `registry` does
    /// not hold `perennial.telemetry.events.dropped`. Nothing is changed.
    pub fn with_event_queue(
        registry: Arc<Registry>,
        capacity: NonZeroUsize,
        byte_bound: NonZeroUsize,
        sent: SentEventTypes,
    ) -> Result<(Self, EventQueue), HandleRefused> {
        let dropped = registry.counter(MetricId::EventsDropped)?;
        let metrics = PointMetrics::of(&registry)?;
        require_worker_facts(&registry)?;
        let (link, queue) = event_link(capacity, byte_bound, dropped, sent);
        let on = Self {
            registry,
            metrics,
            events: EventRoute::HandlerChildLink(link),
            not_shared: Mutex::default(),
        };
        Ok((on, queue))
    }

    /// The registry that the points record in.
    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    /// Count `events` notices that the notice forwarder dropped, under the
    /// `cause` of its drop. Counts nothing when no handler child is linked:
    /// no notice goes to a handler then. Never waits.
    pub(crate) fn forwarder_dropped(&self, cause: ForwarderDrop, events: usize) {
        match &self.events {
            EventRoute::NoHandlerChild => {}
            EventRoute::HandlerChildLink(link) => link.count_dropped(cause.label(), events),
        }
    }

    /// Build the event of a point with `build` and offer it to the event
    /// queue, when a handler child is linked and takes events of the type
    /// `E`. Otherwise `build` is not called. Never waits.
    pub(crate) fn emit<E: UnionEvent>(&self, build: impl FnOnce() -> E) -> Emitted {
        match &self.events {
            EventRoute::NoHandlerChild => Emitted::NotBuilt,
            EventRoute::HandlerChildLink(link) => match link.sent.sends(E::NAME) {
                true => Emitted::Offered(link.offer(build().into())),
                false => Emitted::TypeNotSent,
            },
        }
    }
}

/// Why the notice forwarder dropped notices before they reached the event
/// queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForwarderDrop {
    /// Its batch queue was full.
    BatchQueueFull,
    /// The packed events of a feed group did not decode.
    UndecodableGroup,
    /// The read of the registry names that a feed group needs failed.
    NameReadFailed,
}

impl ForwarderDrop {
    const fn label(self) -> EventDropCause {
        match self {
            Self::BatchQueueFull => EventDropCause::ForwarderQueueFull,
            Self::UndecodableGroup => EventDropCause::UndecodableGroup,
            Self::NameReadFailed => EventDropCause::NameReadFailed,
        }
    }
}

/// What an offer did with its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer {
    /// The event is in the queue.
    Queued,
    /// The event was dropped, and the drop counted under `cause`.
    Dropped(EventDropCause),
}

/// An event with its wire form, made once: the byte bound measures it, and
/// the writer of the handler child sends it.
#[derive(Debug)]
pub struct EncodedEvent {
    event: AnyEvent,
    wire: Result<WireEvent, WireEventRefusal>,
}

impl EncodedEvent {
    /// The event with its wire form. Pure.
    fn of(event: AnyEvent) -> Self {
        let wire = WireEvent::of(&event);
        Self { event, wire }
    }

    /// The event.
    pub fn event(&self) -> &AnyEvent {
        &self.event
    }

    /// The event, with its wire form dropped.
    pub fn into_event(self) -> AnyEvent {
        self.event
    }

    /// The wire form of the event, or why it has none.
    pub fn wire(&self) -> Result<&WireEvent, &WireEventRefusal> {
        self.wire.as_ref()
    }

    /// The wire bytes that the event holds of the byte bound: its wire form.
    /// An event with no wire form holds [`MAX_EVENT_WIRE_BYTES`]: the writer
    /// of the handler child refuses it and counts that, so it is a short
    /// stay.
    fn wire_bytes(&self) -> usize {
        match &self.wire {
            Ok(wire) => wire.as_str().len(),
            Err(_refusal) => MAX_EVENT_WIRE_BYTES,
        }
    }
}

/// An event in the queue, with the wire bytes that it holds of the byte
/// bound.
struct QueuedEvent {
    encoded: EncodedEvent,
    wire_bytes: usize,
}

/// The points' end of the event queue.
pub struct EventLink {
    sender: mpsc::Sender<QueuedEvent>,
    /// The wire bytes of the events that wait in the queue.
    queued_bytes: Arc<AtomicUsize>,
    byte_bound: usize,
    dropped: Counter<(EventDropCause,)>,
    /// The event types that the points build and offer.
    sent: SentEventTypes,
}

impl EventLink {
    /// Put `event` in the queue, or drop it and count the drop: `queue_full`
    /// when the queue holds its capacity or the event does not fit the
    /// byte bound, `child_down` when its reader is gone. Never waits.
    pub fn offer(&self, event: AnyEvent) -> Offer {
        let encoded = EncodedEvent::of(event);
        let wire_bytes = encoded.wire_bytes();
        let cause = match self.reserve(wire_bytes) {
            false => EventDropCause::QueueFull,
            true => match self.sender.try_send(QueuedEvent {
                encoded,
                wire_bytes,
            }) {
                Ok(()) => return Offer::Queued,
                Err(failed) => {
                    self.queued_bytes.fetch_sub(wire_bytes, Ordering::AcqRel);
                    match failed {
                        TrySendError::Full(_dropped) => EventDropCause::QueueFull,
                        TrySendError::Closed(_dropped) => EventDropCause::ChildDown,
                    }
                }
            },
        };
        let _recorded = self.dropped.add((cause,), 1);
        Offer::Dropped(cause)
    }

    /// Hold `wire_bytes` of the byte bound; false when they do not fit.
    fn reserve(&self, wire_bytes: usize) -> bool {
        self.queued_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(wire_bytes)
                    .filter(|total| *total <= self.byte_bound)
            })
            .is_ok()
    }
}

impl EventLink {
    /// Count `events` dropped notices under `cause`. Zero events count
    /// nothing.
    fn count_dropped(&self, cause: EventDropCause, events: usize) {
        let count = u64::try_from(events).unwrap_or(u64::MAX);
        match count {
            0 => {}
            count => {
                let _recorded = self.dropped.add((cause,), count);
            }
        }
    }
}

/// What one read of the event queue gives.
#[derive(Debug)]
pub enum EventBatch {
    /// One or more events, in the order of their offers.
    Events(Vec<EncodedEvent>),
    /// The link is gone and the queue is empty: no event comes again.
    LinkClosed,
}

/// The reader's end of the event queue: the writer of the handler child.
pub struct EventQueue {
    receiver: mpsc::Receiver<QueuedEvent>,
    queued_bytes: Arc<AtomicUsize>,
}

impl EventQueue {
    /// Wait for one or more events, and take at most `limit` of them, in the
    /// order of their offers. Cancel safe: a read dropped before it returns
    /// takes no event.
    pub async fn next_batch(&mut self, limit: NonZeroUsize) -> EventBatch {
        let mut taken = Vec::new();
        match self.receiver.recv_many(&mut taken, limit.get()).await {
            0 => EventBatch::LinkClosed,
            _count => EventBatch::Events(self.release(taken)),
        }
    }

    /// The events of `taken`, with their wire bytes given back to the byte
    /// bound.
    fn release(&self, taken: Vec<QueuedEvent>) -> Vec<EncodedEvent> {
        let bytes: usize = taken.iter().map(|queued| queued.wire_bytes).sum();
        self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
        taken.into_iter().map(|queued| queued.encoded).collect()
    }

    /// Close the queue to new events: an offer after it drops its event and
    /// counts `child_down`. The events that wait stay, for
    /// [`EventQueue::take_waiting`].
    pub fn close(&mut self) {
        self.receiver.close();
    }

    /// Take the events that wait now, at most `limit`, in the order of
    /// their offers; none when the queue is empty or the link is gone.
    /// Never waits.
    pub fn take_waiting(&mut self, limit: NonZeroUsize) -> Vec<EncodedEvent> {
        let mut taken = Vec::new();
        while taken.len() < limit.get() {
            match self.receiver.try_recv() {
                Ok(queued) => taken.push(queued),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        self.release(taken)
    }
}

/// A queue of at most `capacity` events and `byte_bound` wire bytes of the
/// types `sent`: the link that
/// offers them, with the counter of its drops, and the queue that reads
/// them.
fn event_link(
    capacity: NonZeroUsize,
    byte_bound: NonZeroUsize,
    dropped: Counter<(EventDropCause,)>,
    sent: SentEventTypes,
) -> (EventLink, EventQueue) {
    let (sender, receiver) = mpsc::channel(capacity.get());
    let queued_bytes = Arc::new(AtomicUsize::new(0));
    (
        EventLink {
            sender,
            queued_bytes: Arc::clone(&queued_bytes),
            byte_bound: byte_bound.get(),
            dropped,
            sent,
        },
        EventQueue {
            receiver,
            queued_bytes,
        },
    )
}
