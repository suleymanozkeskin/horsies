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
//!   ([`EventLink::offer`]). An offer never waits: a full queue drops the
//!   event and counts `queue_full`, a closed queue drops it and counts
//!   `child_down` (`horsies.telemetry.events.dropped{cause}`). An event of
//!   a type that the child does not take is not built.
//!
//! A point never fails and never changes what the worker does. A sample
//! past the series bound of its metric is counted by the registry; an event
//! that is not queued is counted here.

use std::num::NonZeroUsize;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};

use crate::broker::schedules::ScheduleRefusalCause;
use crate::catalog::{QuarantineReason, RunEndKind, SeatEndCode};
use crate::core::task::Execution;
use crate::events::{AnyEvent, EventTypeName, UnionEvent, WorkerIdText};
use crate::feed::packed::FeedEventKind;
use crate::telemetry::catalog::MetricId;
use crate::telemetry::declared::{self, CauseCodeValue, DeclaredValue, ErrorCodeValue};
use crate::telemetry::labels::{
    ClaimPassResult, ClaimReleaseReason, EventDropCause, HeldEndBound, ListenerEvent,
    MemoryProcess, PassFailure, ReaperAction, RelayResult, RelaySource, ReplaceReason, ResendCause,
    RunFamily, WakeUpUnwrittenCause,
};
use crate::telemetry::registry::{
    Counter, Gauge, HandleRefused, Histogram, ProcessFacts, Registry,
};
use crate::workflow_engine::hooks::model::HookNotStartedCause;
use crate::TaskAttemptOutcome;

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

pub(crate) use feed_points::{FeedHeadRow, FeedHeaderCounts, FeedKindCounts, PinnedReading};
pub(crate) use points::QueueWaitFacts;
pub(crate) use snapshot_points::SeatsInUse;
pub(crate) use workflow_points::RefusedSchedule;

/// The most events that wait in the event queue of a worker. An offer to a
/// full queue drops its event.
pub const EVENT_QUEUE_CAPACITY: NonZeroUsize = match NonZeroUsize::new(8_192) {
    Some(capacity) => capacity,
    None => panic!("8,192 is not zero"),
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
    /// The id of the worker, from the worker facts of `registry`: the
    /// `AttemptEnded` of an attempt that the worker ended carries it.
    worker_id: WorkerIdText,
}

/// The worker id of the worker facts of `registry`. A worker id fits the
/// `claimed_by_worker_id` column, so the cut keeps every id of a worker
/// that claims whole.
///
/// Errors: [`HandleRefused::NoWorkerFacts`] for a registry of a process
/// that is not a worker. Pure.
fn worker_id_of(registry: &Registry) -> Result<WorkerIdText, HandleRefused> {
    match &registry.labels().process {
        ProcessFacts::Worker(facts) => Ok(WorkerIdText::cut(&facts.worker_id)),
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
    attempts: Counter<(TaskLabel, Execution, TaskAttemptOutcome, ErrorCodeValue)>,
    end_not_known: Counter<(TaskLabel, QueueLabel, Execution)>,
    run_duration: Histogram<(TaskLabel, Execution, TaskAttemptOutcome)>,
    queue_duration: Histogram<(QueueLabel, Execution)>,
    slot_wait: Histogram<(Execution,)>,
    record_duration: Histogram<(Execution,)>,
    retries: Counter<(TaskLabel, QueueLabel, CauseCodeValue)>,
    claims_released: Counter<(ClaimReleaseReason,)>,
    end_path_retries: Counter<(ResendCause,)>,
    end_path_held_bytes: Gauge<()>,
    end_path_held_ends: Gauge<()>,
    end_path_held_ends_refused: Counter<(HeldEndBound,)>,
    end_path_span_ended: Counter<()>,
    claim_passes: Counter<(ClaimPassResult,)>,
    beats_failed: Counter<()>,
    listener_events: Counter<(ListenerEvent,)>,
    recovery_rows: Counter<(ReaperAction,)>,
    recovery_failures: Counter<(PassFailure,)>,
    wake_ups: Counter<(WorkflowLabel, SeatEndCode)>,
    wake_ups_unwritten: Counter<(WakeUpUnwrittenCause,)>,
    wake_up_duration: Histogram<(WorkflowLabel, Execution)>,
    steps_recorded: Counter<()>,
    fires_refused: Counter<(ScheduleLabel, ScheduleRefusalCause)>,
    relay_commands: Counter<(RelaySource, RelayResult)>,
    children_started: Counter<(Execution,)>,
    children_replaced: Counter<(Execution, ReplaceReason)>,
    child_boot: Histogram<(Execution,)>,
    seats: Gauge<(Execution,)>,
    seats_in_use: Gauge<(Execution,)>,
    slots_down: Gauge<(Execution,)>,
    memory_rss: Gauge<(MemoryProcess,)>,
    pool_oversized_evictions: Counter<()>,
    feed_events: Counter<(FeedEventKind,)>,
    feed_sequencer_groups: Counter<()>,
    feed_sequencer_stalled_for: Gauge<()>,
    feed_pending_groups: Gauge<()>,
    runs_ended: Counter<(RunFamily, RunEndKind)>,
    workflow_quarantines: Counter<(QuarantineReason,)>,
    hooks_not_started: Counter<(HookNotStartedCause,)>,
    retention_pinned_ranges: Gauge<()>,
    retention_pinned_oldest_open_age: Gauge<()>,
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
            wake_ups: registry.counter(MetricId::WorkflowWakeUps)?,
            wake_ups_unwritten: registry.counter(MetricId::WorkflowWakeUpsUnwritten)?,
            wake_up_duration: registry.histogram(MetricId::WorkflowWakeUpDuration)?,
            steps_recorded: registry.counter(MetricId::WorkflowStepsRecorded)?,
            fires_refused: registry.counter(MetricId::ScheduleFiresRefused)?,
            relay_commands: registry.counter(MetricId::RelayCommands)?,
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
            hooks_not_started: registry.counter(MetricId::WorkflowHooksNotStarted)?,
            retention_pinned_ranges: registry.gauge(MetricId::RetentionPinnedRanges)?,
            retention_pinned_oldest_open_age: registry
                .gauge(MetricId::RetentionPinnedOldestOpenAge)?,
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
        Ok(Self {
            metrics: PointMetrics::of(&registry)?,
            worker_id: worker_id_of(&registry)?,
            registry,
            events: EventRoute::NoHandlerChild,
        })
    }

    /// Telemetry that records the metrics of `registry` and offers each
    /// event of a type in `sent` to a queue of at most `capacity` events.
    /// The writer of the handler child reads the queue that this returns.
    ///
    /// Errors: as [`TelemetryOn::metrics_only`], and when `registry` does
    /// not hold `horsies.telemetry.events.dropped`. Nothing is changed.
    pub fn with_event_queue(
        registry: Arc<Registry>,
        capacity: NonZeroUsize,
        sent: SentEventTypes,
    ) -> Result<(Self, EventQueue), HandleRefused> {
        let dropped = registry.counter(MetricId::EventsDropped)?;
        let metrics = PointMetrics::of(&registry)?;
        let worker_id = worker_id_of(&registry)?;
        let (link, queue) = event_link(capacity, dropped, sent);
        let on = Self {
            registry,
            metrics,
            events: EventRoute::HandlerChildLink(link),
            worker_id,
        };
        Ok((on, queue))
    }

    /// The registry that the points record in.
    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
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

/// What an offer did with its event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer {
    /// The event is in the queue.
    Queued,
    /// The event was dropped, and the drop counted under `cause`.
    Dropped(EventDropCause),
}

/// The points' end of the event queue.
pub struct EventLink {
    sender: mpsc::Sender<AnyEvent>,
    dropped: Counter<(EventDropCause,)>,
    /// The event types that the points build and offer.
    sent: SentEventTypes,
}

impl EventLink {
    /// Put `event` in the queue, or drop it and count the drop: `queue_full`
    /// when the queue holds its capacity, `child_down` when its reader is
    /// gone. Never waits.
    pub fn offer(&self, event: AnyEvent) -> Offer {
        let cause = match self.sender.try_send(event) {
            Ok(()) => return Offer::Queued,
            Err(TrySendError::Full(_dropped)) => EventDropCause::QueueFull,
            Err(TrySendError::Closed(_dropped)) => EventDropCause::ChildDown,
        };
        let _recorded = self.dropped.add((cause,), 1);
        Offer::Dropped(cause)
    }
}

/// What one read of the event queue gives.
#[derive(Debug)]
pub enum EventBatch {
    /// One or more events, in the order of their offers.
    Events(Vec<AnyEvent>),
    /// The link is gone and the queue is empty: no event comes again.
    LinkClosed,
}

/// The reader's end of the event queue: the writer of the handler child.
pub struct EventQueue {
    receiver: mpsc::Receiver<AnyEvent>,
}

impl EventQueue {
    /// Wait for one or more events, and take at most `limit` of them, in the
    /// order of their offers. Cancel safe: a read dropped before it returns
    /// takes no event.
    pub async fn next_batch(&mut self, limit: NonZeroUsize) -> EventBatch {
        let mut events = Vec::new();
        match self.receiver.recv_many(&mut events, limit.get()).await {
            0 => EventBatch::LinkClosed,
            _taken => EventBatch::Events(events),
        }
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
    pub fn take_waiting(&mut self, limit: NonZeroUsize) -> Vec<AnyEvent> {
        let mut events = Vec::new();
        while events.len() < limit.get() {
            match self.receiver.try_recv() {
                Ok(event) => events.push(event),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        events
    }
}

/// A queue of at most `capacity` events of the types `sent`: the link that
/// offers them, with the counter of its drops, and the queue that reads
/// them.
fn event_link(
    capacity: NonZeroUsize,
    dropped: Counter<(EventDropCause,)>,
    sent: SentEventTypes,
) -> (EventLink, EventQueue) {
    let (sender, receiver) = mpsc::channel(capacity.get());
    (
        EventLink {
            sender,
            dropped,
            sent,
        },
        EventQueue { receiver },
    )
}
