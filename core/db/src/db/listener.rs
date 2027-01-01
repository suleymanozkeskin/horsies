//! The listener: one dedicated connection on the session URL that carries
//! every LISTEN of the process.
//!
//! - The connection opens at the first subscription and has the keepalives
//!   and the TCP user timeout of every core connection.
//! - A channel is LISTENed once, as a quoted identifier, and UNLISTENed when
//!   its last subscriber leaves.
//! - Subscriptions are bounded and never block delivery:
//!   [`WakeSubscription`] holds at most one pending signal;
//!   [`PayloadSubscription`] holds a bounded queue that drops its oldest entry
//!   when full and then reads [`PayloadEvent::Overflowed`] once.
//! - After a failure the listener reconnects with a backoff from 200 ms,
//!   doubling to 5 s, while any subscriber exists. After the LISTEN of every
//!   channel, every subscriber reads a gap: notifications may have been lost,
//!   so the subscriber reads its state again.
//! - Health: a probe on the same connection after notification activity at
//!   most once per second, and after 60 s with no activity. The probe reads
//!   whether the server takes writes ([`super::server_writes`]). The
//!   listener of a process that writes ([`ConnectPurpose::Writes`]) connects
//!   again, as after a lost connection, when its server takes none (a
//!   standby, or an old primary that a failover fenced read-only): such a
//!   server gets no notification of the primary. The listener of a
//!   monitoring command ([`ConnectPurpose::MonitoringReads`]) follows its
//!   pools, which may reach a primary through a read-only role, where
//!   `LISTEN` works: only a standby makes it connect again
//!   ([`probe_verdict`]).
//! - A notification with the empty payload is the gap notice of a channel
//!   ([`GAP_NOTICE_PAYLOAD`]): every subscriber of that channel reads a gap,
//!   whatever its payload filter.
//! - [`Listener::close`] stops every subscription; each reads `Stopped`.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::{AsyncMessage, Client, SimpleQueryMessage, SimpleQueryRow};

use super::connect::{open_connection, ConnectPlan, ConnectPurpose, DriverConnection};
use super::failure::{
    sqlstate_transience, ConnectError, ConnectFailure, DriverErrorText, Transience,
};
use super::server_writes::{
    server_writes_of, ReadOnlyServer, ServerWrites, ServerWritesUnknown, SERVER_WRITES_SQL,
};
use crate::process_runtime::spawn_on_process_runtime;
use perennial_core_model::catalog::DeployCode;

/// PostgreSQL's identifier limit (NAMEDATALEN - 1).
pub const MAX_CHANNEL_NAME_BYTES: usize = 63;

/// The payload of the gap notice (`perennial_send_owed_notices`): notices of
/// the channel were not sent because the outbox of owed
/// notices was at its bound. No owed notice has this payload
/// (`perennial_owe_notice` refuses it), and no notice that the core sends
/// itself has it.
pub const GAP_NOTICE_PAYLOAD: &str = "";

/// The most subscriptions one listener holds.
pub const MAX_SUBSCRIPTIONS: usize = 4096;

/// The payload queue size of Python's listener.
pub const DEFAULT_PAYLOAD_QUEUE_CAPACITY: usize = 4096;

/// The largest payload queue a subscription may ask for.
pub const MAX_PAYLOAD_QUEUE_CAPACITY: usize = 65_536;

/// The first wait before a reconnect.
pub const RECONNECT_BACKOFF_FIRST: Duration = Duration::from_millis(200);

/// The longest wait between reconnect attempts.
pub const RECONNECT_BACKOFF_LIMIT: Duration = Duration::from_secs(5);

/// The shortest time between two probes that notification activity starts.
pub const PROBE_AFTER_ACTIVITY: Duration = Duration::from_secs(1);

/// The probe interval when no notification arrives.
pub const PROBE_AFTER_SILENCE: Duration = Duration::from_secs(60);

/// The bound of one LISTEN, UNLISTEN or probe.
pub const LISTENER_STATEMENT_BOUND: Duration = Duration::from_secs(5);

/// The longest [`Listener::close`] waits for the listener task.
pub const LISTENER_CLOSE_BOUND: Duration = Duration::from_secs(5);

const LOG_TARGET: &str = "perennial.listener";

/// A channel name: 1 to 63 bytes, no NUL.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChannelName(String);

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChannelNameError {
    #[error("a channel name cannot be empty")]
    Empty,
    #[error("the channel name is {length} bytes; the limit is {limit}")]
    TooLong { length: usize, limit: usize },
    #[error("a channel name cannot contain NUL")]
    ContainsNul,
}

impl ChannelName {
    pub fn parse(text: &str) -> Result<ChannelName, ChannelNameError> {
        match (text.len(), text.contains('\0')) {
            (0, _) => Err(ChannelNameError::Empty),
            (length, _) if length > MAX_CHANNEL_NAME_BYTES => Err(ChannelNameError::TooLong {
                length,
                limit: MAX_CHANNEL_NAME_BYTES,
            }),
            (_, true) => Err(ChannelNameError::ContainsNul),
            (_, false) => Ok(ChannelName(text.to_owned())),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The name as a quoted SQL identifier: case is kept, `"` is doubled.
    fn quoted(&self) -> String {
        format!("\"{}\"", self.0.replace('"', "\"\""))
    }
}

impl Borrow<str> for ChannelName {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

/// Which notifications wake a [`WakeSubscription`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PayloadFilter {
    AnyPayload,
    Payload(String),
    /// Every payload that does not start with this text.
    NotWithPrefix(&'static str),
}

impl PayloadFilter {
    /// Whether a notification with `payload` wakes the subscription. Pure.
    fn admits(&self, payload: &str) -> bool {
        match self {
            Self::AnyPayload => true,
            Self::Payload(expected) => expected == payload,
            Self::NotWithPrefix(prefix) => !payload.starts_with(prefix),
        }
    }
}

/// The queue size of a [`PayloadSubscription`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueCapacity(NonZeroUsize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum QueueCapacityError {
    #[error("a payload queue needs room for at least one payload")]
    Zero,
    #[error("a payload queue of {capacity} is above the limit of {limit}")]
    AboveLimit { capacity: usize, limit: usize },
}

impl QueueCapacity {
    pub fn new(capacity: usize) -> Result<QueueCapacity, QueueCapacityError> {
        match NonZeroUsize::new(capacity) {
            None => Err(QueueCapacityError::Zero),
            Some(_) if capacity > MAX_PAYLOAD_QUEUE_CAPACITY => {
                Err(QueueCapacityError::AboveLimit {
                    capacity,
                    limit: MAX_PAYLOAD_QUEUE_CAPACITY,
                })
            }
            Some(capacity) => Ok(QueueCapacity(capacity)),
        }
    }

    pub fn get(self) -> usize {
        self.0.get()
    }
}

/// What a [`WakeSubscription`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeEvent {
    /// A matching notification arrived.
    Notified,
    /// The listener reconnected: notifications may have been lost.
    Gap,
    /// The listener stopped; no further event comes.
    Stopped,
}

/// What [`WakeSubscription::take_pending`] took, with no wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingWake {
    /// The event that was pending; it is taken.
    Taken(WakeEvent),
    /// No event was pending.
    NothingPending,
}

/// What a [`PayloadSubscription`] reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PayloadEvent {
    Payload(String),
    /// The queue was full and dropped its oldest payloads; read everything
    /// again.
    Overflowed,
    /// The listener reconnected: notifications may have been lost.
    Gap,
    /// The listener stopped; no further event comes.
    Stopped,
}

/// Why the listener could not start for a subscription.
#[derive(Debug, thiserror::Error)]
pub enum ListenerStartFailure {
    #[error("{0}")]
    Connect(ConnectError),
    #[error("LISTEN failed: {}", DriverErrorText(.0))]
    Listen(tokio_postgres::Error),
    #[error("LISTEN did not end within {bound:?}")]
    ListenTimedOut { bound: Duration },
}

impl ListenerStartFailure {
    /// Whether a later start can succeed. A `LISTEN` that the server refused
    /// follows its SQLSTATE; one that got no answer can succeed later.
    pub fn transience(&self) -> Transience {
        match self {
            ListenerStartFailure::Connect(error) => error.transience(),
            ListenerStartFailure::Listen(error) => match error.as_db_error() {
                Some(server_error) => sqlstate_transience(server_error.code()),
                None => Transience::Transient,
            },
            ListenerStartFailure::ListenTimedOut { .. } => Transience::Transient,
        }
    }
}

/// A subscription was refused. Nothing is registered.
#[derive(Clone, Debug, thiserror::Error)]
pub enum SubscribeError {
    #[error("the listener is stopped")]
    ListenerStopped,
    #[error("the listener holds {limit} subscriptions, its limit")]
    SubscriptionLimit { limit: usize },
    #[error("the listener could not start: {cause}")]
    StartFailed { cause: Arc<ListenerStartFailure> },
    #[error("the listener did not confirm the subscription within {bound:?}")]
    TimedOut { bound: Duration },
}

impl SubscribeError {
    /// Whether a later subscription can succeed: a listener that stopped is
    /// started again with its process, so it reads as a lost connection. A full
    /// subscription table is as its code says
    /// ([`DeployCode::ListenerSubscriptionLimitReached`]).
    pub fn transience(&self) -> Transience {
        match self {
            SubscribeError::ListenerStopped | SubscribeError::TimedOut { .. } => {
                Transience::Transient
            }
            SubscribeError::SubscriptionLimit { .. } => {
                Transience::of_deploy_code(DeployCode::ListenerSubscriptionLimitReached)
            }
            SubscribeError::StartFailed { cause } => cause.transience(),
        }
    }
}

/// Whether a listener has its connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerLink {
    /// The connection works, and every subscribed channel is LISTENed. A
    /// connection that broke with no word from the server counts as working
    /// until the next probe finds it.
    Connected,
    /// No connection since `since`: the listener has not connected yet, or it
    /// lost its connection and connects again.
    NotConnected { since: Instant },
}

/// How [`Listener::close`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerClose {
    /// The listener task ended within the bound.
    Closed,
    /// An earlier close already ended the task.
    AlreadyClosed,
    /// The task did not end within the bound and was aborted.
    Aborted { bound: Duration },
}

/// Locks a mutex of the listener. A poisoned lock means a panic while it was
/// held; that panic already crashed its thread loudly. Every critical section
/// leaves the guarded value whole, so the value is used as it is.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WakeSignal {
    Notified,
    Gap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WakeState {
    Empty,
    Pending(WakeSignal),
    Stopped,
}

struct WakeSlotState {
    state: WakeState,
    waker: Option<Waker>,
}

/// At most one pending signal; a gap replaces a pending notification.
struct WakeSlot {
    inner: Mutex<WakeSlotState>,
}

impl WakeSlot {
    fn new() -> WakeSlot {
        WakeSlot {
            inner: Mutex::new(WakeSlotState {
                state: WakeState::Empty,
                waker: None,
            }),
        }
    }

    fn push(&self, signal: WakeSignal) {
        let waker = {
            let mut inner = lock(&self.inner);
            inner.state = match (inner.state, signal) {
                (WakeState::Stopped, _) => WakeState::Stopped,
                (WakeState::Pending(WakeSignal::Gap), _) | (_, WakeSignal::Gap) => {
                    WakeState::Pending(WakeSignal::Gap)
                }
                (
                    WakeState::Empty | WakeState::Pending(WakeSignal::Notified),
                    WakeSignal::Notified,
                ) => WakeState::Pending(WakeSignal::Notified),
            };
            inner.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn stop(&self) {
        let waker = {
            let mut inner = lock(&self.inner);
            inner.state = WakeState::Stopped;
            inner.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Polls for the next event without allocating a wait future.
    fn poll_recv(&self, context: &mut Context<'_>) -> Poll<WakeEvent> {
        let mut inner = lock(&self.inner);
        match take_wake_state(&mut inner.state) {
            PendingWake::Taken(event) => Poll::Ready(event),
            PendingWake::NothingPending => {
                register_waker(&mut inner.waker, context.waker());
                Poll::Pending
            }
        }
    }

    /// Waits for the next event.
    async fn recv(&self) -> WakeEvent {
        std::future::poll_fn(|context| self.poll_recv(context)).await
    }

    /// Takes the pending event, with no wait. A stopped slot stays stopped.
    fn take(&self) -> PendingWake {
        take_wake_state(&mut lock(&self.inner).state)
    }
}

fn take_wake_state(state: &mut WakeState) -> PendingWake {
    let current = *state;
    if let WakeState::Pending(_) = current {
        *state = WakeState::Empty;
    }
    match current {
        WakeState::Pending(WakeSignal::Notified) => PendingWake::Taken(WakeEvent::Notified),
        WakeState::Pending(WakeSignal::Gap) => PendingWake::Taken(WakeEvent::Gap),
        WakeState::Stopped => PendingWake::Taken(WakeEvent::Stopped),
        WakeState::Empty => PendingWake::NothingPending,
    }
}

fn register_waker(slot: &mut Option<Waker>, waker: &Waker) {
    if slot
        .as_ref()
        .is_none_or(|existing| !existing.will_wake(waker))
    {
        *slot = Some(waker.clone());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mark {
    Clear,
    Pending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueueLifecycle {
    Open,
    Stopped,
}

struct PayloadQueueState {
    entries: VecDeque<String>,
    overflowed: Mark,
    gap: Mark,
    lifecycle: QueueLifecycle,
    waker: Option<Waker>,
}

/// A bounded payload queue that drops its oldest entry when full.
struct PayloadQueue {
    state: Mutex<PayloadQueueState>,
    capacity: usize,
}

impl PayloadQueue {
    fn new(capacity: QueueCapacity) -> PayloadQueue {
        PayloadQueue {
            state: Mutex::new(PayloadQueueState {
                entries: VecDeque::with_capacity(capacity.get()),
                overflowed: Mark::Clear,
                gap: Mark::Clear,
                lifecycle: QueueLifecycle::Open,
                waker: None,
            }),
            capacity: capacity.get(),
        }
    }

    fn push_payload(&self, payload: &str) {
        let waker = {
            let mut state = lock(&self.state);
            match state.lifecycle {
                QueueLifecycle::Stopped => return,
                QueueLifecycle::Open => {}
            }
            if state.entries.len() >= self.capacity {
                let _dropped = state.entries.pop_front();
                state.overflowed = Mark::Pending;
            }
            state.entries.push_back(payload.to_owned());
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn push_gap(&self) {
        let waker = {
            let mut state = lock(&self.state);
            state.gap = Mark::Pending;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn stop(&self) {
        let waker = {
            let mut state = lock(&self.state);
            state.lifecycle = QueueLifecycle::Stopped;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Polls for the next event without allocating a wait future.
    fn poll_recv(&self, context: &mut Context<'_>) -> Poll<PayloadEvent> {
        let mut state = lock(&self.state);
        match take_event(&mut state) {
            Some(event) => Poll::Ready(event),
            None => {
                register_waker(&mut state.waker, context.waker());
                Poll::Pending
            }
        }
    }

    /// Waits for the next event: an overflow first, then a gap, then the
    /// oldest payload, then `Stopped` once the queue is empty and stopped.
    async fn recv(&self) -> PayloadEvent {
        std::future::poll_fn(|context| self.poll_recv(context)).await
    }
}

/// The next event of a payload queue, or `None` when nothing is ready yet.
fn take_event(state: &mut PayloadQueueState) -> Option<PayloadEvent> {
    if let Mark::Pending = state.overflowed {
        state.overflowed = Mark::Clear;
        return Some(PayloadEvent::Overflowed);
    }
    if let Mark::Pending = state.gap {
        state.gap = Mark::Clear;
        return Some(PayloadEvent::Gap);
    }
    if let Some(payload) = state.entries.pop_front() {
        return Some(PayloadEvent::Payload(payload));
    }
    match state.lifecycle {
        QueueLifecycle::Stopped => Some(PayloadEvent::Stopped),
        QueueLifecycle::Open => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SubscriberId(u64);

enum Sink {
    Wake {
        filter: PayloadFilter,
        slot: Arc<WakeSlot>,
    },
    Payloads(Arc<PayloadQueue>),
}

impl Sink {
    fn push_gap(&self) {
        match self {
            Sink::Wake { slot, .. } => slot.push(WakeSignal::Gap),
            Sink::Payloads(queue) => queue.push_gap(),
        }
    }

    fn stop(&self) {
        match self {
            Sink::Wake { slot, .. } => slot.stop(),
            Sink::Payloads(queue) => queue.stop(),
        }
    }
}

/// Whether the subscriber's caller still waits for the LISTEN.
enum Confirmation {
    Waiting(oneshot::Sender<Result<(), SubscribeError>>),
    Confirmed,
}

struct Subscriber {
    channel: ChannelName,
    sink: Sink,
    confirmation: Confirmation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lifecycle {
    Running,
    Closing,
}

struct Registry {
    lifecycle: Lifecycle,
    next_id: u64,
    generation: u64,
    subscribers: HashMap<SubscriberId, Subscriber>,
    by_channel: HashMap<ChannelName, Vec<SubscriberId>>,
}

impl Registry {
    fn new() -> Self {
        Self {
            lifecycle: Lifecycle::Running,
            next_id: 0,
            generation: 1,
            subscribers: HashMap::new(),
            by_channel: HashMap::new(),
        }
    }

    fn insert_subscriber(&mut self, id: SubscriberId, subscriber: Subscriber) {
        let channel = subscriber.channel.clone();
        let _previous = self.subscribers.insert(id, subscriber);
        self.by_channel.entry(channel).or_default().push(id);
        self.generation = self.generation.wrapping_add(1);
    }

    fn remove_subscriber(&mut self, id: SubscriberId) -> Option<Subscriber> {
        let removed = self.subscribers.remove(&id)?;
        if let Some(ids) = self.by_channel.get_mut(&removed.channel) {
            if let Some(pos) = ids.iter().position(|existing| *existing == id) {
                let _ = ids.swap_remove(pos);
            }
            if ids.is_empty() {
                let _ = self.by_channel.remove(&removed.channel);
            }
        }
        self.generation = self.generation.wrapping_add(1);
        Some(removed)
    }
}

/// State shared by the handle, the subscriptions, the listener task and the
/// connection driver.
struct Shared {
    registry: Mutex<Registry>,
    task_wake: Notify,
    notifications: AtomicU64,
    link: Mutex<ListenerLink>,
    probe_wake_armed: AtomicBool,
}

struct Snapshot {
    lifecycle: Lifecycle,
    generation: u64,
    desired: HashSet<ChannelName>,
}

impl Shared {
    fn new() -> Self {
        Self {
            registry: Mutex::new(Registry::new()),
            task_wake: Notify::new(),
            notifications: AtomicU64::new(0),
            link: Mutex::new(ListenerLink::NotConnected {
                since: Instant::now(),
            }),
            probe_wake_armed: AtomicBool::new(false),
        }
    }

    fn snapshot(&self) -> Snapshot {
        let registry = lock(&self.registry);
        Snapshot {
            lifecycle: registry.lifecycle,
            generation: registry.generation,
            desired: registry.by_channel.keys().cloned().collect(),
        }
    }

    /// Reads lifecycle without allocating; builds a desired-channel snapshot
    /// only when the subscription registry changed since `seen_generation`.
    fn snapshot_if_changed(&self, seen_generation: u64) -> (Lifecycle, Option<Snapshot>) {
        let registry = lock(&self.registry);
        if registry.generation == seen_generation {
            return (registry.lifecycle, None);
        }
        let snapshot = Snapshot {
            lifecycle: registry.lifecycle,
            generation: registry.generation,
            desired: registry.by_channel.keys().cloned().collect(),
        };
        (registry.lifecycle, Some(snapshot))
    }

    /// Delivers one notification to every subscriber of its channel: a
    /// gap for the gap notice ([`GAP_NOTICE_PAYLOAD`]), else the
    /// notification by each subscriber's filter. Never waits for a consumer.
    fn dispatch(&self, channel: &str, payload: &str) {
        let _inspected = self.dispatch_counted(channel, payload);
    }

    fn dispatch_counted(&self, channel: &str, payload: &str) -> usize {
        let _previous = self.notifications.fetch_add(1, Ordering::Relaxed);
        if self.probe_wake_armed.load(Ordering::Relaxed)
            && self.probe_wake_armed.swap(false, Ordering::AcqRel)
        {
            self.task_wake.notify_one();
        }
        let registry = lock(&self.registry);
        let Some(ids) = registry.by_channel.get(channel) else {
            return 0;
        };
        let mut inspected = 0usize;
        for id in ids {
            let Some(subscriber) = registry.subscribers.get(id) else {
                continue;
            };
            inspected += 1;
            match &subscriber.sink {
                sink if payload == GAP_NOTICE_PAYLOAD => sink.push_gap(),
                Sink::Wake { filter, slot } if filter.admits(payload) => {
                    slot.push(WakeSignal::Notified);
                }
                Sink::Wake { .. } => {}
                Sink::Payloads(queue) => queue.push_payload(payload),
            }
        }
        inspected
    }

    fn note_connected(&self) {
        *lock(&self.link) = ListenerLink::Connected;
    }

    /// Notes that there is no connection. The time of the first such note
    /// after a connection stays.
    fn note_not_connected(&self) {
        let mut link = lock(&self.link);
        match *link {
            ListenerLink::Connected => {
                *link = ListenerLink::NotConnected {
                    since: Instant::now(),
                };
            }
            ListenerLink::NotConnected { .. } => {}
        }
    }

    fn notification_count(&self) -> u64 {
        self.notifications.load(Ordering::Relaxed)
    }

    /// Confirms the waiting subscribers whose channel the connection has
    /// LISTENed (`listened`). Any other waiting subscriber stays waiting: it
    /// registered after the snapshot of the turn, and its registration stored
    /// a `task_wake` permit, so the next turn LISTENs its channel and then
    /// confirms it.
    fn confirm_listened(&self, listened: &HashSet<ChannelName>) {
        self.confirm_where(|channel| listened.contains(channel));
    }

    /// Confirms every waiting subscriber while the link is down after a
    /// working connection: the subscriber reads a gap after the reconnect.
    fn confirm_all_waiting(&self) {
        self.confirm_where(|_| true);
    }

    fn confirm_where(&self, confirmed: impl Fn(&ChannelName) -> bool) {
        let mut registry = lock(&self.registry);
        for subscriber in registry.subscribers.values_mut() {
            if !confirmed(&subscriber.channel) {
                continue;
            }
            match std::mem::replace(&mut subscriber.confirmation, Confirmation::Confirmed) {
                Confirmation::Waiting(sender) => {
                    let _caller_gone = sender.send(Ok(()));
                }
                Confirmation::Confirmed => {}
            }
        }
    }

    /// Removes every subscriber whose caller still waits, and answers it.
    fn fail_waiting(&self, error: &SubscribeError) {
        let mut registry = lock(&self.registry);
        let waiting: Vec<SubscriberId> = registry
            .subscribers
            .iter()
            .filter(|(_, subscriber)| matches!(subscriber.confirmation, Confirmation::Waiting(_)))
            .map(|(id, _)| *id)
            .collect();
        for id in waiting {
            if let Some(subscriber) = registry.remove_subscriber(id) {
                match subscriber.confirmation {
                    Confirmation::Waiting(sender) => {
                        let _caller_gone = sender.send(Err(error.clone()));
                    }
                    Confirmation::Confirmed => {}
                }
            }
        }
    }

    fn gap_all(&self) {
        let registry = lock(&self.registry);
        for subscriber in registry.subscribers.values() {
            subscriber.sink.push_gap();
        }
    }

    /// Stops every subscription and empties the registry.
    fn stop_all(&self) {
        let mut registry = lock(&self.registry);
        registry.lifecycle = Lifecycle::Closing;
        registry.by_channel.clear();
        registry.generation = registry.generation.wrapping_add(1);
        for (_, subscriber) in registry.subscribers.drain() {
            subscriber.sink.stop();
            match subscriber.confirmation {
                Confirmation::Waiting(sender) => {
                    let _caller_gone = sender.send(Err(SubscribeError::ListenerStopped));
                }
                Confirmation::Confirmed => {}
            }
        }
    }

    fn remove(&self, id: SubscriberId) {
        let _removed = lock(&self.registry).remove_subscriber(id);
        self.task_wake.notify_one();
    }

    fn begin_close(&self) {
        let mut registry = lock(&self.registry);
        registry.lifecycle = Lifecycle::Closing;
        registry.generation = registry.generation.wrapping_add(1);
        drop(registry);
        self.task_wake.notify_one();
    }
}

enum TaskSlot {
    Running(JoinHandle<()>),
    Joined,
}

struct ListenerOwner {
    shared: Arc<Shared>,
    task: Mutex<TaskSlot>,
    subscribe_bound: Duration,
}

/// Dropping the last handle stops the listener task, as a close does.
impl Drop for ListenerOwner {
    fn drop(&mut self) {
        self.shared.begin_close();
    }
}

/// The handle of the process's listener. Cheap to clone.
#[derive(Clone)]
pub struct Listener {
    owner: Arc<ListenerOwner>,
}

impl Listener {
    /// Starts the listener task on the runtime of the process
    /// ([`crate::process_runtime`]), so its connection serves every runtime
    /// of the process. The connection opens at the first subscription.
    ///
    /// When the process runtime cannot be used, the task starts on the
    /// caller's runtime (which must exist) and fails every subscription with
    /// [`SubscribeError::StartFailed`] and the refusal as its cause.
    pub fn start(plan: Arc<ConnectPlan>) -> Listener {
        let shared = Arc::new(Shared::new());
        let subscribe_bound = RECONNECT_BACKOFF_LIMIT
            .saturating_add(plan.attempt_bound())
            .saturating_add(LISTENER_STATEMENT_BOUND.saturating_mul(2));
        let masked_url = plan.masked_url().clone();
        let task = match spawn_on_process_runtime(run_listener(Arc::clone(&shared), plan)) {
            Ok(task) => task,
            Err(refusal) => {
                tracing::error!(
                    target: LOG_TARGET,
                    %refusal,
                    "the listener cannot run: the process runtime cannot be used",
                );
                let cause = Arc::new(ListenerStartFailure::Connect(ConnectError {
                    masked_url,
                    cause: ConnectFailure::RuntimeUnavailable(refusal),
                }));
                tokio::spawn(refuse_subscriptions(Arc::clone(&shared), cause))
            }
        };
        Listener {
            owner: Arc::new(ListenerOwner {
                shared,
                task: Mutex::new(TaskSlot::Running(task)),
                subscribe_bound,
            }),
        }
    }

    /// Subscribes to wakes of a channel. Returns once the channel is LISTENed,
    /// or once a reconnect is under way (a gap follows it).
    pub async fn subscribe_wake(
        &self,
        channel: ChannelName,
        filter: PayloadFilter,
    ) -> Result<WakeSubscription, SubscribeError> {
        let slot = Arc::new(WakeSlot::new());
        let sink = Sink::Wake {
            filter,
            slot: Arc::clone(&slot),
        };
        let registration = self.subscribe(channel, sink).await?;
        Ok(WakeSubscription {
            _registration: registration,
            slot,
        })
    }

    /// Subscribes to the payloads of a channel.
    pub async fn subscribe_payloads(
        &self,
        channel: ChannelName,
        capacity: QueueCapacity,
    ) -> Result<PayloadSubscription, SubscribeError> {
        let queue = Arc::new(PayloadQueue::new(capacity));
        let registration = self
            .subscribe(channel, Sink::Payloads(Arc::clone(&queue)))
            .await?;
        Ok(PayloadSubscription {
            _registration: registration,
            queue,
        })
    }

    /// Whether the listener has its connection now, or since when it has none.
    pub fn link(&self) -> ListenerLink {
        *lock(&self.owner.shared.link)
    }

    /// Whether the listener task still runs: it was not closed, and its
    /// runtime has not dropped it.
    pub fn is_running(&self) -> bool {
        match &*lock(&self.owner.task) {
            TaskSlot::Running(task) => !task.is_finished(),
            TaskSlot::Joined => false,
        }
    }

    /// Stops the listener: every subscription reads `Stopped`, the connection
    /// closes, and later subscriptions are refused. Waits at most
    /// [`LISTENER_CLOSE_BOUND`] for the task, then aborts it.
    pub async fn close(&self) -> ListenerClose {
        self.owner.shared.begin_close();
        let slot = std::mem::replace(&mut *lock(&self.owner.task), TaskSlot::Joined);
        let outcome = match slot {
            TaskSlot::Joined => ListenerClose::AlreadyClosed,
            TaskSlot::Running(mut task) => {
                match tokio::time::timeout(LISTENER_CLOSE_BOUND, &mut task).await {
                    Ok(Ok(())) => ListenerClose::Closed,
                    Ok(Err(join_error)) => match join_error.try_into_panic() {
                        Ok(panic) => std::panic::resume_unwind(panic),
                        Err(_cancelled) => ListenerClose::Closed,
                    },
                    Err(_elapsed) => {
                        task.abort();
                        ListenerClose::Aborted {
                            bound: LISTENER_CLOSE_BOUND,
                        }
                    }
                }
            }
        };
        self.owner.shared.stop_all();
        outcome
    }

    /// Puts a subscriber into the registry and waits until the listener
    /// confirms its LISTEN. The returned [`Registration`] owns the removal of
    /// the subscriber from the moment it enters the registry: a caller that
    /// is dropped while it waits, a refusal and a timeout all remove it.
    async fn subscribe(
        &self,
        channel: ChannelName,
        sink: Sink,
    ) -> Result<Registration, SubscribeError> {
        let shared = &self.owner.shared;
        let (sender, receiver) = oneshot::channel();
        let registration = {
            let mut registry = lock(&shared.registry);
            match registry.lifecycle {
                Lifecycle::Closing => return Err(SubscribeError::ListenerStopped),
                Lifecycle::Running => {}
            }
            if registry.subscribers.len() >= MAX_SUBSCRIPTIONS {
                return Err(SubscribeError::SubscriptionLimit {
                    limit: MAX_SUBSCRIPTIONS,
                });
            }
            let id = SubscriberId(registry.next_id);
            registry.next_id = registry.next_id.wrapping_add(1);
            registry.insert_subscriber(
                id,
                Subscriber {
                    channel,
                    sink,
                    confirmation: Confirmation::Waiting(sender),
                },
            );
            Registration {
                id,
                shared: Arc::clone(shared),
            }
        };
        shared.task_wake.notify_one();
        match tokio::time::timeout(self.owner.subscribe_bound, receiver).await {
            Ok(Ok(Ok(()))) => Ok(registration),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_task_gone)) => Err(SubscribeError::ListenerStopped),
            Err(_elapsed) => Err(SubscribeError::TimedOut {
                bound: self.owner.subscribe_bound,
            }),
        }
    }
}

/// A subscriber in the registry. Dropping it removes the subscriber, so the
/// listener UNLISTENs a channel that no subscriber wants any more. A removal
/// of a subscriber that a failure already removed changes nothing.
struct Registration {
    id: SubscriberId,
    shared: Arc<Shared>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.shared.remove(self.id);
    }
}

/// A wake subscription. Dropping it unsubscribes.
pub struct WakeSubscription {
    /// Removes the subscriber when the subscription drops.
    _registration: Registration,
    slot: Arc<WakeSlot>,
}

impl WakeSubscription {
    /// Polls for the next event without allocating a wait future.
    pub fn poll_recv(&self, context: &mut Context<'_>) -> Poll<WakeEvent> {
        self.slot.poll_recv(context)
    }

    /// Waits for the next event.
    pub async fn recv(&self) -> WakeEvent {
        self.slot.recv().await
    }

    /// Takes the pending event, if one is pending, with no wait: the same
    /// event that [`WakeSubscription::recv`] returns at once.
    pub fn take_pending(&self) -> PendingWake {
        self.slot.take()
    }
}

/// A payload subscription. Dropping it unsubscribes.
pub struct PayloadSubscription {
    /// Removes the subscriber when the subscription drops.
    _registration: Registration,
    queue: Arc<PayloadQueue>,
}

impl PayloadSubscription {
    /// Polls for the next event without allocating a wait future.
    pub fn poll_recv(&self, context: &mut Context<'_>) -> Poll<PayloadEvent> {
        self.queue.poll_recv(context)
    }

    /// Waits for the next event.
    pub async fn recv(&self) -> PayloadEvent {
        self.queue.recv().await
    }
}

/// Whether the listener has had a working connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum History {
    /// No connection worked yet: a failure fails the waiting subscribers.
    NeverConnected,
    /// A connection worked before: waiting subscribers are confirmed and read
    /// a gap after the reconnect.
    ConnectedBefore,
}

struct DownState {
    retry_at: Instant,
    delay: Duration,
    history: History,
}

impl DownState {
    fn after_failure(self) -> DownState {
        DownState {
            retry_at: Instant::now() + self.delay,
            delay: self.delay.saturating_mul(2).min(RECONNECT_BACKOFF_LIMIT),
            history: self.history,
        }
    }

    fn after_loss() -> DownState {
        DownState {
            retry_at: Instant::now() + RECONNECT_BACKOFF_FIRST,
            delay: RECONNECT_BACKOFF_FIRST
                .saturating_mul(2)
                .min(RECONNECT_BACKOFF_LIMIT),
            history: History::ConnectedBefore,
        }
    }
}

/// How the driver of a listener connection ended.
enum LinkEnd {
    Closed,
    Failed(tokio_postgres::Error),
}

struct UpState {
    client: Client,
    driver: JoinHandle<()>,
    ended: oneshot::Receiver<LinkEnd>,
    listened: HashSet<ChannelName>,
    reconciled_generation: u64,
    last_probe: Instant,
    notifications_at_probe: u64,
}

enum Link {
    Down(DownState),
    Up(Box<UpState>),
}

/// The listener task. Runs until the listener closes; each turn handles one
/// change: a subscription change, a connect attempt, a lost connection or a
/// probe.
/// The listener task when the process runtime cannot be used: it fails
/// each waiting subscription with `cause`, until the close.
async fn refuse_subscriptions(shared: Arc<Shared>, cause: Arc<ListenerStartFailure>) {
    loop {
        match shared.snapshot().lifecycle {
            Lifecycle::Closing => {
                shared.stop_all();
                return;
            }
            Lifecycle::Running => {}
        }
        shared.fail_waiting(&SubscribeError::StartFailed {
            cause: Arc::clone(&cause),
        });
        // A subscription and the close each wake the task; a wake before
        // this wait is kept as a permit.
        shared.task_wake.notified().await;
    }
}

async fn run_listener(shared: Arc<Shared>, plan: Arc<ConnectPlan>) {
    let mut link = Link::Down(DownState {
        retry_at: Instant::now(),
        delay: RECONNECT_BACKOFF_FIRST,
        history: History::NeverConnected,
    });
    loop {
        link = match link {
            Link::Down(down) => {
                let snapshot = shared.snapshot();
                match snapshot.lifecycle {
                    Lifecycle::Closing => {
                        shared.stop_all();
                        return;
                    }
                    Lifecycle::Running => step_down(&shared, &plan, down, &snapshot).await,
                }
            }
            Link::Up(up) => {
                let (lifecycle, changed) = shared.snapshot_if_changed(up.reconciled_generation);
                match lifecycle {
                    Lifecycle::Closing => {
                        up.driver.abort();
                        shared.stop_all();
                        return;
                    }
                    Lifecycle::Running => {
                        step_up(&shared, up, changed.as_ref(), plan.purpose()).await
                    }
                }
            }
        };
        match &link {
            Link::Up(_) => {}
            Link::Down(_) => shared.note_not_connected(),
        }
    }
}

async fn step_down(
    shared: &Arc<Shared>,
    plan: &ConnectPlan,
    down: DownState,
    snapshot: &Snapshot,
) -> Link {
    if snapshot.desired.is_empty() {
        shared.task_wake.notified().await;
        return Link::Down(DownState {
            retry_at: down.retry_at.min(Instant::now()),
            ..down
        });
    }
    if Instant::now() < down.retry_at {
        if let History::ConnectedBefore = down.history {
            shared.confirm_all_waiting();
        }
        tokio::select! {
            () = tokio::time::sleep_until(down.retry_at) => {}
            () = shared.task_wake.notified() => {}
        }
        return Link::Down(down);
    }
    let started = match open_connection(plan).await {
        Ok((client, connection)) => {
            bring_up(
                shared,
                client,
                connection,
                snapshot.generation,
                &snapshot.desired,
            )
            .await
        }
        Err(error) => Err(ListenerStartFailure::Connect(error)),
    };
    match started {
        Ok(up) => {
            // Before the subscribers read that they are confirmed.
            shared.note_connected();
            shared.confirm_listened(&up.listened);
            match down.history {
                History::ConnectedBefore => {
                    tracing::info!(target: LOG_TARGET, "the listener reconnected");
                    shared.gap_all();
                }
                History::NeverConnected => {}
            }
            Link::Up(Box::new(up))
        }
        Err(failure) => {
            tracing::warn!(target: LOG_TARGET, %failure, "the listener could not connect");
            match down.history {
                History::NeverConnected => shared.fail_waiting(&SubscribeError::StartFailed {
                    cause: Arc::new(failure),
                }),
                History::ConnectedBefore => shared.confirm_all_waiting(),
            }
            Link::Down(down.after_failure())
        }
    }
}

async fn bring_up(
    shared: &Arc<Shared>,
    client: Client,
    connection: DriverConnection,
    generation: u64,
    desired: &HashSet<ChannelName>,
) -> Result<UpState, ListenerStartFailure> {
    let (ended_sender, ended) = oneshot::channel();
    let driver = tokio::spawn(drive_connection(
        connection,
        Arc::clone(shared),
        ended_sender,
    ));
    let mut up = UpState {
        client,
        driver,
        ended,
        listened: HashSet::new(),
        reconciled_generation: generation,
        last_probe: Instant::now(),
        notifications_at_probe: shared.notification_count(),
    };
    match reconcile(&mut up, desired).await {
        Ok(()) => Ok(up),
        Err(failure) => {
            up.driver.abort();
            Err(failure)
        }
    }
}

/// How long to sleep before the next server probe is due.
fn next_probe_delay(activity: ActivitySinceProbe, since_probe: Duration) -> Duration {
    let interval = match activity {
        ActivitySinceProbe::Seen => PROBE_AFTER_ACTIVITY,
        ActivitySinceProbe::NotSeen => PROBE_AFTER_SILENCE,
    };
    interval.saturating_sub(since_probe)
}

async fn step_up(
    shared: &Arc<Shared>,
    mut up: Box<UpState>,
    changed: Option<&Snapshot>,
    purpose: ConnectPurpose,
) -> Link {
    if let Some(snapshot) = changed {
        if let Err(failure) = reconcile(&mut up, &snapshot.desired).await {
            tracing::warn!(target: LOG_TARGET, %failure, "the listener lost its connection");
            up.driver.abort();
            return Link::Down(DownState::after_loss());
        }
        up.reconciled_generation = snapshot.generation;
        shared.confirm_listened(&up.listened);
    }
    let mut activity = match shared.notification_count() == up.notifications_at_probe {
        true => ActivitySinceProbe::NotSeen,
        false => ActivitySinceProbe::Seen,
    };
    if activity == ActivitySinceProbe::NotSeen {
        shared.probe_wake_armed.store(true, Ordering::Release);
        if shared.notification_count() != up.notifications_at_probe {
            shared.probe_wake_armed.store(false, Ordering::Relaxed);
            activity = ActivitySinceProbe::Seen;
        }
    } else {
        shared.probe_wake_armed.store(false, Ordering::Relaxed);
    }
    let sleep_for = next_probe_delay(activity, up.last_probe.elapsed());
    if sleep_for.is_zero() {
        shared.probe_wake_armed.store(false, Ordering::Relaxed);
        return probe_if_due(shared, up, purpose).await;
    }
    tokio::select! {
        end = &mut up.ended => {
            shared.probe_wake_armed.store(false, Ordering::Relaxed);
            match end {
                Ok(LinkEnd::Failed(error)) => {
                    tracing::warn!(
                        target: LOG_TARGET,
                        %error,
                        "the listener connection failed: {error}",
                    );
                }
                Ok(LinkEnd::Closed) | Err(_) => {
                    tracing::warn!(target: LOG_TARGET, "the listener connection closed");
                }
            }
            up.driver.abort();
            Link::Down(DownState::after_loss())
        }
        () = shared.task_wake.notified() => {
            shared.probe_wake_armed.store(false, Ordering::Relaxed);
            Link::Up(up)
        }
        () = tokio::time::sleep(sleep_for) => {
            shared.probe_wake_armed.store(false, Ordering::Relaxed);
            probe_if_due(shared, up, purpose).await
        }
    }
}

/// LISTENs every wanted channel that is not LISTENed, and UNLISTENs every
/// LISTENed channel that no subscriber wants. At most one statement per
/// subscription.
async fn reconcile(
    up: &mut UpState,
    desired: &HashSet<ChannelName>,
) -> Result<(), ListenerStartFailure> {
    let to_listen: Vec<ChannelName> = desired.difference(&up.listened).cloned().collect();
    let to_unlisten: Vec<ChannelName> = up.listened.difference(desired).cloned().collect();
    for channel in to_listen {
        run_bounded(&up.client, &format!("LISTEN {}", channel.quoted())).await?;
        let _new = up.listened.insert(channel);
    }
    for channel in to_unlisten {
        run_bounded(&up.client, &format!("UNLISTEN {}", channel.quoted())).await?;
        let _present = up.listened.remove(&channel);
    }
    Ok(())
}

async fn run_bounded(client: &Client, sql: &str) -> Result<(), ListenerStartFailure> {
    match tokio::time::timeout(LISTENER_STATEMENT_BOUND, client.batch_execute(sql)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(ListenerStartFailure::Listen(error)),
        Err(_elapsed) => Err(ListenerStartFailure::ListenTimedOut {
            bound: LISTENER_STATEMENT_BOUND,
        }),
    }
}

/// Whether a probe runs at this tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeDue {
    Now,
    Later,
}

/// Whether a notification arrived since the last probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActivitySinceProbe {
    Seen,
    NotSeen,
}

/// The probe rule: after notification activity, a probe once
/// [`PROBE_AFTER_ACTIVITY`] has passed since the last probe; with no
/// activity, a probe once [`PROBE_AFTER_SILENCE`] has passed. Pure.
fn probe_due(activity: ActivitySinceProbe, since_probe: Duration) -> ProbeDue {
    match (
        activity,
        since_probe >= PROBE_AFTER_ACTIVITY,
        since_probe >= PROBE_AFTER_SILENCE,
    ) {
        (ActivitySinceProbe::Seen, true, _) | (_, _, true) => ProbeDue::Now,
        (ActivitySinceProbe::NotSeen, _, false) | (ActivitySinceProbe::Seen, false, false) => {
            ProbeDue::Later
        }
    }
}

async fn probe_if_due(shared: &Arc<Shared>, mut up: Box<UpState>, purpose: ConnectPurpose) -> Link {
    let notifications = shared.notification_count();
    let activity = match notifications == up.notifications_at_probe {
        true => ActivitySinceProbe::NotSeen,
        false => ActivitySinceProbe::Seen,
    };
    let due = probe_due(activity, up.last_probe.elapsed());
    match due {
        ProbeDue::Later => Link::Up(up),
        ProbeDue::Now => match probe_server(&up.client)
            .await
            .map(|server| probe_verdict(purpose, server))
        {
            Ok(ProbeVerdict::Keep) => {
                up.last_probe = Instant::now();
                up.notifications_at_probe = notifications;
                Link::Up(up)
            }
            Ok(ProbeVerdict::ConnectAgain(reason)) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    %reason,
                    "the listener connects again: {reason}, so it gets no notification of the \
                     primary",
                );
                up.driver.abort();
                Link::Down(DownState::after_loss())
            }
            Err(failure) => {
                tracing::warn!(target: LOG_TARGET, %failure, "the listener probe failed");
                up.driver.abort();
                Link::Down(DownState::after_loss())
            }
        },
    }
}

/// What the answer of a probe means for the listener connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeVerdict {
    /// The connection stays.
    Keep,
    /// The listener connects again, as after a lost connection.
    ConnectAgain(ReadOnlyServer),
}

/// The verdict of a probe that found `server` on a listener connection of
/// `purpose`. Pure.
///
/// - [`ConnectPurpose::Writes`]: a server that takes no writes is a loss.
///   Its events are not those of the primary that the process writes to.
/// - [`ConnectPurpose::MonitoringReads`]: only a standby is a loss. The
///   listener follows the pools of the monitoring command, which may reach
///   a primary through a role whose transactions are read-only; `LISTEN`
///   works there, and its notifications are those of the server that the
///   pools read.
fn probe_verdict(purpose: ConnectPurpose, server: ServerWrites) -> ProbeVerdict {
    match (purpose, server) {
        (_, ServerWrites::Accepted)
        | (
            ConnectPurpose::MonitoringReads,
            ServerWrites::Refused(ReadOnlyServer::ReadOnlyTransactions),
        ) => ProbeVerdict::Keep,
        (ConnectPurpose::Writes, ServerWrites::Refused(reason))
        | (
            ConnectPurpose::MonitoringReads,
            ServerWrites::Refused(reason @ ReadOnlyServer::InRecovery),
        ) => ProbeVerdict::ConnectAgain(reason),
    }
}

/// Why a probe of the listener connection gave no answer.
#[derive(Debug, thiserror::Error)]
enum ProbeFailure {
    /// The server refused the probe, or the connection failed during it.
    #[error("the probe failed: {}", DriverErrorText(.0))]
    Statement(tokio_postgres::Error),
    /// The probe did not end within its bound.
    #[error("the probe did not end within {bound:?}")]
    TimedOut { bound: Duration },
    /// The answer is outside the contract of the probe statement.
    #[error("the probe answer does not decode: {0}")]
    Answer(ProbeAnswerError),
}

/// Why the answer of a probe does not decode.
#[derive(Debug, thiserror::Error)]
enum ProbeAnswerError {
    /// The probe answers one row.
    #[error("{rows} rows; the probe answers one")]
    RowCount { rows: usize },
    /// A column is missing.
    #[error("column {name}: {cause}")]
    ColumnMissing {
        name: &'static str,
        cause: tokio_postgres::Error,
    },
    /// A column is NULL.
    #[error("column {name} is NULL")]
    ColumnNull { name: &'static str },
    /// The two values are not an answer of a server.
    #[error("{0}")]
    Unknown(ServerWritesUnknown),
}

/// One probe of the listener connection ([`SERVER_WRITES_SQL`], simple
/// query protocol), within [`LISTENER_STATEMENT_BOUND`]: whether its server
/// takes writes.
///
/// Errors: [`ProbeFailure`].
async fn probe_server(client: &Client) -> Result<ServerWrites, ProbeFailure> {
    let messages = match tokio::time::timeout(
        LISTENER_STATEMENT_BOUND,
        client.simple_query(SERVER_WRITES_SQL),
    )
    .await
    {
        Ok(Ok(messages)) => messages,
        Ok(Err(error)) => return Err(ProbeFailure::Statement(error)),
        Err(_elapsed) => {
            return Err(ProbeFailure::TimedOut {
                bound: LISTENER_STATEMENT_BOUND,
            })
        }
    };
    server_writes_of_messages(&messages).map_err(ProbeFailure::Answer)
}

/// The answer of the messages of one [`SERVER_WRITES_SQL`]. Pure.
///
/// Errors: [`ProbeAnswerError`]: not exactly one row, or a column that is
/// missing, NULL or outside the answers of [`server_writes_of`].
fn server_writes_of_messages(
    messages: &[SimpleQueryMessage],
) -> Result<ServerWrites, ProbeAnswerError> {
    let rows: Vec<&SimpleQueryRow> = messages
        .iter()
        .filter_map(|message| {
            #[allow(
                clippy::wildcard_enum_match_arm,
                reason = "SimpleQueryMessage is non-exhaustive; command tags, row descriptions and later variants carry no row"
            )]
            match message {
                SimpleQueryMessage::Row(row) => Some(row),
                _ => None,
            }
        })
        .collect();
    let [row] = rows.as_slice() else {
        return Err(ProbeAnswerError::RowCount { rows: rows.len() });
    };
    server_writes_of(
        text_column(row, "in_recovery")?,
        text_column(row, "transaction_read_only")?,
    )
    .map_err(ProbeAnswerError::Unknown)
}

/// The text of column `name` of `row`. Pure.
///
/// Errors: [`ProbeAnswerError::ColumnMissing`],
/// [`ProbeAnswerError::ColumnNull`].
fn text_column<'row>(
    row: &'row SimpleQueryRow,
    name: &'static str,
) -> Result<&'row str, ProbeAnswerError> {
    match row.try_get(name) {
        Ok(Some(value)) => Ok(value),
        Ok(None) => Err(ProbeAnswerError::ColumnNull { name }),
        Err(cause) => Err(ProbeAnswerError::ColumnMissing { name, cause }),
    }
}

/// Drives the listener connection and delivers its notifications. Ends when
/// the connection ends, and reports how.
async fn drive_connection(
    mut connection: DriverConnection,
    shared: Arc<Shared>,
    ended: oneshot::Sender<LinkEnd>,
) {
    let end = loop {
        match std::future::poll_fn(|context| connection.poll_message(context)).await {
            Some(Ok(AsyncMessage::Notification(notification))) => {
                shared.dispatch(notification.channel(), notification.payload());
            }
            Some(Ok(_notice_or_other)) => {}
            Some(Err(error)) => break LinkEnd::Failed(error),
            None => break LinkEnd::Closed,
        }
    };
    let _listener_gone = ended.send(end);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The listener of a process that writes connects again on every
    /// server that takes no writes; the listener of a monitoring command
    /// only on a standby.
    #[test]
    fn each_purpose_and_server_answer_has_its_probe_verdict() {
        let read_only = ServerWrites::Refused(ReadOnlyServer::ReadOnlyTransactions);
        let standby = ServerWrites::Refused(ReadOnlyServer::InRecovery);
        let cases = [
            (
                ConnectPurpose::Writes,
                ServerWrites::Accepted,
                ProbeVerdict::Keep,
            ),
            (
                ConnectPurpose::Writes,
                read_only,
                ProbeVerdict::ConnectAgain(ReadOnlyServer::ReadOnlyTransactions),
            ),
            (
                ConnectPurpose::Writes,
                standby,
                ProbeVerdict::ConnectAgain(ReadOnlyServer::InRecovery),
            ),
            (
                ConnectPurpose::MonitoringReads,
                ServerWrites::Accepted,
                ProbeVerdict::Keep,
            ),
            (
                ConnectPurpose::MonitoringReads,
                read_only,
                ProbeVerdict::Keep,
            ),
            (
                ConnectPurpose::MonitoringReads,
                standby,
                ProbeVerdict::ConnectAgain(ReadOnlyServer::InRecovery),
            ),
        ];
        for (purpose, server, verdict) in cases {
            assert_eq!(
                probe_verdict(purpose, server),
                verdict,
                "{purpose:?} {server:?}"
            );
        }
    }

    #[test]
    fn channel_names_are_bounded() {
        assert!(ChannelName::parse("task_queue_default").is_ok());
        assert_eq!(ChannelName::parse(""), Err(ChannelNameError::Empty));
        assert_eq!(
            ChannelName::parse(&"c".repeat(MAX_CHANNEL_NAME_BYTES + 1)),
            Err(ChannelNameError::TooLong {
                length: MAX_CHANNEL_NAME_BYTES + 1,
                limit: MAX_CHANNEL_NAME_BYTES
            }),
        );
        assert!(ChannelName::parse(&"c".repeat(MAX_CHANNEL_NAME_BYTES)).is_ok());
        assert_eq!(
            ChannelName::parse("a\0b"),
            Err(ChannelNameError::ContainsNul)
        );
    }

    /// Notifications that keep arriving start at most one probe per
    /// [`PROBE_AFTER_ACTIVITY`]; with no notification the probe waits for
    /// [`PROBE_AFTER_SILENCE`].
    #[test]
    fn the_next_probe_follows_activity_or_silence() {
        let just_under = |bound: Duration| bound - Duration::from_millis(1);
        assert_eq!(
            probe_due(ActivitySinceProbe::Seen, Duration::ZERO),
            ProbeDue::Later
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::Seen, just_under(PROBE_AFTER_ACTIVITY)),
            ProbeDue::Later
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::Seen, PROBE_AFTER_ACTIVITY),
            ProbeDue::Now
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::NotSeen, PROBE_AFTER_ACTIVITY),
            ProbeDue::Later
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::NotSeen, just_under(PROBE_AFTER_SILENCE)),
            ProbeDue::Later
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::NotSeen, PROBE_AFTER_SILENCE),
            ProbeDue::Now
        );
        assert_eq!(
            probe_due(ActivitySinceProbe::Seen, PROBE_AFTER_SILENCE),
            ProbeDue::Now
        );
    }

    #[test]
    fn a_channel_name_is_quoted_with_doubled_quotes() {
        let name = ChannelName::parse("Task\"Queue").expect("valid name");
        assert_eq!(name.quoted(), "\"Task\"\"Queue\"");
    }

    #[test]
    fn queue_capacity_is_bounded() {
        assert_eq!(QueueCapacity::new(0), Err(QueueCapacityError::Zero));
        assert_eq!(
            QueueCapacity::new(MAX_PAYLOAD_QUEUE_CAPACITY + 1),
            Err(QueueCapacityError::AboveLimit {
                capacity: MAX_PAYLOAD_QUEUE_CAPACITY + 1,
                limit: MAX_PAYLOAD_QUEUE_CAPACITY
            }),
        );
        assert_eq!(
            QueueCapacity::new(DEFAULT_PAYLOAD_QUEUE_CAPACITY).map(QueueCapacity::get),
            Ok(DEFAULT_PAYLOAD_QUEUE_CAPACITY)
        );
    }

    #[tokio::test]
    async fn a_wake_slot_holds_one_signal_and_a_gap_wins() {
        let slot = WakeSlot::new();
        slot.push(WakeSignal::Notified);
        slot.push(WakeSignal::Notified);
        assert_eq!(slot.recv().await, WakeEvent::Notified);
        slot.push(WakeSignal::Notified);
        slot.push(WakeSignal::Gap);
        slot.push(WakeSignal::Notified);
        assert_eq!(slot.recv().await, WakeEvent::Gap);
        slot.stop();
        slot.push(WakeSignal::Notified);
        assert_eq!(slot.recv().await, WakeEvent::Stopped);
        assert_eq!(slot.recv().await, WakeEvent::Stopped);
    }

    #[tokio::test]
    async fn a_full_payload_queue_drops_the_oldest_and_reads_overflowed_once() {
        let queue = PayloadQueue::new(QueueCapacity::new(2).expect("valid capacity"));
        queue.push_payload("one");
        queue.push_payload("two");
        queue.push_payload("three");
        assert_eq!(queue.recv().await, PayloadEvent::Overflowed);
        assert_eq!(queue.recv().await, PayloadEvent::Payload("two".to_owned()));
        assert_eq!(
            queue.recv().await,
            PayloadEvent::Payload("three".to_owned())
        );
        queue.push_gap();
        assert_eq!(queue.recv().await, PayloadEvent::Gap);
        queue.stop();
        queue.push_payload("after stop");
        assert_eq!(queue.recv().await, PayloadEvent::Stopped);
    }

    #[tokio::test]
    async fn dispatch_follows_channel_and_payload_filter() {
        let shared = Shared::new();
        let any = Arc::new(WakeSlot::new());
        let filtered = Arc::new(WakeSlot::new());
        let other_channel = Arc::new(WakeSlot::new());
        let queue = Arc::new(PayloadQueue::new(QueueCapacity::new(4).expect("capacity")));
        let channel = ChannelName::parse("task_done").expect("valid name");
        let other = ChannelName::parse("perennial_run_done").expect("valid name");
        {
            let mut registry = lock(&shared.registry);
            for (id, channel, sink) in [
                (
                    0,
                    channel.clone(),
                    Sink::Wake {
                        filter: PayloadFilter::AnyPayload,
                        slot: Arc::clone(&any),
                    },
                ),
                (
                    1,
                    channel.clone(),
                    Sink::Wake {
                        filter: PayloadFilter::Payload("wanted".to_owned()),
                        slot: Arc::clone(&filtered),
                    },
                ),
                (
                    2,
                    other,
                    Sink::Wake {
                        filter: PayloadFilter::AnyPayload,
                        slot: Arc::clone(&other_channel),
                    },
                ),
                (3, channel, Sink::Payloads(Arc::clone(&queue))),
            ] {
                registry.insert_subscriber(
                    SubscriberId(id),
                    Subscriber {
                        channel,
                        sink,
                        confirmation: Confirmation::Confirmed,
                    },
                );
            }
        }
        shared.dispatch("task_done", "other");
        shared.dispatch("task_done", "wanted");
        assert_eq!(shared.notification_count(), 2);
        assert_eq!(any.recv().await, WakeEvent::Notified);
        assert_eq!(filtered.recv().await, WakeEvent::Notified);
        assert_eq!(
            queue.recv().await,
            PayloadEvent::Payload("other".to_owned())
        );
        assert_eq!(
            queue.recv().await,
            PayloadEvent::Payload("wanted".to_owned())
        );
        shared.stop_all();
        assert_eq!(other_channel.recv().await, WakeEvent::Stopped);
        assert_eq!(queue.recv().await, PayloadEvent::Stopped);
    }

    /// The gap notice (the empty payload) of a channel is a gap for every
    /// subscriber of that channel, a payload filter included, and nothing
    /// for a subscriber of another channel.
    #[tokio::test]
    async fn the_gap_notice_is_a_gap_for_every_subscriber_of_its_channel() {
        let shared = Shared::new();
        let any = Arc::new(WakeSlot::new());
        let filtered = Arc::new(WakeSlot::new());
        let other_channel = Arc::new(WakeSlot::new());
        let queue = Arc::new(PayloadQueue::new(QueueCapacity::new(4).expect("capacity")));
        let channel = ChannelName::parse("task_queue_default").expect("valid name");
        let other = ChannelName::parse("task_done").expect("valid name");
        {
            let mut registry = lock(&shared.registry);
            for (id, channel, sink) in [
                (
                    0,
                    channel.clone(),
                    Sink::Wake {
                        filter: PayloadFilter::AnyPayload,
                        slot: Arc::clone(&any),
                    },
                ),
                (
                    1,
                    channel.clone(),
                    Sink::Wake {
                        filter: PayloadFilter::Payload("new".to_owned()),
                        slot: Arc::clone(&filtered),
                    },
                ),
                (
                    2,
                    other,
                    Sink::Wake {
                        filter: PayloadFilter::AnyPayload,
                        slot: Arc::clone(&other_channel),
                    },
                ),
                (3, channel, Sink::Payloads(Arc::clone(&queue))),
            ] {
                registry.insert_subscriber(
                    SubscriberId(id),
                    Subscriber {
                        channel,
                        sink,
                        confirmation: Confirmation::Confirmed,
                    },
                );
            }
        }
        shared.dispatch("task_queue_default", GAP_NOTICE_PAYLOAD);
        assert_eq!(any.recv().await, WakeEvent::Gap);
        assert_eq!(filtered.recv().await, WakeEvent::Gap);
        assert_eq!(queue.recv().await, PayloadEvent::Gap);
        shared.stop_all();
        assert_eq!(other_channel.recv().await, WakeEvent::Stopped);
    }

    /// A waiting subscriber is confirmed only when its channel is LISTENed;
    /// the others stay waiting.
    #[tokio::test]
    async fn confirm_listened_confirms_only_the_listened_channels() {
        let shared = Shared::new();
        let listened_channel = ChannelName::parse("task_done").expect("valid name");
        let unlistened_channel = ChannelName::parse("perennial_run_done").expect("valid name");
        let mut receivers = Vec::new();
        {
            let mut registry = lock(&shared.registry);
            for (id, channel) in [(0, listened_channel.clone()), (1, unlistened_channel)] {
                let (sender, receiver) = oneshot::channel();
                receivers.push(receiver);
                registry.insert_subscriber(
                    SubscriberId(id),
                    Subscriber {
                        channel,
                        sink: Sink::Wake {
                            filter: PayloadFilter::AnyPayload,
                            slot: Arc::new(WakeSlot::new()),
                        },
                        confirmation: Confirmation::Waiting(sender),
                    },
                );
            }
        }

        shared.confirm_listened(&HashSet::from([listened_channel]));

        let mut unlistened = receivers.pop().expect("two receivers");
        let mut listened = receivers.pop().expect("two receivers");
        assert!(matches!(listened.try_recv(), Ok(Ok(()))));
        assert!(
            matches!(
                unlistened.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ),
            "a subscriber whose channel is not LISTENed stays waiting",
        );
    }

    /// The subscribers in the registry of `listener`.
    fn subscriber_count(listener: &Listener) -> usize {
        lock(&listener.owner.shared.registry).subscribers.len()
    }

    /// A caller that is dropped while its subscribe waits for the LISTEN
    /// leaves no subscriber behind, so the listener UNLISTENs the channel.
    /// The server accepts the connection and never answers, so the LISTEN
    /// cannot confirm while the test runs.
    #[tokio::test]
    async fn a_subscribe_dropped_before_its_listen_confirms_leaves_no_subscriber() {
        use crate::db::environment::ConnectionEnvironment;
        use crate::db::url::parse_connection_url;
        use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

        let silent_server = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let port = silent_server
            .local_addr()
            .expect("the bound address")
            .port();
        let environment = ConnectionEnvironment::isolated();
        let settings = parse_connection_url(
            &format!("postgresql://user:pw@127.0.0.1:{port}/db"),
            &environment,
        )
        .expect("the URL parses");
        let plan = ConnectPlan::load(
            &settings,
            &environment,
            &DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        )
        .expect("the plan loads");
        let listener = Listener::start(Arc::new(plan));
        let channel = ChannelName::parse("task_done").expect("valid name");

        let mut subscribe = Box::pin(listener.subscribe_wake(channel, PayloadFilter::AnyPayload));
        assert!(
            futures::poll!(&mut subscribe).is_pending(),
            "the LISTEN cannot confirm on a server that never answers",
        );
        assert_eq!(subscriber_count(&listener), 1, "the subscribe registered");
        drop(subscribe);

        assert_eq!(
            subscriber_count(&listener),
            0,
            "the dropped subscribe left its subscriber behind",
        );
        drop(listener);
        drop(silent_server);
    }

    #[test]
    fn dispatch_indexes_by_channel_and_unchanged_generation_avoids_snapshot_allocs() {
        let shared = Shared::new();
        let mut next_id = 0u64;
        {
            let mut registry = lock(&shared.registry);
            for ch_idx in 0..100 {
                let channel =
                    ChannelName::parse(&format!("ch_{ch_idx}")).expect("valid channel name");
                for _ in 0..5 {
                    registry.insert_subscriber(
                        SubscriberId(next_id),
                        Subscriber {
                            channel: channel.clone(),
                            sink: Sink::Wake {
                                filter: PayloadFilter::AnyPayload,
                                slot: Arc::new(WakeSlot::new()),
                            },
                            confirmation: Confirmation::Confirmed,
                        },
                    );
                    next_id += 1;
                }
            }
        }

        // Dispatch checks only the 5 subscribers of ch_42 (not all 500) with 0 heap allocs.
        let before_dispatch =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        let inspected = shared.dispatch_counted("ch_42", "ping");
        let after_dispatch =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(inspected, 5);
        assert_eq!(after_dispatch - before_dispatch, 0);

        // Snapshot once to learn current generation, then verify 10 unchanged checks allocate 0 blocks.
        let snap = shared.snapshot();
        assert_eq!(snap.desired.len(), 100);
        let before_idle =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        for _ in 0..10 {
            let (lifecycle, changed) = shared.snapshot_if_changed(snap.generation);
            assert_eq!(lifecycle, Lifecycle::Running);
            assert!(changed.is_none());
        }
        let after_idle =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(after_idle - before_idle, 0);

        // Idle probe delay sleeps the full PROBE_AFTER_SILENCE instead of waking every 1s.
        assert_eq!(
            next_probe_delay(ActivitySinceProbe::NotSeen, Duration::ZERO),
            PROBE_AFTER_SILENCE
        );
        assert_eq!(
            next_probe_delay(ActivitySinceProbe::Seen, Duration::ZERO),
            PROBE_AFTER_ACTIVITY
        );
    }
}
