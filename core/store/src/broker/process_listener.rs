//! The process listener: one [`perennial_core_db::db::Listener`] per process, session URL
//! and socket settings, shared by every broker of the process. Every LISTEN of a broker and
//! of the modules that hold it subscribes here; none of them opens a listener
//! connection of its own.
//!
//! - Brokers on the same session URL with the same socket settings share one
//!   listener and its one connection, from every runtime of the process: the
//!   listener task and its connection run on the runtime of the process
//!   ([`perennial_core_db::process_runtime`]). The listener stops when the last broker
//!   that uses it drops.
//! - When the runtime of the process cannot be used, each broker gets a
//!   listener of its own that refuses every subscription with the cause. It
//!   runs on the caller's runtime, so it is not shared, and a fork of the
//!   process never takes a listener of its parent.
//! - The listener starts at the first subscription. The session URL is
//!   parsed and its connection plan is loaded then, not when the broker is
//!   built, so building a broker reads no file.
//! - Every broker built from a config has a listener, observe-only brokers
//!   included (Python's web tool runs with migrations off and keeps its
//!   listener). Only a broker built from a pool with no session URL has none:
//!   every subscription is refused with [`ListenError::NoSessionUrl`].
//! - A refused plan is not kept: the next subscription loads it again.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::broker::core_rows::{read_unnamed_on, StatementLog};
use crate::broker::error::is_retryable_statement_failure;
use crate::broker::pools::PoolSettingsError;
use perennial_core_db::process_runtime::process_runtime;

use perennial_core_db::db::{
    parse_connection_url, ChannelName, CheckoutClass, ConnectPlan, ConnectPlanError,
    ConnectPurpose, ConnectionEnvironment, CorePool, EnvironmentError, Listener, ListenerLink,
    MaskedUrl, NotSentCause, ParameterType, PayloadFilter, PayloadSubscription, QueueCapacity,
    StatementFailure, SubscribeError, Transience, UrlError, WakeEvent, WakeSubscription,
    WorkDeadline, DEFAULT_PAYLOAD_QUEUE_CAPACITY,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::config::socket::SocketSettings;

/// The channel of task completions; the payload is the task id.
pub const TASK_DONE_CHANNEL: &str = "task_done";

/// The channel of workflow run ends (the end of a workflow run owes this
/// notice); the payload is the run id.
pub const RUN_DONE_CHANNEL: &str = "run_done";

/// The channel of workflow run changes: every write of a change notice of a
/// workflow run (its end, a state change, a published value) owes this
/// notice while a waiter row of the fact exists; the payload is the run id.
pub const RUN_CHANGE_CHANNEL: &str = "run_change";

/// The channel of replies to signals: the transaction that writes a reply owes this
/// notice; the payload is the id of the run that replied.
pub const RUN_REPLY_CHANNEL: &str = "run_reply";

/// PostgreSQL `NOTIFY` channel for stop requests on running attempts.
pub const CANCEL_CHANNEL: &str = "perennial_task_cancel";

pub use perennial_core_db::db::{SESSION_CAPABILITY_TIMEOUT, SESSION_CHECK_CHANNEL_PREFIX};

/// The channel name of a fixed name, or of a generated name whose length the
/// caller bounds below the channel limit.
///
/// Panics when the name is refused: every caller passes a name that fits, so a
/// refusal is a defect.
pub fn fixed_channel(name: &str) -> ChannelName {
    match ChannelName::parse(name) {
        Ok(channel) => channel,
        Err(refused) => unreachable!("the channel name {name:?} is built to fit: {refused}"),
    }
}

/// The queue size of every payload subscription of the broker: the size of
/// Python's listener queues.
pub fn default_payload_capacity() -> QueueCapacity {
    match QueueCapacity::new(DEFAULT_PAYLOAD_QUEUE_CAPACITY) {
        Ok(capacity) => capacity,
        Err(refused) => {
            unreachable!("DEFAULT_PAYLOAD_QUEUE_CAPACITY is within the queue limit: {refused}")
        }
    }
}

/// Loading the listener's connection plan failed. Nothing was connected.
#[derive(Debug, thiserror::Error)]
pub enum ListenerPlanError {
    #[error("the connection environment could not be read: {0}")]
    Environment(EnvironmentError),
    #[error("the session URL is refused: {0}")]
    Url(UrlError),
    /// A libpq variable is set that libpq would apply to the session, and the
    /// core does not apply it. The cause names the variable and what to do.
    #[error("{0}")]
    LibpqVariable(UrlError),
    #[error("the connection plan of the session URL could not be loaded: {0}")]
    Plan(ConnectPlanError),
    #[error("the runtime shut down while the connection plan of the session URL loaded")]
    LoadCancelled,
}

impl ListenerPlanError {
    /// The refusal `cause` of the parse of the session URL: of a set libpq
    /// variable, or of the text of the URL. Pure.
    fn of_url(cause: UrlError) -> ListenerPlanError {
        match cause.names_a_variable() {
            true => ListenerPlanError::LibpqVariable(cause),
            false => ListenerPlanError::Url(cause),
        }
    }
}

/// A subscription on the broker's listener was refused. Nothing is
/// subscribed.
#[derive(Debug, thiserror::Error)]
pub enum ListenError {
    /// The broker was built from a pool with no session URL, so it has no
    /// listener. It does not clear for this broker.
    #[error("this broker has no listener: it was built from a pool with no session URL")]
    NoSessionUrl,
    /// The session URL, the environment or a file the URL names was refused.
    /// The same settings are refused again.
    #[error("the listener cannot start: {0}")]
    PlanRefused(ListenerPlanError),
    /// The listener refused the subscription; its transience says whether a
    /// later subscription can succeed.
    #[error("{0}")]
    Subscribe(SubscribeError),
}

impl ListenError {
    pub fn transience(&self) -> Transience {
        match self {
            ListenError::NoSessionUrl | ListenError::PlanRefused(_) => Transience::Permanent,
            ListenError::Subscribe(refused) => refused.transience(),
        }
    }

    /// Whether a later subscription can succeed.
    pub fn is_retryable(&self) -> bool {
        match self.transience() {
            Transience::Transient => true,
            Transience::Permanent => false,
        }
    }
}

/// The listener refused the subscription of one channel: the channel and
/// the cause. Nothing of that channel is subscribed.
#[derive(Debug, thiserror::Error)]
#[error("the channel {} could not be subscribed: {cause}", .channel.as_str())]
pub struct ChannelSubscriptionRefused {
    pub channel: ChannelName,
    pub cause: ListenError,
}

/// What ended the session check before its NOTIFY arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckInterruption {
    /// The listener reconnected: the NOTIFY may have been sent while it was
    /// down.
    Reconnected,
    /// The listener stopped.
    Stopped,
}

impl fmt::Display for CheckInterruption {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CheckInterruption::Reconnected => formatter.write_str("reconnected"),
            CheckInterruption::Stopped => formatter.write_str("stopped"),
        }
    }
}

/// Why the session check of a worker boot did not pass. The check's
/// subscription is dropped; nothing else changed.
#[derive(Debug, thiserror::Error)]
pub enum SessionCheckFailure {
    /// LISTEN was accepted, but the NOTIFY did not arrive within the bound:
    /// the session URL does not keep session state (for example PgBouncer
    /// transaction pooling). Not retryable: the same URL fails again.
    #[error(
        "LISTEN on {session_url} received no NOTIFY within {} ms: the session URL does not \
         keep session state (for example PgBouncer transaction pooling), or it leads to \
         another database than the database URL; give a direct or session-pooled URL of the \
         same database",
        .waited.as_millis()
    )]
    NotCapable {
        session_url: MaskedUrl,
        waited: Duration,
    },
    /// The broker's core pools were closed and their settings were refused
    /// when they opened again. Not retryable: the same settings are refused
    /// again.
    #[error("the session check could not open the core pools: {0}")]
    PoolSettings(PoolSettingsError),
    /// The `SELECT 1` on the session core pool failed. A session URL that does
    /// not keep a transaction (PgBouncer statement pooling) is a permanent
    /// failure, not retryable; a database that cannot be reached is retryable.
    #[error("the session check's statement on the session pool failed: {0}")]
    SessionPool(StatementFailure),
    /// The check could not subscribe on the broker's listener. Retryable when
    /// the refusal is transient (a database that cannot be reached).
    #[error("the session check could not subscribe: {0}")]
    Subscribe(ListenError),
    /// The NOTIFY on the main core pool failed. A main URL that does not keep
    /// a transaction is a permanent failure, not retryable; a database that
    /// cannot be reached is retryable.
    #[error("the session check could not send its NOTIFY: {0}")]
    Notify(StatementFailure),
    /// The listener reconnected or stopped before the NOTIFY arrived, so the
    /// check proves nothing. Retryable.
    #[error("the listener {0} during the session check")]
    Interrupted(CheckInterruption),
    /// The steps of the check did not end within `bound`, so the check proves nothing.
    /// Retryable.
    #[error("the session check gave no answer within {} s", .bound.as_secs())]
    NoAnswer { bound: Duration },
}

impl SessionCheckFailure {
    /// Whether a later check can pass.
    pub fn is_retryable(&self) -> bool {
        match self {
            SessionCheckFailure::NotCapable { .. } | SessionCheckFailure::PoolSettings(_) => false,
            SessionCheckFailure::SessionPool(failure) | SessionCheckFailure::Notify(failure) => {
                is_retryable_statement_failure(failure)
            }
            SessionCheckFailure::Subscribe(refused) => refused.is_retryable(),
            SessionCheckFailure::Interrupted(_) | SessionCheckFailure::NoAnswer { .. } => true,
        }
    }
}

/// Why the LISTEN probe ([`probe_session_listen_capability`], and the probe
/// of the live check and the worker boot's session check) did not prove that
/// the listen URL delivers a NOTIFY: one variant per outcome of the probe.
/// The probe's subscription is dropped; nothing else changed.
#[derive(Debug, thiserror::Error)]
pub enum ListenProbeFailure {
    /// LISTEN was accepted, but the NOTIFY did not arrive within the bound:
    /// the session URL does not keep session state (for example PgBouncer
    /// transaction pooling). Not retryable: the same URL fails again.
    #[error(
        "LISTEN on {session_url} received no NOTIFY within {} ms: the session URL does not \
         keep session state (for example PgBouncer transaction pooling)",
        .waited.as_millis()
    )]
    NotDelivered {
        session_url: MaskedUrl,
        waited: Duration,
    },
    /// The probe could not LISTEN on the session URL. Retryable when the
    /// refusal is transient (a database that cannot be reached).
    #[error("the probe could not LISTEN on the session URL: {0}")]
    Subscribe(ListenError),
    /// The NOTIFY on the main core pool failed.
    #[error("the probe could not send its NOTIFY: {0}")]
    Notify(StatementFailure),
    /// The listener reconnected or stopped before the NOTIFY arrived, so the
    /// probe proves nothing. Retryable.
    #[error("the listener {0} during the probe")]
    Interrupted(CheckInterruption),
}

impl ListenProbeFailure {
    /// Whether a later probe can pass.
    pub fn is_retryable(&self) -> bool {
        match self {
            ListenProbeFailure::NotDelivered { .. } => false,
            ListenProbeFailure::Subscribe(refused) => refused.is_retryable(),
            ListenProbeFailure::Notify(failure) => is_retryable_statement_failure(failure),
            ListenProbeFailure::Interrupted(_) => true,
        }
    }
}

/// The session check of a worker fails with the cause of its LISTEN probe.
impl From<ListenProbeFailure> for SessionCheckFailure {
    fn from(failure: ListenProbeFailure) -> Self {
        match failure {
            ListenProbeFailure::NotDelivered {
                session_url,
                waited,
            } => SessionCheckFailure::NotCapable {
                session_url,
                waited,
            },
            ListenProbeFailure::Subscribe(refused) => SessionCheckFailure::Subscribe(refused),
            ListenProbeFailure::Notify(failure) => SessionCheckFailure::Notify(failure),
            ListenProbeFailure::Interrupted(interruption) => {
                SessionCheckFailure::Interrupted(interruption)
            }
        }
    }
}

/// The session URL text. `Debug` does not show it: the URL can hold a
/// password.
#[derive(Clone)]
struct SessionUrl(String);

impl fmt::Debug for SessionUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SessionUrl(..)")
    }
}

#[derive(Debug)]
enum ListenerSource {
    SessionUrl {
        session_url: SessionUrl,
        socket: SocketSettings,
        purpose: ConnectPurpose,
    },
    /// The plan of a pool whose URL is the session URL.
    LoadedPlan(Arc<ConnectPlan>),
    /// A broker built from a pool with no session URL.
    NoSessionUrl,
}

/// The started listener and the session URL it connects to, with the
/// password masked.
pub struct StartedListener {
    listener: Listener,
    masked_url: MaskedUrl,
}

impl StartedListener {
    /// Starts the listener of `plan` ([`Listener::start`]). The connection
    /// opens at the first subscription.
    fn start(plan: Arc<ConnectPlan>) -> StartedListener {
        let masked_url = plan.masked_url().clone();
        StartedListener {
            listener: Listener::start(plan),
            masked_url,
        }
    }

    /// The session URL, with the password masked.
    pub fn masked_url(&self) -> &MaskedUrl {
        &self.masked_url
    }

    /// Whether the listener has its connection now; see [`Listener::link`].
    pub fn link(&self) -> ListenerLink {
        self.listener.link()
    }

    /// Subscribes to wakes of `channel`; see [`Listener::subscribe_wake`].
    pub async fn subscribe_wake(
        &self,
        channel: ChannelName,
        filter: PayloadFilter,
    ) -> Result<WakeSubscription, ListenError> {
        self.listener
            .subscribe_wake(channel, filter)
            .await
            .map_err(ListenError::Subscribe)
    }

    /// Subscribes to the payloads of `channel`; see
    /// [`Listener::subscribe_payloads`].
    pub async fn subscribe_payloads(
        &self,
        channel: ChannelName,
        capacity: QueueCapacity,
    ) -> Result<PayloadSubscription, ListenError> {
        self.listener
            .subscribe_payloads(channel, capacity)
            .await
            .map_err(ListenError::Subscribe)
    }
}

/// The listener of one broker: a reference to the process listener of its
/// session URL. It holds no connection until the first subscription. When the
/// last broker that uses a process listener drops, the listener stops: every
/// subscription then reads `Stopped`.
pub struct ProcessListener {
    source: ListenerSource,
    started: OnceCell<Arc<StartedListener>>,
}

impl fmt::Debug for ProcessListener {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProcessListener")
            .field("source", &self.source)
            .field("started", &self.started.initialized())
            .finish()
    }
}

impl ProcessListener {
    /// A listener on `session_url` whose connection uses `socket`, for
    /// connections of `purpose`: the purpose of the pools of the broker, so
    /// the events come from the server that its pools reach. Nothing is
    /// parsed or read here.
    pub fn on_session_url(
        session_url: &str,
        socket: SocketSettings,
        purpose: ConnectPurpose,
    ) -> ProcessListener {
        ProcessListener {
            source: ListenerSource::SessionUrl {
                session_url: SessionUrl(session_url.to_owned()),
                socket,
                purpose,
            },
            started: OnceCell::new(),
        }
    }

    /// A listener of its own on `plan`, which a pool loaded already: it reads no
    /// file, and no other broker shares it.
    pub(crate) fn on_loaded_plan(plan: Arc<ConnectPlan>) -> ProcessListener {
        ProcessListener {
            source: ListenerSource::LoadedPlan(plan),
            started: OnceCell::new(),
        }
    }

    /// No listener: every subscription is refused with
    /// [`ListenError::NoSessionUrl`].
    pub fn without_session_url() -> ProcessListener {
        ProcessListener {
            source: ListenerSource::NoSessionUrl,
            started: OnceCell::new(),
        }
    }

    /// The started listener. The first call takes the running process
    /// listener of the session URL, or loads the connection plan (blocking
    /// reads run off the runtime threads) and starts one. The connection
    /// opens at the first subscription.
    pub async fn start(&self) -> Result<&StartedListener, ListenError> {
        match &self.source {
            ListenerSource::NoSessionUrl => Err(ListenError::NoSessionUrl),
            ListenerSource::LoadedPlan(plan) => Ok(self
                .started
                .get_or_init(|| async { Arc::new(StartedListener::start(Arc::clone(plan))) })
                .await),
            ListenerSource::SessionUrl {
                session_url,
                socket,
                purpose,
            } => self
                .started
                .get_or_try_init(|| {
                    process_listener(ListenerKey {
                        session_url: session_url.clone(),
                        socket: *socket,
                        purpose: *purpose,
                    })
                })
                .await
                .map(|started| &**started),
        }
    }

    /// Whether the started listener has its connection now. `None`: it was not
    /// started.
    pub fn link(&self) -> Option<ListenerLink> {
        self.started.get().map(|started| started.link())
    }

    /// Subscribes to wakes of `channel`. Returns once the channel is
    /// LISTENed, or once a reconnect is under way (a gap follows it).
    pub async fn subscribe_wake(
        &self,
        channel: ChannelName,
        filter: PayloadFilter,
    ) -> Result<WakeSubscription, ListenError> {
        self.start().await?.subscribe_wake(channel, filter).await
    }

    /// Subscribes to the payloads of `channel`.
    pub async fn subscribe_payloads(
        &self,
        channel: ChannelName,
        capacity: QueueCapacity,
    ) -> Result<PayloadSubscription, ListenError> {
        self.start()
            .await?
            .subscribe_payloads(channel, capacity)
            .await
    }
}

/// What makes two brokers share one listener: the same session URL text,
/// the same socket settings and the same connect purpose.
#[derive(Clone)]
struct ListenerKey {
    session_url: SessionUrl,
    socket: SocketSettings,
    purpose: ConnectPurpose,
}

impl ListenerKey {
    fn matches(&self, other: &ListenerKey) -> bool {
        self.session_url.0 == other.session_url.0
            && self.socket == other.socket
            && self.purpose == other.purpose
    }
}

/// The process listener of one key. The entry holds no strong reference, so
/// it does not keep its listener alive.
struct RegisteredListener {
    key: ListenerKey,
    listener: Weak<StartedListener>,
}

/// The process listeners. It holds an entry per live listener: each
/// registration first drops the entries whose listener has stopped.
static PROCESS_LISTENERS: Mutex<Vec<RegisteredListener>> = Mutex::new(Vec::new());

/// Locks the process listeners. A poisoned lock means a panic while it was
/// held, which already crashed its thread loudly; every critical section
/// leaves the list whole, so the list is used as it is.
fn lock_process_listeners() -> MutexGuard<'static, Vec<RegisteredListener>> {
    PROCESS_LISTENERS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// The running listener of `key`, when one is registered.
fn find_running(
    registered: &[RegisteredListener],
    key: &ListenerKey,
) -> Option<Arc<StartedListener>> {
    registered
        .iter()
        .filter(|entry| entry.key.matches(key))
        .find_map(|entry| {
            entry
                .listener
                .upgrade()
                .filter(|started| started.listener.is_running())
        })
}

/// The listener of a broker on `key`. A refused plan starts nothing.
///
/// - The runtime of the process can be used: the shared listener of `key`
///   ([`shared_listener`]).
/// - It cannot: a listener of this broker alone. [`Listener::start`] meets
///   the same refusal and runs a task on the caller's runtime that refuses
///   every subscription with it. It is not registered, so no broker on
///   another runtime depends on the caller's runtime.
async fn process_listener(key: ListenerKey) -> Result<Arc<StartedListener>, ListenError> {
    match process_runtime() {
        Ok(_runtime) => shared_listener(key).await,
        Err(_refusal) => {
            let plan = load_plan(key).await.map_err(ListenError::PlanRefused)?;
            Ok(Arc::new(StartedListener::start(Arc::new(plan))))
        }
    }
}

/// The process listener of `key`, shared by every runtime of the process:
/// the running one, or a new one. Call it only when the runtime of the
/// process can be used, so the listener task runs there.
async fn shared_listener(key: ListenerKey) -> Result<Arc<StartedListener>, ListenError> {
    let running = {
        let registered = lock_process_listeners();
        find_running(&registered, &key)
    };
    if let Some(running) = running {
        return Ok(running);
    }
    let plan = load_plan(key.clone())
        .await
        .map_err(ListenError::PlanRefused)?;
    Ok(register(key, plan))
}

/// Starts and registers the listener of `plan`. When another broker of the
/// process registered a running listener on the same key while this plan
/// loaded, that listener is returned and `plan` is dropped unused.
fn register(key: ListenerKey, plan: ConnectPlan) -> Arc<StartedListener> {
    let mut registered = lock_process_listeners();
    registered.retain(|entry| entry.listener.strong_count() > 0);
    if let Some(running) = find_running(&registered, &key) {
        return running;
    }
    let started = Arc::new(StartedListener::start(Arc::new(plan)));
    registered.push(RegisteredListener {
        key,
        listener: Arc::downgrade(&started),
    });
    started
}

/// Runs [`read_plan`] on the blocking pool. A panic in it is resumed here.
#[compiled_once]
async fn load_plan(key: ListenerKey) -> Result<ConnectPlan, ListenerPlanError> {
    match tokio::task::spawn_blocking(move || read_plan(&key)).await {
        Ok(loaded) => loaded,
        Err(join_error) => match join_error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_cancelled) => Err(ListenerPlanError::LoadCancelled),
        },
    }
}

/// Reads the connection environment, parses the session URL and loads its
/// plan with the key's socket settings. Blocking: reads the TLS files the URL
/// names, `~/.pgpass` when no other password is given, and the process user
/// name when the URL names no user.
fn read_plan(key: &ListenerKey) -> Result<ConnectPlan, ListenerPlanError> {
    let environment = ConnectionEnvironment::capture().map_err(ListenerPlanError::Environment)?;
    let settings = parse_connection_url(&key.session_url.0, &environment)
        .map_err(ListenerPlanError::of_url)?;
    ConnectPlan::load(&settings, &environment, &key.socket, key.purpose)
        .map_err(ListenerPlanError::Plan)
}

/// The statement name of the NOTIFY of the probe.
pub(crate) const SESSION_CHECK_NOTIFY: &str = "process_listener_session_check_notify";

/// Sends the NOTIFY of the probe on `main_pool` as an unnamed statement: a main
/// URL that goes through a transaction pooler by mistake gives a server
/// connection that other processes share, and a prepared name can exist there
/// already (SQLSTATE 42P05).
///
/// The checkout has the time to dial each host of the URL
/// ([`CorePool::first_checkout`]). `timeout`, of at least 1 s, bounds the statement
/// after it.
///
/// Errors: [`StatementFailure`] of the checkout or of the statement.
async fn notify_unnamed(
    main_pool: &CorePool,
    channel_name: &str,
    token: &str,
    timeout: Duration,
) -> Result<(), StatementFailure> {
    let mut connection = main_pool
        .first_checkout(CheckoutClass::Batch)
        .await
        .map_err(|cause| StatementFailure::NotSent {
            statement: SESSION_CHECK_NOTIFY,
            cause: NotSentCause::Checkout(cause),
        })?;
    let deadline = WorkDeadline::caller_work(timeout.max(Duration::from_secs(1)));
    let _notified = read_unnamed_on(
        &mut connection,
        StatementLog::Off,
        SESSION_CHECK_NOTIFY,
        "SELECT pg_notify($1, $2)",
        &[ParameterType::Text, ParameterType::Text],
        &[&channel_name, &token],
        deadline,
    )
    .await?;
    Ok(())
}

/// Verifies that `listener` maintains persistent session state (`LISTEN`) on
/// the same PostgreSQL database reached by `main_pool` by subscribing to a
/// unique check channel on `listener`, emitting `pg_notify` through
/// `main_pool`, and waiting up to `timeout` for delivery. The subscription is
/// dropped at the end; nothing is written.
///
/// A transaction-mode pooler that drops session `LISTEN` registrations fails
/// deterministically with [`ListenProbeFailure::NotDelivered`]
/// (non-retryable). A worker runs it at its start for the LISTEN of each
/// separate app database whose relay listens.
///
/// Errors: [`ListenProbeFailure`].
#[compiled_once]
pub async fn probe_session_listen_capability(
    main_pool: &CorePool,
    listener: &ProcessListener,
    timeout: Duration,
) -> Result<(), ListenProbeFailure> {
    let started = listener
        .start()
        .await
        .map_err(ListenProbeFailure::Subscribe)?;
    let token = Uuid::new_v4().simple().to_string();
    let channel_name = format!("{SESSION_CHECK_CHANNEL_PREFIX}{token}");
    let channel = fixed_channel(&channel_name);
    let sub = started
        .subscribe_wake(channel, PayloadFilter::Payload(token.clone()))
        .await
        .map_err(ListenProbeFailure::Subscribe)?;

    notify_unnamed(main_pool, &channel_name, &token, timeout)
        .await
        .map_err(ListenProbeFailure::Notify)?;

    match tokio::time::timeout(timeout, sub.recv()).await {
        Ok(WakeEvent::Notified) => Ok(()),
        Ok(WakeEvent::Gap) => Err(ListenProbeFailure::Interrupted(
            CheckInterruption::Reconnected,
        )),
        Ok(WakeEvent::Stopped) => Err(ListenProbeFailure::Interrupted(CheckInterruption::Stopped)),
        Err(_elapsed) => Err(ListenProbeFailure::NotDelivered {
            session_url: started.masked_url().clone(),
            waited: timeout,
        }),
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ProcessListener {
    /// Closes the process listener of this listener's key, as its owner
    /// does: every subscription on it reads `Stopped`.
    pub async fn close_shared_for_test(&self) {
        let started = self.start().await.expect("the plan loads");
        let closed = started.listener.close().await;
        assert!(
            matches!(closed, perennial_core_db::db::ListenerClose::Closed),
            "{closed:?}"
        );
    }

    /// Whether the listener has been started: its plan loaded, and the
    /// process listener of its session URL taken.
    pub(crate) fn is_started(&self) -> bool {
        self.started.initialized()
    }

    /// The shared listener itself, so a test can hold a weak reference.
    async fn started_for_test(&self) -> &Arc<StartedListener> {
        let _started = self.start().await.expect("the plan loads");
        self.started
            .get()
            .expect("start fills the cell when it succeeds")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::sql;
    use perennial_core_db::db::ListenerStartFailure;
    use perennial_core_model::core::config::socket::{Keepalives, DEFAULT_SOCKET_SETTINGS};

    fn any_channel() -> ChannelName {
        fixed_channel("perennial_listener_unit")
    }

    #[tokio::test]
    async fn a_listener_without_a_session_url_refuses_every_subscription() {
        let listener = ProcessListener::without_session_url();

        let Err(refused) = listener
            .subscribe_wake(any_channel(), PayloadFilter::AnyPayload)
            .await
        else {
            panic!("a listener without a session URL must refuse a wake subscription");
        };
        assert!(matches!(refused, ListenError::NoSessionUrl));
        assert!(!refused.is_retryable());

        let Err(refused) = listener
            .subscribe_payloads(any_channel(), default_payload_capacity())
            .await
        else {
            panic!("a listener without a session URL must refuse a payload subscription");
        };
        assert!(matches!(refused, ListenError::NoSessionUrl));
    }

    /// A set libpq variable and a refused text of the URL are two causes of a
    /// refused plan, and only the first names what the environment holds.
    #[test]
    fn a_set_libpq_variable_is_a_plan_error_apart_from_the_text_of_the_url() {
        let variable =
            ListenerPlanError::of_url(UrlError::EnvironmentNotSupported { name: "PGSERVICE" });
        assert!(
            matches!(variable, ListenerPlanError::LibpqVariable(_)),
            "{variable}"
        );
        assert!(variable.to_string().contains("PGSERVICE"), "{variable}");
        let text = ListenerPlanError::of_url(UrlError::NotAUrl);
        assert!(matches!(text, ListenerPlanError::Url(_)), "{text}");
    }

    /// A URL that the core's parser refuses fails the subscription, is not
    /// retryable, and leaves the listener unstarted.
    #[tokio::test]
    async fn a_refused_session_url_is_a_permanent_refusal() {
        let listener = ProcessListener::on_session_url(
            "mysql://perennial@127.0.0.1:1/perennial",
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );

        let Err(refused) = listener
            .subscribe_wake(any_channel(), PayloadFilter::AnyPayload)
            .await
        else {
            panic!("a refused URL must fail the subscription");
        };

        assert!(matches!(refused, ListenError::PlanRefused(_)), "{refused}");
        assert!(!refused.is_retryable());
        assert!(!listener.started.initialized());
    }

    /// A URL whose plan loads with no file and no environment password.
    const PLAN_ONLY_URL: &str = "postgresql://perennial:pw@127.0.0.1:1/perennial";

    /// Two brokers on the same session URL in one runtime share one listener;
    /// another URL gets its own. Starting connects to nothing.
    #[tokio::test]
    async fn brokers_on_one_session_url_share_one_listener() {
        let first = ProcessListener::on_session_url(
            PLAN_ONLY_URL,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let second = ProcessListener::on_session_url(
            PLAN_ONLY_URL,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let other = ProcessListener::on_session_url(
            &format!("{PLAN_ONLY_URL}?application_name=other"),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );

        let first_started = first.start().await.expect("the plan loads");
        let second_started = second.start().await.expect("the plan loads");
        let other_started = other.start().await.expect("the plan loads");

        assert!(std::ptr::eq(first_started, second_started));
        assert!(!std::ptr::eq(first_started, other_started));
    }

    /// A runtime of a caller, as a test, a second `#[tokio::main]` or a
    /// blocking call has.
    fn caller_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a caller runtime starts")
    }

    /// #1495: brokers on one session URL share one listener from every
    /// runtime of the process. The listener runs on the runtime of the
    /// process, so it keeps running after the runtime of its first broker
    /// ends. Starting connects to nothing.
    #[test]
    fn every_runtime_of_the_process_shares_one_listener() {
        let url = format!("{PLAN_ONLY_URL}?application_name=two_runtimes");
        let in_first =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let in_second =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let first = caller_runtime();
        let first_started = first.block_on(in_first.start()).expect("the plan loads");
        drop(first);

        let second = caller_runtime();
        let second_started = second.block_on(in_second.start()).expect("the plan loads");

        assert!(std::ptr::eq(first_started, second_started));
        assert!(second_started.listener.is_running());
    }

    /// #1495: two runtimes of one process subscribe on one session URL, and
    /// the database sees one listener connection.
    #[test]
    fn two_runtimes_listen_on_one_connection() {
        let first = caller_runtime();
        let second = caller_runtime();
        let application_name = format!("process_listener_{}", uuid::Uuid::new_v4().simple());
        let (database, pool, url) = first.block_on(async {
            let database = crate::test_support::TestDatabase::create_empty().await;
            let url = database.url().to_owned();
            let pool = sql::TestPool::connect(&url)
                .await
                .expect("connect the empty test database");
            (database, pool, url)
        });
        let separator = match url.contains('?') {
            true => '&',
            false => '?',
        };
        let session_url = format!("{url}{separator}application_name={application_name}");
        let in_first = ProcessListener::on_session_url(
            &session_url,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let in_second = ProcessListener::on_session_url(
            &session_url,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let channel = fixed_channel("perennial_listener_two_runtimes");

        let from_first = first
            .block_on(in_first.subscribe_wake(channel.clone(), PayloadFilter::AnyPayload))
            .expect("the first runtime subscribes");
        let from_second = second
            .block_on(in_second.subscribe_wake(channel, PayloadFilter::AnyPayload))
            .expect("the second runtime subscribes");
        let connections: i64 = first
            .block_on(
                sql::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                )
                .bind(&application_name)
                .fetch_one(&pool),
            )
            .expect("count the listener connections");

        assert_eq!(connections, 1);
        drop((from_first, from_second, in_first, in_second));
        first.block_on(async {
            pool.close().await;
            database.drop().await;
        });
    }

    // Deferred to task-path phase: `the_listener_of_a_broker_takes_the_socket_settings_of_its_config`.

    /// Other socket settings on the same URL get their own listener: one
    /// connection cannot carry two sets of socket settings.
    #[tokio::test]
    async fn other_socket_settings_get_their_own_listener() {
        let url = format!("{PLAN_ONLY_URL}?application_name=socket_settings");
        let default =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let no_keepalives = ProcessListener::on_session_url(
            &url,
            SocketSettings {
                keepalives: Keepalives::Off,
                ..DEFAULT_SOCKET_SETTINGS
            },
            ConnectPurpose::Writes,
        );

        let default_started = default.start().await.expect("the plan loads");
        let no_keepalives_started = no_keepalives.start().await.expect("the plan loads");

        assert!(!std::ptr::eq(default_started, no_keepalives_started));
    }

    /// The other connect purpose on the same URL gets its own listener: the
    /// listener of a monitoring command reaches the server of its pools.
    #[tokio::test]
    async fn another_connect_purpose_gets_its_own_listener() {
        let url = format!("{PLAN_ONLY_URL}?application_name=connect_purpose");
        let writes =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let reads = ProcessListener::on_session_url(
            &url,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::MonitoringReads,
        );

        let writes_started = writes.start().await.expect("the plan loads");
        let reads_started = reads.start().await.expect("the plan loads");

        assert!(!std::ptr::eq(writes_started, reads_started));
    }

    /// The listener stops when the last broker that uses it drops; the
    /// process keeps no reference to it.
    #[tokio::test]
    async fn the_last_broker_drop_stops_the_shared_listener() {
        let url = format!("{PLAN_ONLY_URL}?application_name=last_drop");
        let first =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let second =
            ProcessListener::on_session_url(&url, DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes);
        let shared = Arc::downgrade(first.started_for_test().await);
        assert!(second.start().await.is_ok(), "the plan loads");

        drop(first);
        assert!(
            shared.upgrade().is_some(),
            "the second broker still uses it"
        );
        drop(second);

        assert!(shared.upgrade().is_none());
    }

    #[test]
    fn debug_output_does_not_show_the_session_url() {
        let listener = ProcessListener::on_session_url(
            "postgresql://perennial:secret@db/perennial",
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );

        let shown = format!("{listener:?}");

        assert!(!shown.contains("secret"), "{shown}");
    }

    #[test]
    fn subscribe_refusals_keep_the_listener_s_transience() {
        let transient = ListenError::Subscribe(SubscribeError::SubscriptionLimit { limit: 1 });
        let permanent = ListenError::Subscribe(SubscribeError::ListenerStopped);

        assert!(transient.is_retryable());
        assert!(!permanent.is_retryable());
    }

    #[test]
    fn the_fixed_channels_fit_the_channel_limit() {
        for name in [
            TASK_DONE_CHANNEL,
            RUN_DONE_CHANNEL,
            RUN_CHANGE_CHANNEL,
            RUN_REPLY_CHANNEL,
        ] {
            assert_eq!(fixed_channel(name).as_str(), name);
        }
        let generated = format!(
            "{SESSION_CHECK_CHANNEL_PREFIX}{}",
            uuid::Uuid::new_v4().simple()
        );
        assert_eq!(fixed_channel(&generated).as_str(), generated);
    }

    /// A URL that drops notifications is refused for good, with the masked
    /// URL and the fix; a check that the listener cut short is tried again.
    #[test]
    fn session_check_failures_follow_python_s_retry_rule() {
        let settings = perennial_core_db::db::parse_connection_url(
            "postgresql://perennial:secret@pgbouncer:6432/perennial",
            &ConnectionEnvironment::isolated(),
        )
        .expect("a valid URL");
        let not_capable = SessionCheckFailure::NotCapable {
            session_url: settings.masked_url().clone(),
            waited: SESSION_CAPABILITY_TIMEOUT,
        };

        assert!(!not_capable.is_retryable());
        let message = not_capable.to_string();
        assert!(!message.contains("secret"), "{message}");
        assert!(
            message.ends_with("give a direct or session-pooled URL of the same database"),
            "{message}"
        );
        for interruption in [CheckInterruption::Reconnected, CheckInterruption::Stopped] {
            assert!(SessionCheckFailure::Interrupted(interruption).is_retryable());
        }
        let unreachable = |statement: &'static str| StatementFailure::NotSent {
            statement,
            cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
        };
        let statement_pooled = |statement: &'static str| StatementFailure::NotSent {
            statement,
            cause: perennial_core_db::db::NotSentCause::Checkout(
                perennial_core_db::db::CheckoutFailure::StatementPooledUrl {
                    masked_url: settings.masked_url().clone(),
                },
            ),
        };
        assert!(SessionCheckFailure::SessionPool(unreachable("session_check")).is_retryable());
        assert!(
            !SessionCheckFailure::SessionPool(statement_pooled("session_check")).is_retryable()
        );
        assert!(SessionCheckFailure::Notify(unreachable("session_check_notify")).is_retryable());
        assert!(
            !SessionCheckFailure::Notify(statement_pooled("session_check_notify")).is_retryable()
        );
        assert!(
            !SessionCheckFailure::PoolSettings(PoolSettingsError::Environment(
                EnvironmentError::NotUnicode { name: "PGPASSWORD" },
            ))
            .is_retryable()
        );
        assert!(!SessionCheckFailure::Subscribe(ListenError::NoSessionUrl).is_retryable());
    }
    /// A session URL whose server refuses every connection (port 1), of
    /// these tests only, so no other test shares its process listener.
    const REFUSED_URL: &str =
        "postgresql://perennial:pw@127.0.0.1:1/perennial?application_name=refused_connect_unit";

    /// The refusal of a subscription whose listener could not start: it may
    /// clear, and its cause is the failure that `is_cause` accepts.
    fn assert_start_refused(refused: &ListenError, is_cause: fn(&ListenerStartFailure) -> bool) {
        assert!(refused.is_retryable(), "{refused}");
        let ListenError::Subscribe(SubscribeError::StartFailed { cause }) = refused else {
            panic!("expected the failed start of the listener, got {refused}");
        };
        assert!(is_cause(cause), "{cause}");
    }

    fn a_failed_connect(failure: &ListenerStartFailure) -> bool {
        matches!(failure, ListenerStartFailure::Connect(_))
    }

    fn a_failed_listen(failure: &ListenerStartFailure) -> bool {
        matches!(
            failure,
            ListenerStartFailure::Listen(_) | ListenerStartFailure::ListenTimedOut { .. }
        )
    }

    /// A listener whose server refuses the connection refuses its first
    /// subscriptions, of a wake and of the payloads of two channels, with the
    /// failed connect kept as the cause; the refusal may clear. The refusal
    /// is the start of the one listener of every channel, so it names no
    /// channel.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listener_that_cannot_connect_refuses_its_first_subscriptions_with_the_cause() {
        let listener = ProcessListener::on_session_url(
            REFUSED_URL,
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );

        let Err(refused) = listener
            .subscribe_wake(any_channel(), PayloadFilter::AnyPayload)
            .await
        else {
            panic!("a listener that cannot connect must refuse the wake subscription");
        };
        assert_start_refused(&refused, a_failed_connect);
        for channel in ["perennial_listener_unit_a", "perennial_listener_unit_b"] {
            let Err(refused) = listener
                .subscribe_payloads(fixed_channel(channel), default_payload_capacity())
                .await
            else {
                panic!("a listener that cannot connect must refuse the payloads of {channel}");
            };
            assert_start_refused(&refused, a_failed_connect);
        }
    }

    // Deferred to task-path phase: proxy and broker integration tests
    // (`a_listener_whose_listen_fails_refuses_its_first_subscription_with_the_cause`,
    // `a_subscription_registered_during_a_turn_receives_the_notify_sent_after_its_subscribe`,
    // `a_subscription_registered_during_a_turn_confirms_after_the_next_turns_listen`,
    // `the_schema_install_does_not_start_the_listener`).

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A TCP proxy between a listener and PostgreSQL that acts on the
    /// statements the listener sends. It can refuse a statement with an
    /// error of the server's form, and it can hold the reply to a statement
    /// until the test releases it, so a test decides what happens while a
    /// turn of the listener waits for the server.
    struct StatementProxy {
        address: std::net::SocketAddr,
        rules: std::sync::Arc<ProxyRules>,
        stop: tokio_util::sync::CancellationToken,
    }

    /// What the proxy does with the statements of its connections.
    struct ProxyRules {
        /// A statement that contains this text is answered with an error and
        /// not sent to the server.
        refuse: Mutex<Option<&'static str>>,
        /// A statement that contains this text is sent to the server, and its
        /// reply is held while `held` is true.
        hold_reply_to: Mutex<Option<&'static str>>,
        held: tokio::sync::watch::Sender<bool>,
    }

    /// The error that a server sends for a refused statement, then ready for
    /// a new query.
    fn refusal_frames(message: &str) -> Vec<u8> {
        let mut fields = Vec::new();
        for (code, text) in [
            (b'S', "ERROR"),
            (b'V', "ERROR"),
            (b'C', "55000"),
            (b'M', message),
        ] {
            fields.push(code);
            fields.extend_from_slice(text.as_bytes());
            fields.push(0);
        }
        fields.push(0);
        let mut frames = vec![b'E'];
        frames.extend_from_slice(
            &u32::try_from(fields.len() + 4)
                .expect("short")
                .to_be_bytes(),
        );
        frames.extend_from_slice(&fields);
        frames.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        frames
    }

    impl StatementProxy {
        async fn start(database_url: &str) -> StatementProxy {
            use tokio::net::TcpListener;
            let (_scheme_and_user, rest) = database_url.split_once('@').expect("a URL with a user");
            let upstream = rest
                .split(['/', '?'])
                .next()
                .expect("an authority")
                .to_owned();
            let socket = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind the proxy");
            let address = socket.local_addr().expect("the proxy address");
            let (held, _initial) = tokio::sync::watch::channel(false);
            let rules = std::sync::Arc::new(ProxyRules {
                refuse: Mutex::new(None),
                hold_reply_to: Mutex::new(None),
                held,
            });
            let stop = tokio_util::sync::CancellationToken::new();
            let accepting = (std::sync::Arc::clone(&rules), stop.clone());
            let _task = tokio::spawn(async move {
                let (rules, stop) = accepting;
                loop {
                    let accepted = tokio::select! {
                        () = stop.cancelled() => return,
                        accepted = socket.accept() => accepted,
                    };
                    let Ok((client, _peer)) = accepted else {
                        return;
                    };
                    let rules = std::sync::Arc::clone(&rules);
                    let stop = stop.clone();
                    let upstream = upstream.clone();
                    let _connection = tokio::spawn(async move {
                        let Ok(server) = tokio::net::TcpStream::connect(upstream).await else {
                            return;
                        };
                        relay(client, server, rules, stop).await;
                    });
                }
            });
            StatementProxy {
                address,
                rules,
                stop,
            }
        }

        /// `database_url` with the address of the proxy in place of its host.
        fn url_for(&self, database_url: &str) -> String {
            crate::test_support::proxied_url(database_url, self.address)
        }

        fn refuse_statements_containing(&self, text: &'static str) {
            *lock(&self.rules.refuse) = Some(text);
        }

        fn hold_the_reply_to(&self, text: &'static str) {
            *lock(&self.rules.hold_reply_to) = Some(text);
        }

        /// Whether a reply is held now.
        fn is_holding(&self) -> bool {
            *self.rules.held.borrow()
        }

        fn release(&self) {
            *lock(&self.rules.hold_reply_to) = None;
            self.rules.held.send_replace(false);
        }
    }

    impl Drop for StatementProxy {
        fn drop(&mut self) {
            self.stop.cancel();
        }
    }

    async fn relay(
        client: tokio::net::TcpStream,
        server: tokio::net::TcpStream,
        rules: std::sync::Arc<ProxyRules>,
        stop: tokio_util::sync::CancellationToken,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut from_client, to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.into_split();
        let to_client = std::sync::Arc::new(tokio::sync::Mutex::new(to_client));
        let replies = {
            let to_client = std::sync::Arc::clone(&to_client);
            let mut held = rules.held.subscribe();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 8192];
                loop {
                    let read = tokio::select! {
                        () = stop.cancelled() => return,
                        read = from_server.read(&mut buffer) => read,
                    };
                    let Ok(count) = read else { return };
                    if count == 0 {
                        return;
                    }
                    if held.wait_for(|held| !*held).await.is_err() {
                        return;
                    }
                    if to_client
                        .lock()
                        .await
                        .write_all(&buffer[..count])
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            })
        };
        let mut buffer = [0_u8; 8192];
        loop {
            let read = tokio::select! {
                () = stop.cancelled() => break,
                read = from_client.read(&mut buffer) => read,
            };
            let Ok(count) = read else { break };
            if count == 0 {
                break;
            }
            let statement = &buffer[..count];
            let contains = |text: Option<&'static str>| {
                text.is_some_and(|text| statement.windows(text.len()).any(|w| w == text.as_bytes()))
            };
            if contains(*lock(&rules.refuse)) {
                let frames = refusal_frames("injected refusal of the statement");
                if to_client.lock().await.write_all(&frames).await.is_err() {
                    break;
                }
                continue;
            }
            if contains(*lock(&rules.hold_reply_to)) {
                rules.held.send_replace(true);
            }
            if to_server.write_all(statement).await.is_err() {
                break;
            }
        }
        replies.abort();
    }

    /// A listener whose server refuses its `LISTEN` refuses the first
    /// subscription with that refusal as its cause; the refusal may clear.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listener_whose_listen_fails_refuses_its_first_subscription_with_the_cause() {
        let database = crate::test_support::TestDatabase::create_empty().await;
        let proxy = StatementProxy::start(database.url()).await;
        proxy.refuse_statements_containing("LISTEN");
        let listener = ProcessListener::on_session_url(
            &proxy.url_for(database.url()),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );

        let Err(refused) = listener
            .subscribe_wake(any_channel(), PayloadFilter::AnyPayload)
            .await
        else {
            panic!("a listener whose LISTEN fails must refuse the subscription");
        };

        assert_start_refused(&refused, a_failed_listen);
        let ListenError::Subscribe(SubscribeError::StartFailed { cause }) = &refused else {
            panic!("expected the failed start of the listener, got {refused}");
        };
        assert!(cause.to_string().contains("injected refusal"), "{cause}");
        drop(listener);
        drop(proxy);
        database.drop().await;
    }

    /// The channel of a subscription that registers while the listener waits
    /// for an `UNLISTEN` of another channel. The first subscription is
    /// dropped, its `UNLISTEN` reaches the server and the reply is held;
    /// the subscription of `channel` registers during that turn.
    async fn subscribe_during_an_unlisten_turn(
        database: &crate::test_support::TestDatabase,
        channel: &'static str,
    ) -> (ProcessListener, WakeSubscription, StatementProxy) {
        let proxy = StatementProxy::start(database.url()).await;
        let listener = ProcessListener::on_session_url(
            &proxy.url_for(database.url()),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let first = listener
            .subscribe_wake(
                fixed_channel("perennial_listener_unit_first"),
                PayloadFilter::AnyPayload,
            )
            .await
            .expect("the first subscription confirms");
        proxy.hold_the_reply_to("UNLISTEN");
        drop(first);
        for _ in 0..200 {
            if proxy.is_holding() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(proxy.is_holding(), "the UNLISTEN turn waits for its reply");

        let mut second =
            Box::pin(listener.subscribe_wake(fixed_channel(channel), PayloadFilter::AnyPayload));
        assert!(
            futures::poll!(&mut second).is_pending(),
            "the turn that waits for the UNLISTEN cannot confirm a later subscription"
        );
        proxy.release();
        let confirmed = tokio::time::timeout(Duration::from_secs(10), second)
            .await
            .expect("the next turn LISTENs the channel and confirms it")
            .expect("the subscription confirms");
        (listener, confirmed, proxy)
    }

    /// A subscription registered during a turn that waits for an `UNLISTEN`
    /// is confirmed by the next turn, after that turn's `LISTEN`: not by
    /// the turn it registered in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscription_registered_during_a_turn_confirms_after_the_next_turns_listen() {
        let database = crate::test_support::TestDatabase::create_empty().await;

        let (listener, confirmed, proxy) =
            subscribe_during_an_unlisten_turn(&database, "perennial_listener_unit_second").await;

        let backend_listens: bool = database
            .client()
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() AND query = 'LISTEN \"perennial_listener_unit_second\"')",
                &[],
            )
            .await
            .expect("read the backends")
            .get(0);
        assert!(
            backend_listens,
            "the confirmation came after the LISTEN of its channel"
        );
        drop(confirmed);
        drop(listener);
        drop(proxy);
        database.drop().await;
    }

    /// A subscription registered during such a turn receives the NOTIFY sent
    /// after its subscribe returned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscription_registered_during_a_turn_receives_the_notify_sent_after_its_subscribe()
    {
        let database = crate::test_support::TestDatabase::create_empty().await;
        let (listener, confirmed, proxy) =
            subscribe_during_an_unlisten_turn(&database, "perennial_listener_unit_second").await;

        database
            .client()
            .batch_execute("NOTIFY perennial_listener_unit_second, 'after the subscribe'")
            .await
            .expect("notify");

        let woke = tokio::time::timeout(Duration::from_secs(10), confirmed.recv())
            .await
            .expect("the notice reaches the subscription");
        assert_eq!(woke, WakeEvent::Notified);
        drop(listener);
        drop(proxy);
        database.drop().await;
    }
}
