//! What a dispatched operation runs on: the connection of a client, or the
//! wake-up pool of a child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;

use crate::broker::connect::ProcessConnection;
use crate::broker::core_rows::StatementLog;
use crate::broker::installation::{
    read_installation_on, recheck_answer, InstallationId, InstallationQueryFailure,
    InstallationRecheck, RecordedInstallation, READ_INSTALLATION,
};
use crate::broker::migrations::expected_schema_version;
use crate::broker::ops::health_facts::FeedSequencerWatch;
use crate::broker::owed_notices::{NoticePump, WatchStart};
use crate::broker::pools::{CloseWaitsFor, OpenPools, PoolSettingsError};
use crate::broker::process_listener::ProcessListener;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::value_codec::ValueCodec;
use crate::feed::reader::FeedPositionSaves;
use crate::operations::LostReplyRepair;
use crate::refusal::NameKind;

mod cut_outputs;
mod schema_watch;
use cut_outputs::CutOutputs;
pub(crate) use schema_watch::SchemaCheckRefused;
use schema_watch::SchemaWatch;
pub(crate) use schema_watch::SCHEMA_CHECK_INTERVAL;

/// The id that the registry gave to a registered name. A registry row is never
/// deleted, so an id never goes stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RegistryId(i64);

impl RegistryId {
    /// The id `id` of a registry row.
    pub const fn new(id: i64) -> Self {
        Self(id)
    }

    /// The id as a number.
    pub const fn get(self) -> i64 {
        self.0
    }
}

/// What the cache did with a name that an operation gave it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remembered {
    /// The name is in the cache now.
    Stored,
    /// The cache holds as many names as the definitions have: the name is not
    /// one of them, so it is not stored.
    NotStoredAtCapacity { capacity: usize },
}

/// The registered names of a client and their registry ids. A miss reads the
/// registry. The cache holds at most as many names as the definitions of the
/// client hold: a name that the definitions do not hold is not cached.
pub struct RegisteredNameCache {
    capacity: usize,
    ids: Mutex<HashMap<(NameKind, String), RegistryId>>,
}

impl RegisteredNameCache {
    /// An empty cache for `capacity` names, the count of names in the
    /// definitions of the client.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            ids: Mutex::new(HashMap::new()),
        }
    }

    /// The id of the name `name` of `kind`, when the cache holds it.
    pub fn lookup(&self, kind: NameKind, name: &str) -> Option<RegistryId> {
        let ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        ids.get(&(kind, name.to_owned())).copied()
    }

    /// Keeps `id` as the id of the name `name` of `kind`, unless the cache is
    /// full of other names.
    pub fn remember(&self, kind: NameKind, name: &str, id: RegistryId) -> Remembered {
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (kind, name.to_owned());
        match ids.contains_key(&key) || ids.len() < self.capacity {
            true => {
                ids.insert(key, id);
                Remembered::Stored
            }
            false => Remembered::NotStoredAtCapacity {
                capacity: self.capacity,
            },
        }
    }

    /// How many names the cache holds.
    pub fn len(&self) -> usize {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Whether the cache holds no name.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What a connected client or a wake-up child holds.
pub(crate) enum ConnectedScope {
    /// A client's own connection: pools, notice pump, listener, installation
    /// id, statement log.
    Client(Box<ProcessConnection>),
    /// The wake-up pool of a child (an inline step's `attempt.app`). No
    /// listener: only no-wait operations run here.
    WakeUpChild {
        pools: Arc<OpenPools>,
        log: StatementLog,
    },
    /// The pools of the worker parent: the attempt calls that the children
    /// relay run here. No listener: only no-wait operations run here.
    WorkerParent {
        pools: Arc<OpenPools>,
        log: StatementLog,
    },
    /// No horsies connection: an outbox call before any connect touches only
    /// the app database through the caller's transaction. Holds the app codec.
    Detached,
}

/// The installation id that this process read from its own database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KnownInstallation {
    /// The connect of the client read it, or a later read after a reset.
    Read(InstallationId),
    /// The scope is not one of a client, and no call needed the id yet.
    NotRead,
}

/// The horsies database that a caller's transaction is on, for a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallerInstallation {
    /// The installation of the client.
    Own,
    /// Another installation, or a database that records none.
    Other,
}

/// The listener that a waiting operation subscribes on.
pub(crate) enum ListenerAccess<'a> {
    /// The process listener of a client.
    Listener(&'a ProcessListener),
    /// The scope has no listener: no operation that waits runs here.
    NoListener,
}

/// What a dispatched operation runs on. Public and opaque: it appears in the
/// sealed `CoreOperation::apply`; no field is public.
pub struct Connected {
    scope: ConnectedScope,
    installation: Mutex<KnownInstallation>,
    codec: Arc<dyn ValueCodec>,
    feed_saves: FeedPositionSaves,
    names: RegisteredNameCache,
    calls: CancellationToken,
    sequencer_watch: Arc<FeedSequencerWatch>,
    schema_watch: SchemaWatch,
    cut_outputs: CutOutputs,
}

impl Connected {
    /// A connected scope with the app codec `codec` and a name cache for
    /// `name_capacity` names.
    pub(crate) fn new(
        scope: ConnectedScope,
        codec: Arc<dyn ValueCodec>,
        name_capacity: usize,
    ) -> Connected {
        let installation = match &scope {
            ConnectedScope::Client(connection) => {
                KnownInstallation::Read(connection.installation())
            }
            ConnectedScope::WakeUpChild { .. }
            | ConnectedScope::WorkerParent { .. }
            | ConnectedScope::Detached => KnownInstallation::NotRead,
        };
        Connected {
            scope,
            installation: Mutex::new(installation),
            codec,
            feed_saves: FeedPositionSaves::of_design(),
            names: RegisteredNameCache::with_capacity(name_capacity),
            calls: CancellationToken::new(),
            sequencer_watch: Arc::new(FeedSequencerWatch::new()),
            schema_watch: SchemaWatch::admitted_at(
                expected_schema_version(),
                std::time::Instant::now(),
            ),
            cut_outputs: CutOutputs::default(),
        }
    }

    /// The attempts whose live output was cut.
    pub(crate) fn cut_outputs(&self) -> &CutOutputs {
        &self.cut_outputs
    }

    /// Moves the last read of the schema chain `by` into the past (a test of
    /// the interval needs no wait).
    #[cfg(test)]
    pub(crate) fn age_schema_check(&self, by: std::time::Duration) {
        self.schema_watch.aged_by(by);
    }

    /// Checks that the schema chain of the database still admits this build
    /// ([`schema_watch`]): at most one read per [`SCHEMA_CHECK_INTERVAL`], on
    /// a connection of the client's own pool, never in a caller's
    /// transaction. Only a client scope is checked; the pools of a worker
    /// are checked by its beats.
    ///
    /// Errors: the stop of a definitive read that shows a minimum above this
    /// build, latched for every later call; or a due read that waited the whole
    /// `acquire_timeout` and got no connection. Closed pools and other failed
    /// reads are not errors here: the call meets them on its own statements.
    pub(crate) async fn check_schema(&self) -> Result<(), SchemaCheckRefused> {
        match &self.scope {
            ConnectedScope::Client(connection) => match connection.core().pools() {
                Ok(open) => {
                    self.schema_watch
                        .check(
                            open.main(),
                            connection.statement_log(),
                            std::time::Instant::now(),
                        )
                        .await
                }
                Err(_pools_closed) => Ok(()),
            },
            ConnectedScope::WakeUpChild { .. }
            | ConnectedScope::WorkerParent { .. }
            | ConnectedScope::Detached => Ok(()),
        }
    }

    /// Tells whether `found`, the installation of the database that a caller's
    /// transaction is on, is the installation of this client.
    ///
    /// The id that the connect read answers with no statement. For another id
    /// the client reads the stored id of its own database again, on its own
    /// pool: an operator can reset the id of a restored copy while the client
    /// is connected. The client then keeps the new id.
    ///
    /// Errors: [`InstallationQueryFailure`] of that read.
    pub(crate) async fn caller_installation(
        &self,
        found: RecordedInstallation,
    ) -> Result<CallerInstallation, InstallationQueryFailure> {
        let found = match found {
            RecordedInstallation::Recorded(found) => found,
            RecordedInstallation::NotRecorded | RecordedInstallation::NoInstallationTable => {
                return Ok(CallerInstallation::Other)
            }
        };
        if self.known_installation() == KnownInstallation::Read(found) {
            return Ok(CallerInstallation::Own);
        }
        let open = self
            .open_pools()
            .map_err(InstallationQueryFailure::PoolsNotReopened)?;
        self.statement_log().log(&READ_INSTALLATION);
        let stored = read_installation_on(open.main()).await?;
        match recheck_answer(found, stored) {
            InstallationRecheck::Reset { current } => {
                *self
                    .installation
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = KnownInstallation::Read(current);
                Ok(CallerInstallation::Own)
            }
            InstallationRecheck::Differs => Ok(CallerInstallation::Other),
        }
    }

    fn known_installation(&self) -> KnownInstallation {
        *self
            .installation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The memory of the oldest pending group of the feed sequencer, which
    /// the health report reads. It belongs to this connection: a later health
    /// read of the same client sees the group that an earlier one saw.
    pub(crate) fn sequencer_watch(&self) -> &Arc<FeedSequencerWatch> {
        &self.sequencer_watch
    }

    /// The pools that operations run on.
    ///
    /// Errors: [`PoolSettingsError`] when closed pools cannot open again.
    pub(crate) fn open_pools(&self) -> Result<Arc<OpenPools>, PoolSettingsError> {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.core().pools(),
            ConnectedScope::WakeUpChild { pools, .. }
            | ConnectedScope::WorkerParent { pools, .. } => Ok(Arc::clone(pools)),
            ConnectedScope::Detached => unreachable!("an outbox call has no horsies pools"),
        }
    }

    /// Registers the call that starts now with the close of the client: a
    /// close waits for a call that writes, up to its bound, until the answer
    /// is dropped. `lost_reply` tells whether the call writes. The pools of
    /// another owner than the client are closed by that owner, which ends its
    /// own calls first.
    pub(crate) fn register_call(&self, lost_reply: &LostReplyRepair) -> CloseWaitsFor {
        self.register_write_call(!matches!(lost_reply, LostReplyRepair::ReadOnly))
    }

    /// Registers a call for client-close drain without forcing the caller to
    /// materialize or clone a [`LostReplyRepair::Repeat`] record.
    pub(crate) fn register_write_call(&self, is_write: bool) -> CloseWaitsFor {
        match (is_write, &self.scope) {
            (false, _)
            | (
                true,
                ConnectedScope::WakeUpChild { .. }
                | ConnectedScope::WorkerParent { .. }
                | ConnectedScope::Detached,
            ) => CloseWaitsFor::NotThisCall,
            (true, ConnectedScope::Client(connection)) => connection.core().register_write(),
        }
    }

    /// Watches the caller's transaction `transaction` on the pump of the
    /// pools that operations run on: its commit pokes a drain of the owed
    /// notices ([`NoticePump::watch`]). Never waits. A client whose pools
    /// are closed watches nothing ([`WatchStart::HandleIdle`]) and opens no
    /// pool.
    pub(crate) fn watch_caller_commit(&self, transaction: CallerTransactionId) -> WatchStart {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.core().watch_commit(transaction),
            ConnectedScope::WakeUpChild { pools, .. }
            | ConnectedScope::WorkerParent { pools, .. } => NoticePump::watch(pools, transaction),
            ConnectedScope::Detached => unreachable!("an outbox call owes no notice"),
        }
    }

    /// The statement log of the client.
    pub(crate) fn statement_log(&self) -> StatementLog {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.statement_log(),
            ConnectedScope::WakeUpChild { log, .. } | ConnectedScope::WorkerParent { log, .. } => {
                *log
            }
            ConnectedScope::Detached => StatementLog::Off,
        }
    }

    /// The listener that a waiting operation subscribes on.
    pub(crate) fn listener(&self) -> ListenerAccess<'_> {
        match &self.scope {
            ConnectedScope::Client(connection) => ListenerAccess::Listener(connection.listener()),
            ConnectedScope::WakeUpChild { .. }
            | ConnectedScope::WorkerParent { .. }
            | ConnectedScope::Detached => ListenerAccess::NoListener,
        }
    }

    /// The app codec: `NoValueCodec` for plain values.
    pub fn codec(&self) -> &Arc<dyn ValueCodec> {
        &self.codec
    }

    /// The saves of the feed positions of this client.
    pub(crate) fn feed_saves(&self) -> &FeedPositionSaves {
        &self.feed_saves
    }

    /// The registered names of this client and their ids.
    pub fn names(&self) -> &RegisteredNameCache {
        &self.names
    }

    /// The token that close cancels: a wait in flight ends when it fires.
    pub fn calls(&self) -> &CancellationToken {
        &self.calls
    }

    /// The scope of this value.
    pub(crate) fn scope(&self) -> &ConnectedScope {
        &self.scope
    }

    /// Closes the pools that this value owns, after the writes in flight end
    /// ([`crate::broker::pools::CoreHandle::close`]). The pools of a wake-up
    /// child belong to the child, so this value closes none of them.
    pub(crate) async fn close_own_pools(&self) -> OwnPoolsClosed {
        match &self.scope {
            ConnectedScope::Client(connection) => {
                OwnPoolsClosed::Closed(connection.core().close().await)
            }
            ConnectedScope::WakeUpChild { .. }
            | ConnectedScope::WorkerParent { .. }
            | ConnectedScope::Detached => OwnPoolsClosed::NoneOwned,
        }
    }

    /// A scope with no horsies connection: an outbox call uses the caller's
    /// connection only and the app codec `codec`.
    pub(crate) fn detached(codec: Arc<dyn ValueCodec>, name_capacity: usize) -> Connected {
        Connected::new(ConnectedScope::Detached, codec, name_capacity)
    }
}

/// What [`Connected::close_own_pools`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnPoolsClosed {
    /// The value owns its pools, and this is what their close found.
    Closed(crate::broker::pools::CloseOutcome),
    /// The pools belong to another owner; nothing was closed.
    NoneOwned,
}

#[cfg(test)]
impl Connected {
    /// A client scope on the migrated test database at `url`, with plain
    /// values and room for `name_capacity` names.
    pub(crate) async fn for_test_url(url: &str, name_capacity: usize) -> Connected {
        use crate::broker::client_family::ClientFamily;
        use crate::broker::connect::{connect_process, ConnectingProcess};
        use crate::core::value_codec::NoValueCodec;

        let mut config = crate::core::PostgresConfig::from_database_url(url);
        config.pool_size = 4;
        config.max_overflow = 0;
        let inputs = crate::client::ConnectInputs::parse_config(
            config,
            crate::broker::PoolProfile::Producer,
        )
        .expect("the settings of the test database parse");
        let connection = connect_process(&inputs, ClientFamily::Rust, ConnectingProcess::App)
            .await
            .expect("an app connects to the migrated test database");
        Connected::new(
            ConnectedScope::Client(Box::new(connection)),
            Arc::new(NoValueCodec),
            name_capacity,
        )
    }
}
