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
use crate::feed::reader::FeedPositionSaves;
use crate::history::rerun::caller::CallerTransactionId;
use perennial_core_model::core::value_codec::ValueCodec;

mod cut_outputs;
mod schema_watch;
use cut_outputs::CutOutputs;
pub use schema_watch::SchemaCheckRefused;
use schema_watch::SchemaWatch;
pub use schema_watch::SCHEMA_CHECK_INTERVAL;

/// What a connected client or a wake-up child holds.
pub enum ConnectedScope {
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
    /// No Perennial connection: an outbox call before any connect touches only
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

/// The Perennial database that a caller's transaction is on, for a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerInstallation {
    /// The installation of the client.
    Own,
    /// Another installation, or a database that records none.
    Other,
}

/// The listener that a waiting operation subscribes on.
pub enum ListenerAccess<'a> {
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
    calls: CancellationToken,
    sequencer_watch: Arc<FeedSequencerWatch>,
    schema_watch: SchemaWatch,
    cut_outputs: CutOutputs,
}

impl Connected {
    /// A connected scope with the app codec `codec`.
    pub fn new(scope: ConnectedScope, codec: Arc<dyn ValueCodec>) -> Connected {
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
    pub fn cut_outputs(&self) -> &CutOutputs {
        &self.cut_outputs
    }

    /// Moves the last read of the schema chain `by` into the past (a test of
    /// the interval needs no wait).
    #[cfg(any(test, feature = "test-support"))]
    pub fn age_schema_check(&self, by: std::time::Duration) {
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
    pub async fn check_schema(&self) -> Result<(), SchemaCheckRefused> {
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
    pub async fn caller_installation(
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

    /// The installation that this process read from its own database, with no statement. The
    /// connect of a client reads it. `None` for another scope until a call needs the id.
    pub(crate) fn installation_that_it_read(&self) -> Option<InstallationId> {
        match self.known_installation() {
            KnownInstallation::Read(id) => Some(id),
            KnownInstallation::NotRead => None,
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
    pub fn sequencer_watch(&self) -> &Arc<FeedSequencerWatch> {
        &self.sequencer_watch
    }

    /// The pools that operations run on.
    ///
    /// Errors: [`PoolSettingsError`] when closed pools cannot open again.
    pub fn open_pools(&self) -> Result<Arc<OpenPools>, PoolSettingsError> {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.core().pools(),
            ConnectedScope::WakeUpChild { pools, .. }
            | ConnectedScope::WorkerParent { pools, .. } => Ok(Arc::clone(pools)),
            ConnectedScope::Detached => unreachable!("an outbox call has no Perennial pools"),
        }
    }

    /// Registers the call that starts now with the close of the client: a
    /// close waits for a call that writes, up to its bound, until the answer
    /// is dropped. `is_write` tells whether the call writes. The pools of
    /// another owner than the client are closed by that owner, which ends its
    /// own calls first.
    pub fn register_write_call(&self, is_write: bool) -> CloseWaitsFor {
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
    pub fn watch_caller_commit(&self, transaction: CallerTransactionId) -> WatchStart {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.core().watch_commit(transaction),
            ConnectedScope::WakeUpChild { pools, .. }
            | ConnectedScope::WorkerParent { pools, .. } => NoticePump::watch(pools, transaction),
            ConnectedScope::Detached => unreachable!("an outbox call owes no notice"),
        }
    }

    /// The statement log of the client.
    pub fn statement_log(&self) -> StatementLog {
        match &self.scope {
            ConnectedScope::Client(connection) => connection.statement_log(),
            ConnectedScope::WakeUpChild { log, .. } | ConnectedScope::WorkerParent { log, .. } => {
                *log
            }
            ConnectedScope::Detached => StatementLog::Off,
        }
    }

    /// The listener that a waiting operation subscribes on.
    pub fn listener(&self) -> ListenerAccess<'_> {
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
    pub fn feed_saves(&self) -> &FeedPositionSaves {
        &self.feed_saves
    }

    /// The token that close cancels: a wait in flight ends when it fires.
    pub fn calls(&self) -> &CancellationToken {
        &self.calls
    }

    /// The scope of this value.
    pub fn scope(&self) -> &ConnectedScope {
        &self.scope
    }

    /// Closes the pools that this value owns, after the writes in flight end
    /// ([`crate::broker::pools::CoreHandle::close`]). The pools of a wake-up
    /// child belong to the child, so this value closes none of them.
    pub async fn close_own_pools(&self) -> OwnPoolsClosed {
        match &self.scope {
            ConnectedScope::Client(connection) => {
                OwnPoolsClosed::Closed(connection.core().close().await)
            }
            ConnectedScope::WakeUpChild { .. }
            | ConnectedScope::WorkerParent { .. }
            | ConnectedScope::Detached => OwnPoolsClosed::NoneOwned,
        }
    }

    /// A scope with no Perennial connection: an outbox call uses the caller's
    /// connection only and the app codec `codec`.
    pub fn detached(codec: Arc<dyn ValueCodec>) -> Connected {
        Connected::new(ConnectedScope::Detached, codec)
    }
}

/// What [`Connected::close_own_pools`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnPoolsClosed {
    /// The value owns its pools, and this is what their close found.
    Closed(crate::broker::pools::CloseOutcome),
    /// The pools belong to another owner; nothing was closed.
    NoneOwned,
}

#[cfg(any(test, feature = "test-support"))]
impl Connected {
    /// A client scope on the migrated test database at `url`, with plain
    /// values.
    pub async fn for_test_url(url: &str) -> Connected {
        use crate::broker::connect::{connect_process, ConnectingProcess};
        use perennial_core_model::core::client_family::ClientFamily;
        use perennial_core_model::core::value_codec::NoValueCodec;

        let mut config = perennial_core_model::core::PostgresConfig::from_database_url(url);
        config.pool_size = 4;
        config.max_overflow = 0;
        let inputs = crate::broker::connect_inputs::ConnectInputs::parse_config(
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
        )
    }
}
