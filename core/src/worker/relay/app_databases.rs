//! A worker's relay of the outboxes of the app's separate app databases.
//!
//! - Each separate app database that the app declares has, on each worker,
//!   one relay pool of `APP_OUTBOX_RELAY_CONNECTIONS` (1) connection and its
//!   relay wake (the `wake` module): one LISTEN connection when its relay
//!   listens, none when it polls ([`AppOutboxRelays`]). An app database that
//!   does not answer stops neither the start of the worker nor the relays of
//!   the others: its relay polls until its LISTEN is set up. An entry on the
//!   Perennial database has neither. The worker owns them and closes the pools
//!   when it shuts down.
//! - The relay of each database runs on its own: one bounded pass (at most
//!   `RELAY_BATCH` rows; rows that stay queued are reported and passed over) at
//!   the start, then one at each wake. The relay keeps its walk over the outbox
//!   between its passes (the `walk` module), so a pass goes on behind the rows
//!   of the pass before it. A pass that ended at its bound, or a walk that
//!   answered a row while a signal waits for its start, is followed by the next
//!   pass at once ([`RelayPassReport::asks_for_another_pass`]). The failure of
//!   one database's pass is that database's outcome: it stops neither its relay
//!   nor the others.
//! - Every failure is logged with its subject (the database, the command id
//!   and the step) and its cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::wake::{
    AppOutboxRelayRefusal, FirstListen, ListenNow, RelayWakeSource, WaitEnd,
    APP_DATABASE_START_WAIT,
};
use super::{
    relay_outbox, CallOfNewerVersion, CallWithoutRange, PassLimits, RelayError, RelayFailure,
    RelayInputs, RelayPassReport, RelayWalk, WaitingSignal,
};
use crate::worker::backoff::StartRetrySchedule;
use crate::worker::connection_fit::{
    connections_by_server, log_server_connection_fit, server_connection_fit_on,
    AppDatabaseRelayConnections, ServerAddress, ServerConnectionCount, WorkerConnectionNeed,
};
use perennial_core_db::db::{ConnectionEnvironment, CorePool, LoopWork, MaskedUrl, PoolRole};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseName, AppDatabases, SeparateAppDatabase,
};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::AppOutbox;
use perennial_core_store::broker::pools::{app_outbox_relay_pool, OpenPools, PoolSettingsError};
use perennial_core_store::history::periods::uuid_utc_datetime;

/// The relays of a worker: one for each separate app database that the app
/// declares, in name order. At most `MAX_APP_DATABASES` (the declared set's
/// bound).
pub struct AppOutboxRelays {
    relays: Vec<Arc<AppOutboxRelay>>,
    servers: Vec<RelayServer>,
}

/// A relay that should listen and has no LISTEN since `since`: it polls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelayWithoutListen {
    pub(crate) database: AppDatabaseName,
    pub(crate) since: tokio::time::Instant,
}

/// One server that relays connect to: the connections of one worker to it, and
/// the first relay on it, whose pool reads its slots.
struct RelayServer {
    count: ServerConnectionCount,
    relay: Arc<AppOutboxRelay>,
}

/// The relay of one separate app database: its outbox, its relay pool, its
/// wake, and the connections it opens to its server.
pub(super) struct AppOutboxRelay {
    outbox: AppOutbox,
    pool: CorePool,
    wake: RelayWakeSource,
    server: ServerAddress,
    connections: AppDatabaseRelayConnections,
}

/// The relay of a separate app database cannot start. Nothing of any relay
/// stays open: every pool opened before is closed.
#[derive(Debug, thiserror::Error)]
#[error("the relay of app database {database} cannot start: {cause}")]
pub struct AppOutboxRelayRefused {
    pub database: AppDatabaseName,
    pub cause: AppOutboxRelayRefusal,
}

/// The listener of an app database's relay stopped while the relays ran:
/// it was closed, so no notice reaches that relay again. Every relay of the
/// worker ended.
#[derive(Debug, thiserror::Error)]
#[error(
    "the LISTEN of the relay of app database {database} on {listen_url} stopped while the \
     relay ran: its listener was closed, so no notice of the outbox reaches the relay again; \
     every relay of the worker ended"
)]
pub struct AppOutboxListenStopped {
    /// The app database whose relay listened.
    pub database: AppDatabaseName,
    /// The URL of the stopped listener, with the password masked.
    pub listen_url: MaskedUrl,
}

/// What every relay of a worker uses besides its own pool and wake.
#[derive(Clone)]
pub(crate) struct RelayLoopInputs {
    pub(crate) perennial_pool: Arc<CorePool>,
    pub(crate) log: StatementLog,
    /// Sends the notices that an applied call owes, the doorbell of the run that
    /// it made among them.
    pub(crate) notice_pump: Arc<OpenPools>,
    /// The app's value codec, for the values of held signals.
    pub(crate) codec: Option<Arc<dyn ValueCodec>>,
    /// The wait of a listening relay with no notice
    /// ([`super::wake::RELAY_LISTEN_SAFETY_PASS_EVERY`] in a worker).
    pub(crate) safety_pass_every: Duration,
    /// The telemetry of the worker: each pass counts its commands.
    pub(crate) telemetry: crate::worker::telemetry::WorkerTelemetry,
}

impl AppOutboxRelays {
    /// No separate app database: the worker relays no outbox.
    pub fn none() -> Self {
        Self {
            relays: Vec::new(),
            servers: Vec::new(),
        }
    }

    /// Starts the relay of each separate app database of `app_databases`, in
    /// name order: its pool ([`app_outbox_relay_pool`] with the worker's
    /// `config`, `loops` and `environment`), its outbox (in its schema), and
    /// its wake. Then every listen wake tries its LISTEN once, side by side, for
    /// at most [`APP_DATABASE_START_WAIT`]; a poll wake connects to nothing. A relay
    /// whose app database does not answer starts without its LISTEN and is
    /// logged as a warning.
    ///
    /// Counts the connections of one worker to each server of a relay
    /// ([`servers_of`]): on the server of the Perennial database, `worker_own`
    /// (the worker's own connections) and the relays of the app databases on
    /// it; on every other server, the relays of the app databases on it
    /// together. The start reads no slots of a server, so a server that does
    /// not answer holds it back by its LISTEN alone;
    /// [`Self::run_until_stopped`] compares and logs the counts.
    ///
    /// Errors: [`AppOutboxRelayRefused`] for the first database, in name order,
    /// whose relay can never start with its settings; every pool opened before
    /// is closed.
    pub(crate) async fn start(
        app_databases: &AppDatabases,
        config: &PostgresConfig,
        worker_own: &WorkerConnectionNeed,
        loops: LoopWork,
        environment: &ConnectionEnvironment,
    ) -> Result<Self, AppOutboxRelayRefused> {
        let settings = RelaySettings {
            config,
            loops,
            environment,
        };
        let mut started = Self::none();
        for (database, declared) in app_databases.separate_entries() {
            match relay_of(database, declared, settings) {
                Ok(relay) => started.relays.push(Arc::new(relay)),
                Err(cause) => {
                    started.close();
                    return Err(AppOutboxRelayRefused {
                        database: database.clone(),
                        cause,
                    });
                }
            }
        }
        if let Err(refused) = started.first_listens().await {
            started.close();
            return Err(refused);
        }
        started.servers = servers_of(&started.relays, worker_own, settings);
        Ok(started)
    }

    /// The first LISTEN attempt of every relay, side by side. Logs a warning for
    /// each relay that starts without its LISTEN.
    ///
    /// Errors: [`AppOutboxRelayRefused`] for the first database in name order
    /// whose LISTEN no later attempt can set up.
    async fn first_listens(&self) -> Result<(), AppOutboxRelayRefused> {
        let mut attempts = JoinSet::new();
        for (place, relay) in self.relays.iter().enumerate() {
            let relay = Arc::clone(relay);
            let _task = attempts.spawn(async move {
                let first = relay
                    .wake
                    .first_listen(&relay.pool, APP_DATABASE_START_WAIT);
                (place, first.await)
            });
        }
        let mut ended = attempts.join_all().await;
        ended.sort_unstable_by_key(|(place, _)| *place);
        for (relay, (_, first)) in self.relays.iter().zip(ended) {
            let database = relay.outbox.database();
            match first {
                Ok(FirstListen::WakeReady) => {}
                Ok(FirstListen::Missed(cause)) => tracing::warn!(
                    database = %database,
                    error = %cause,
                    "the relay of app database {database} starts without its LISTEN ({cause}); \
                     it polls, and the worker tries the LISTEN again"
                ),
                Err(cause) => {
                    return Err(AppOutboxRelayRefused {
                        database: database.clone(),
                        cause,
                    })
                }
            }
        }
        Ok(())
    }

    /// The databases whose relay should listen and has no LISTEN now, in name
    /// order: such a relay polls.
    pub(crate) fn without_listen(&self) -> Vec<RelayWithoutListen> {
        self.relays
            .iter()
            .filter_map(|relay| match relay.wake.listen_now() {
                ListenNow::NotDeclared | ListenNow::Listens => None,
                ListenNow::Lacks { since } => Some(RelayWithoutListen {
                    database: relay.outbox.database().clone(),
                    since,
                }),
            })
            .collect()
    }

    /// The names of the databases that have a relay, in name order.
    pub fn databases(&self) -> impl Iterator<Item = &AppDatabaseName> {
        self.relays.iter().map(|relay| relay.outbox.database())
    }

    /// Closes every relay pool: each later checkout fails with `PoolClosed`.
    /// Checked-out connections end when their guards drop.
    pub fn close(&self) {
        for relay in &self.relays {
            relay.pool.close();
        }
    }

    /// Runs the relay of every database, each on its own task, until `stop`
    /// is cancelled. With no separate app database it waits for `stop`. Beside
    /// the relays, it logs once for each server how the connections of one
    /// worker compare with its slots; a count above them is a warning.
    ///
    /// Errors: [`AppOutboxListenStopped`] when the listener of a relay stopped
    /// while the relays ran; every other relay is ended then. A panic of a
    /// relay is resumed here.
    pub(crate) async fn run_until_stopped(
        &self,
        inputs: RelayLoopInputs,
        stop: CancellationToken,
    ) -> Result<(), AppOutboxListenStopped> {
        if self.relays.is_empty() {
            stop.cancelled().await;
            return Ok(());
        }
        let mut relays = JoinSet::new();
        for relay in &self.relays {
            let relayed = relay_and_listen_again(Arc::clone(relay), inputs.clone(), stop.clone());
            #[cfg(any(test, feature = "test-support"))]
            let relayed = crate::worker::from_manifest::loop_tasks::reporting(
                crate::worker::from_manifest::ServiceLoop::AppOutboxRelays,
                relayed,
            );
            let _task = relays.spawn(relayed);
        }
        for server in &self.servers {
            let (count, relay) = (server.count.clone(), Arc::clone(&server.relay));
            let (log, stop) = (inputs.log, stop.clone());
            let _task = relays.spawn(async move {
                tokio::select! {
                    () = stop.cancelled() => {}
                    fit = server_connection_fit_on(count, &relay.pool, log) => {
                        log_server_connection_fit(&fit);
                    }
                }
                Ok(())
            });
        }
        while let Some(ended) = relays.join_next().await {
            match ended {
                Ok(Ok(())) => {}
                Ok(Err(stopped)) => return Err(stopped),
                Err(join_error) => match join_error.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    Err(cancelled) => unreachable!(
                        "a relay task is aborted only when its JoinSet drops, yet: {cancelled}"
                    ),
                },
            }
        }
        Ok(())
    }

    /// The first pass of a new walk over each database in name order, as each
    /// relay runs at a wake: the relay of the tests that read the report of
    /// each pass.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn relay_each_once(
        &self,
        perennial_pool: &CorePool,
        codec: Option<&dyn ValueCodec>,
    ) -> Vec<AppDatabaseRelayReport> {
        let inputs = RelayInputs {
            log: StatementLog::Off,
            notice_pump: None,
            codec,
        };
        let limits = PassLimits {
            stop: &CancellationToken::new(),
            most_tries: RELAY_BATCH,
        };
        let mut reports = Vec::with_capacity(self.relays.len());
        for relay in &self.relays {
            let mut walk = RelayWalk::default();
            reports.push(relay_pass(relay, perennial_pool, inputs, limits, &mut walk).await);
        }
        reports
    }
}

/// The worker's settings that each relay pool takes.
#[derive(Clone, Copy)]
struct RelaySettings<'a> {
    config: &'a PostgresConfig,
    loops: LoopWork,
    environment: &'a ConnectionEnvironment,
}

/// The relay of one database: its server (the hosts and ports of its URL), its
/// pool, its outbox and its wake. Connects to nothing.
///
/// Errors: [`AppOutboxRelayRefusal::PoolSettings`]; nothing stays open.
fn relay_of(
    database: &AppDatabaseName,
    declared: &SeparateAppDatabase,
    settings: RelaySettings<'_>,
) -> Result<AppOutboxRelay, AppOutboxRelayRefusal> {
    let RelaySettings {
        config,
        loops,
        environment,
    } = settings;
    let server = ServerAddress::of_url(declared.database_url(), environment).map_err(|cause| {
        AppOutboxRelayRefusal::PoolSettings(PoolSettingsError::of_url(
            PoolRole::AppOutboxRelay,
            cause,
        ))
    })?;
    let pool = app_outbox_relay_pool(declared.database_url(), config, loops, environment)
        .map_err(AppOutboxRelayRefusal::PoolSettings)?;
    let outbox = AppOutbox::of_declaration(database.clone(), declared);
    let wake =
        RelayWakeSource::of_declaration(database.clone(), declared, config.socket_settings());
    Ok(AppOutboxRelay {
        outbox,
        pool,
        wake,
        server,
        connections: AppDatabaseRelayConnections::of(database.clone(), declared.relay_wake()),
    })
}

/// The servers that `relays` connect to, each with the connections of one
/// worker to it ([`connections_by_server`]). The server of the Perennial database
/// (`settings.config`'s database URL) counts `worker_own` too; with no relay on
/// it, it is not in the list (the worker's own count is compared at its boot).
/// Connects to nothing. A URL of the Perennial database that names no server gives
/// an empty list and a warning.
fn servers_of(
    relays: &[Arc<AppOutboxRelay>],
    worker_own: &WorkerConnectionNeed,
    settings: RelaySettings<'_>,
) -> Vec<RelayServer> {
    let perennial_url = &settings.config.database_url;
    let perennial_server = match ServerAddress::of_url(perennial_url, settings.environment) {
        Ok(server) => server,
        Err(cause) => {
            tracing::warn!(
                error = %cause,
                "the server of the Perennial database could not be read from its URL ({cause}); \
                 the relay connections of the app databases were not compared with any server"
            );
            return Vec::new();
        }
    };
    let counts = connections_by_server(
        (perennial_server, worker_own.clone()),
        relays
            .iter()
            .map(|relay| (relay.server.clone(), relay.connections.clone()))
            .collect(),
    );
    let on_server = |count: ServerConnectionCount| {
        let relay = relays.iter().find(|relay| relay.server == count.server)?;
        Some(RelayServer {
            relay: Arc::clone(relay),
            count,
        })
    };
    counts.into_iter().filter_map(on_server).collect()
}

/// The relay of one database until `stop`, and beside it the later attempts of
/// a missing LISTEN. An attempt never holds a pass back, and a pass that takes
/// long never ends an attempt.
///
/// Errors: as [`relay_until_stopped`].
async fn relay_and_listen_again(
    relay: Arc<AppOutboxRelay>,
    inputs: RelayLoopInputs,
    stop: CancellationToken,
) -> Result<(), AppOutboxListenStopped> {
    let passes = relay_until_stopped(Arc::clone(&relay), inputs, stop.clone());
    let schedule = StartRetrySchedule::WORKER_START;
    let listen = relay.wake.listen_again(&relay.pool, &schedule, &stop);
    tokio::pin!(passes, listen);
    tokio::select! {
        ended = &mut passes => ended,
        () = &mut listen => passes.await,
    }
}

/// The relay of one database until `stop`: a pass at the start, then a pass
/// at each wake, or at once after a pass that asks for another. A pass reads
/// `stop` before each command, so the stop waits for one command at most.
///
/// Errors: [`AppOutboxListenStopped`] when its listener stopped.
async fn relay_until_stopped(
    relay: Arc<AppOutboxRelay>,
    inputs: RelayLoopInputs,
    stop: CancellationToken,
) -> Result<(), AppOutboxListenStopped> {
    let pass_inputs = RelayInputs {
        log: inputs.log,
        notice_pump: Some(&inputs.notice_pump),
        codec: inputs.codec.as_deref(),
    };
    let limits = PassLimits {
        stop: &stop,
        most_tries: RELAY_BATCH,
    };
    let mut walk = RelayWalk::default();
    while !stop.is_cancelled() {
        let perennial_pool = &inputs.perennial_pool;
        let report = relay_pass(&relay, perennial_pool, pass_inputs, limits, &mut walk).await;
        if let AppDatabaseRelayOutcome::Relayed(relayed) = &report.outcome {
            inputs.telemetry.relay_pass(
                perennial_core_telemetry::telemetry::labels::RelaySource::AppDatabase,
                relayed,
            );
        }
        if asks_for_another_pass(&report.outcome) {
            continue;
        }
        match relay.wake.wait(&stop, inputs.safety_pass_every).await {
            WaitEnd::Pass => walk.note_wake(),
            WaitEnd::Stop => return Ok(()),
            WaitEnd::ListenerStopped { listen_url } => {
                let stopped = AppOutboxListenStopped {
                    database: relay.outbox.database().clone(),
                    listen_url,
                };
                tracing::error!(
                    database = %stopped.database,
                    listen_url = %stopped.listen_url,
                    error = %stopped,
                    "{stopped}"
                );
                return Err(stopped);
            }
        }
    }
    Ok(())
}

/// Whether the relay passes again at once
/// ([`RelayPassReport::asks_for_another_pass`]). A pass whose page read failed
/// waits for the next wake. Pure.
fn asks_for_another_pass(outcome: &AppDatabaseRelayOutcome) -> bool {
    match outcome {
        AppDatabaseRelayOutcome::Relayed(report) => report.asks_for_another_pass(),
        AppDatabaseRelayOutcome::BatchReadFailed(_) => false,
    }
}

/// The relay pass of one separate app database.
#[derive(Debug)]
pub struct AppDatabaseRelayReport {
    pub outcome: AppDatabaseRelayOutcome,
}

/// How the relay pass of one separate app database ended.
#[derive(Debug)]
pub enum AppDatabaseRelayOutcome {
    /// The pass read its pages and relayed their rows: the counts, and the
    /// commands that failed (each stays in the outbox).
    Relayed(Box<RelayPassReport>),
    /// A read of an outbox page failed (the database is unreachable, the
    /// outbox table is missing, the pool is closed): every row not answered
    /// stays in the outbox for the next pass.
    BatchReadFailed(RelayError),
}

/// One pass of `walk` over the outbox of `relay`, within `limits`. Logs each
/// command that stays queued.
async fn relay_pass(
    relay: &AppOutboxRelay,
    perennial_pool: &CorePool,
    inputs: RelayInputs<'_>,
    limits: PassLimits<'_>,
    walk: &mut RelayWalk,
) -> AppDatabaseRelayReport {
    let outbox = (&relay.pool, &relay.outbox);
    let relayed = relay_outbox(perennial_pool, outbox, inputs, limits, walk).await;
    let database = relay.outbox.database();
    let source = RelaySource::AppDatabase(database);
    let outcome = match relayed {
        Ok(report) => {
            log_relay_failures(source, &report);
            AppDatabaseRelayOutcome::Relayed(Box::new(report))
        }
        Err(error) => {
            log_batch_read_failure(source, &error);
            AppDatabaseRelayOutcome::BatchReadFailed(error)
        }
    };
    AppDatabaseRelayReport { outcome }
}

/// Where a relay pass reads its commands.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RelaySource<'a> {
    /// The held commands of the Perennial database.
    PerennialDatabase,
    /// The outbox of a separate app database.
    AppDatabase(&'a AppDatabaseName),
}

impl fmt::Display for RelaySource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PerennialDatabase => formatter.write_str("the Perennial database"),
            Self::AppDatabase(database) => write!(formatter, "app database {database}"),
        }
    }
}

/// Logs what one relay pass over `source` left queued: an error line for each
/// command that failed ([`RelayPassReport::failed`]), but one line for all that
/// failed at the value codec, a warning for each command that ran out of its
/// own time, an info line for each signal that waits for the start of its run,
/// a warning for each retention class with commands that wait for an id range,
/// one warning for all commands of a newer client,
/// and a warning for the retryable failure that stopped the pass.
pub(crate) fn log_relay_failures(source: RelaySource<'_>, report: &RelayPassReport) {
    let (at_the_codec, others): (Vec<&RelayFailure>, Vec<&RelayFailure>) = report
        .failed
        .iter()
        .partition(|failure| matches!(failure.cause, RelayError::ValueCodec(_)));
    for failure in others {
        log_failed_command(source, failure);
    }
    if let Some(first) = at_the_codec.first() {
        log_codec_failures(source, at_the_codec.len(), first);
    }
    for failure in &report.ran_out_of_time {
        log_command_out_of_time(source, failure);
    }
    for signal in &report.waiting_for_start {
        log_waiting_signal(source, *signal);
    }
    for class in by_retention_class(&report.waiting_for_range) {
        log_commands_without_range(source, class);
    }
    if let Some(first) = report.waiting_for_newer_worker.first() {
        log_commands_of_newer_version(source, report.waiting_for_newer_worker.len(), *first);
    }
    if let Some(failure) = &report.stopped_by_retryable_failure {
        let RelayFailure {
            command_id,
            step,
            cause,
        } = failure;
        let left = step.what_is_left();
        tracing::warn!(
            %command_id,
            %source,
            error = %cause,
            "the relay of caller command {command_id} from {source} stopped at its {step} on a \
             retryable failure: {cause}; {left}; the pass ends here"
        );
    }
}

fn log_failed_command(source: RelaySource<'_>, failure: &RelayFailure) {
    let RelayFailure {
        command_id,
        step,
        cause,
    } = failure;
    let left = step.what_is_left();
    tracing::error!(
        %command_id,
        %source,
        error = %cause,
        "the relay of caller command {command_id} from {source} failed at its {step}: {cause}; \
         {left}; the pass goes on with the next command"
    );
}

/// A command that needed more time than one transaction of the relay has, or
/// whose lock another session holds. The next walk applies it when it fits.
fn log_command_out_of_time(source: RelaySource<'_>, failure: &RelayFailure) {
    let RelayFailure {
        command_id,
        step,
        cause,
    } = failure;
    let left = step.what_is_left();
    tracing::warn!(
        %command_id,
        %source,
        error = %cause,
        "the relay of caller command {command_id} from {source} ran out of time at its {step}: \
         {cause}; {left}; the pass goes on with the next command"
    );
}

/// One line for the `commands` commands of a pass whose apply failed at the
/// app's value codec; `first` is the first of them. A codec that is down fails
/// at each command that needs it, at each pass, so one line for each command
/// would say one thing many times.
fn log_codec_failures(source: RelaySource<'_>, commands: usize, first: &RelayFailure) {
    let RelayFailure {
        command_id,
        step: _,
        cause,
    } = first;
    tracing::error!(
        %source,
        commands,
        %command_id,
        error = %cause,
        "{commands} caller commands from {source} failed at the value codec of the app: each \
         stays queued with the later calls of its transaction, and a later pass applies them. \
         The first is caller command {command_id}: {cause}"
    );
}

fn log_waiting_signal(source: RelaySource<'_>, signal: WaitingSignal) {
    let WaitingSignal {
        command_id,
        workflow_run_id,
    } = signal;
    tracing::info!(
        %command_id,
        %workflow_run_id,
        %source,
        "the signal of caller command {command_id} from {source} stays queued: the command that \
         starts its workflow run {workflow_run_id} is not applied yet"
    );
}

/// The commands of one pass that wait for an id range of one retention class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CommandsWithoutRange {
    commands: usize,
    /// The first of them, in pass order.
    first: CallWithoutRange,
}

/// `calls` by their retention class, in the order of the class id. A clock that
/// is ahead gives each call of its process a time without a range, so one log
/// line for each call would say one thing many times. Pure.
fn by_retention_class(calls: &[CallWithoutRange]) -> Vec<CommandsWithoutRange> {
    let mut classes: BTreeMap<i16, CommandsWithoutRange> = BTreeMap::new();
    for call in calls {
        classes
            .entry(call.retention_class_id)
            .and_modify(|class| class.commands += 1)
            .or_insert(CommandsWithoutRange {
                commands: 1,
                first: *call,
            });
    }
    classes.into_values().collect()
}

fn log_commands_without_range(source: RelaySource<'_>, class: CommandsWithoutRange) {
    let CommandsWithoutRange { commands, first } = class;
    let CallWithoutRange {
        command_id,
        retention_class_id,
        run_id,
    } = first;
    let run_time = uuid_utc_datetime(run_id)
        .map_or_else(|| "outside the calendar".to_owned(), |at| at.to_rfc3339());
    tracing::warn!(
        %source,
        commands,
        retention_class_id,
        %command_id,
        %run_id,
        %run_time,
        "{commands} caller commands from {source} stay queued: no id range of the retention \
         class {retention_class_id} holds the time of their run. The first is caller command \
         {command_id}, whose run {run_id} has the time {run_time}. When this time is ahead of \
         the clock of the database, the clock of the caller was ahead"
    );
}

/// One line for the `commands` commands of a pass that a newer client wrote;
/// `first` is the first of them.
fn log_commands_of_newer_version(
    source: RelaySource<'_>,
    commands: usize,
    first: CallOfNewerVersion,
) {
    let CallOfNewerVersion {
        command_id,
        payload_version,
    } = first;
    tracing::warn!(
        %source,
        commands,
        %command_id,
        payload_version,
        "{commands} caller commands from {source} stay queued: a newer version of Perennial wrote \
         them, and this worker cannot read them. The first is caller command {command_id} with \
         the payload version {payload_version}. A worker of the newer version applies them"
    );
}

fn log_batch_read_failure(source: RelaySource<'_>, error: &RelayError) {
    match error.is_retryable() {
        true => tracing::warn!(
            %source,
            error = %error,
            "the relay could not read the outbox of {source}: {error}; its rows stay in the \
             outbox for the next pass"
        ),
        false => tracing::error!(
            %source,
            error = %error,
            "the relay could not read the outbox of {source}: {error}; its rows stay in the \
             outbox for the next pass"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::relay::RelayFailedStep;
    use perennial_core_model::core::config::app_databases::{
        AppDatabaseLocation, OutboxSchema, RelayPollEvery, RelayWake,
    };
    use perennial_core_model::core::value_codec::ValueCodecError;
    use perennial_core_store::broker::pools::PoolSettingsError;
    use perennial_core_store::test_support::LogCapture;

    /// A separate entry at `url` that polls every 100 ms: its relay starts
    /// with no connection.
    fn polled(url: &str) -> AppDatabaseLocation {
        AppDatabaseLocation::Separate(SeparateAppDatabase::new(
            url,
            OutboxSchema::public(),
            RelayWake::Poll {
                every: RelayPollEvery::parse(Duration::from_millis(100)).expect("interval"),
            },
        ))
    }

    fn without_range(command: u128, retention_class_id: i16) -> CallWithoutRange {
        CallWithoutRange {
            command_id: uuid::Uuid::from_u128(command),
            retention_class_id,
            run_id: uuid::Uuid::from_u128(command),
        }
    }

    fn failed_command(command: u128, cause: RelayError) -> RelayFailure {
        RelayFailure {
            command_id: uuid::Uuid::from_u128(command),
            step: RelayFailedStep::Apply,
            cause,
        }
    }

    #[test]
    fn the_commands_of_a_pass_that_failed_at_the_codec_share_one_log_line() {
        let at_the_codec =
            || RelayError::ValueCodec(ValueCodecError::MalformedHeader { header: None });
        let another_failure = RelayError::RerunNotPrepared {
            cause: "another failure".to_owned(),
        };
        let report = RelayPassReport {
            failed: vec![
                failed_command(1, at_the_codec()),
                failed_command(2, another_failure),
                failed_command(3, at_the_codec()),
                failed_command(4, at_the_codec()),
            ],
            ..RelayPassReport::default()
        };
        let capture = LogCapture::new();
        let _default = capture.set_default();

        log_relay_failures(RelaySource::PerennialDatabase, &report);

        let lines = capture.lines_starting(tracing::Level::ERROR, "");
        let named: Vec<Option<&str>> = lines.iter().map(|line| line.field("command_id")).collect();
        let (first, second) = (
            uuid::Uuid::from_u128(1).to_string(),
            uuid::Uuid::from_u128(2).to_string(),
        );
        assert_eq!(named, [Some(second.as_str()), Some(first.as_str())]);
        assert_eq!(lines[1].field("commands"), Some("3"), "{lines:?}");
    }

    #[test]
    fn each_command_that_ran_out_of_its_time_has_a_warning_with_its_id() {
        let report = RelayPassReport {
            ran_out_of_time: [1, 2]
                .map(|command| {
                    let cause = "a lock was not free".to_owned();
                    failed_command(command, RelayError::RerunNotPrepared { cause })
                })
                .into(),
            ..RelayPassReport::default()
        };
        let capture = LogCapture::new();
        let _default = capture.set_default();

        log_relay_failures(RelaySource::PerennialDatabase, &report);

        let lines = capture.lines_starting(tracing::Level::WARN, "");
        let named: Vec<Option<&str>> = lines.iter().map(|line| line.field("command_id")).collect();
        let ids = [1, 2].map(|command| uuid::Uuid::from_u128(command).to_string());
        assert_eq!(named, [Some(ids[0].as_str()), Some(ids[1].as_str())]);
        assert!(capture.lines_starting(tracing::Level::ERROR, "").is_empty());
    }

    #[test]
    fn the_commands_that_wait_for_a_range_are_counted_by_class_with_the_first_of_each() {
        let calls = [
            without_range(1, 4),
            without_range(2, 3),
            without_range(3, 4),
            without_range(4, 4),
        ];
        assert_eq!(
            by_retention_class(&calls),
            vec![
                CommandsWithoutRange {
                    commands: 1,
                    first: calls[1],
                },
                CommandsWithoutRange {
                    commands: 3,
                    first: calls[0],
                },
            ]
        );
        assert!(by_retention_class(&[]).is_empty());
    }

    async fn start(declared: &AppDatabases) -> Result<AppOutboxRelays, AppOutboxRelayRefused> {
        AppOutboxRelays::start(
            declared,
            &PostgresConfig::from_database_url("postgresql://perennial@127.0.0.1:1/perennial"),
            &super::super::worker_pass_tests::test_worker_own_connections(),
            LoopWork::NoLoops,
            &ConnectionEnvironment::isolated(),
        )
        .await
    }

    #[tokio::test]
    async fn a_relay_starts_for_each_separate_app_database_and_none_for_the_perennial_database() {
        let declared = AppDatabases::new([
            ("main", AppDatabaseLocation::SameAsEngineDatabase),
            ("orders", polled("postgresql://app@127.0.0.1:1/orders")),
            ("billing", polled("postgresql://app@127.0.0.1:1/billing")),
        ])
        .expect("app databases");
        let relays = start(&declared).await.expect("relays");
        let names: Vec<&str> = relays.databases().map(AppDatabaseName::as_str).collect();
        assert_eq!(names, ["billing", "orders"]);
        assert_eq!(AppOutboxRelays::none().databases().count(), 0);
        relays.close();
    }

    #[tokio::test]
    async fn a_refused_url_names_its_app_database() {
        let declared = AppDatabases::new([("orders", polled("mysql://app@127.0.0.1:1/orders"))])
            .expect("app databases");
        let refused = start(&declared).await;
        assert!(
            matches!(
                &refused,
                Err(AppOutboxRelayRefused {
                    database,
                    cause: AppOutboxRelayRefusal::PoolSettings(PoolSettingsError::Url {
                        role: perennial_core_db::db::PoolRole::AppOutboxRelay,
                        ..
                    }),
                }) if database.as_str() == "orders"
            ),
            "{:?}",
            refused.err()
        );
    }
}
