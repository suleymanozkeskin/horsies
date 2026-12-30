//! The connection of one process to its Perennial database: the steps that a
//! worker parent and an app handle run once, before their first operation.
//!
//! [`connect_until_stopped`] runs, in order, and stops at the first failure:
//!
//! 1. the core pools ([`CoreHandle`]) of the settings that the caller parsed
//!    ([`ConnectInputs`]): no connection opens; the password, the TLS files
//!    and `~/.pgpass` are read here;
//! 2. the session check: the LISTEN probe of the session URL
//!    ([`probe_session_listen_capability`]), and for a worker then `SELECT 1`
//!    on a separate session pool ([`check_worker_session`]). It comes before every statement that needs
//!    the session URL: a URL that keeps no session state (a transaction
//!    pooler), or that names another database, is refused before the install
//!    locks or writes there, and before any prepared statement is left on a
//!    connection that other processes share;
//! 3. the schema step ([`SchemaStep`] of the process): the install of the
//!    chain on the session-work pool ([`install_schema_on`]), which records
//!    the client family in a new database and refuses a database of another
//!    family; or, for a process that does not install, no schema statement;
//! 4. the family admission of a process that does not install, on the main
//!    pool ([`admit_family_on`]): a wait for the install lock in share mode
//!    (a concurrent install is waited out), the catalog read of the schema
//!    `perennial` (no schema, or an empty one, was never installed), one read
//!    of the family row and one read of the migration chain, which must be
//!    the chain of this build ([`shipped_chain`]); an install has admitted
//!    the family in step 3;
//! 5. the installation id: one read on the main pool.
//!
//! A failure closes the pools of step 1 and returns the error of its step
//! ([`ProcessConnectError`]); an install that committed stays committed. A
//! success returns the pools, the listener of the process, the installation
//! id and the end of the schema step ([`ProcessConnection`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio_postgres::error::SqlState;
use tokio_util::sync::CancellationToken;

use crate::broker::client_family::{
    admit_family_on, FamilyCheckError, FamilyCheckFailure, FamilyMismatch,
};
use crate::broker::connect_inputs::ConnectInputs;
use crate::broker::core_rows::StatementLog;
use crate::broker::installation::{
    read_installation_on, InstallationId, InstallationQueryFailure, RecordedInstallation,
    READ_INSTALLATION,
};
use crate::broker::migrations::chain::{ChainRefusal, ShippedChain};
use crate::broker::migrations::{
    install_schema_on, InstallLockPlan, InstallRan, SchemaInstallError,
};
use crate::broker::migrations::{shipped_chain, SchemaContent};
use crate::broker::pools::{
    CloseOutcome, CoreHandle, OpenPools, PoolProfile, PoolSettingsError, SessionPool,
};
use crate::broker::process_listener::{
    probe_session_listen_capability, ListenError, ProcessListener, SessionCheckFailure,
    SESSION_CAPABILITY_TIMEOUT, SESSION_CHECK_NOTIFY,
};
use perennial_core_db::db::{
    CheckoutClass, ConnectPlanError, EnvironmentError, ListenerStartFailure, LoopWork,
    NotSentCause, PoolRole, StatementFailure, SubscribeError, Transience, TypedStatement,
    UrlError,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::{PostgresConfig, SessionDatabase};

#[cfg(any(test, feature = "test-support"))]
pub mod tests;

/// `SELECT 1` on a separate session pool: the first step of the session
/// check of a worker.
static SESSION_POOL_CHECK: TypedStatement =
    TypedStatement::new("session_pool_check", "SELECT 1", &[]);

/// The process that connects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectingProcess {
    /// A worker parent, whose pools carry `loops`: the worker profile pools,
    /// the install of the schema, a listener on the session URL and the
    /// session check.
    Worker { loops: LoopWork },
    /// An app handle: producer pools, no install of the schema, a listener on
    /// the session URL and no session check.
    App,
}

/// The schema step of a connecting process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemaStep {
    /// The process installs the chain ([`install_schema_on`]).
    Install,
    /// The process runs no schema statement; it admits the family of the
    /// database ([`admit_family_on`]).
    NoInstall,
}

/// The listener of a process, and whether the connect checks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionUse {
    /// The session check runs on the listener of the process, which stays open (a
    /// worker: its claim loops wake on notices).
    CheckedOnTheKeptListener,
    /// The session check runs on a listener of its own, which closes after it (an app
    /// handle). The listener of the process opens at the first wait of the app, so an
    /// app that only sends holds no listening connection.
    CheckedOnItsOwnListener,
}

/// What the kind of a connecting process decides. Only
/// [`ProcessPlan::of`] builds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ProcessPlan {
    profile: PoolProfile,
    loops: LoopWork,
    schema: SchemaStep,
    session: SessionUse,
}

impl ProcessPlan {
    /// The plan of `process`. Pure.
    const fn of(process: ConnectingProcess) -> ProcessPlan {
        match process {
            ConnectingProcess::Worker { loops } => ProcessPlan {
                profile: PoolProfile::Worker,
                loops,
                schema: SchemaStep::Install,
                session: SessionUse::CheckedOnTheKeptListener,
            },
            ConnectingProcess::App => ProcessPlan {
                profile: PoolProfile::Producer,
                loops: LoopWork::NoLoops,
                schema: SchemaStep::NoInstall,
                session: SessionUse::CheckedOnItsOwnListener,
            },
        }
    }
}

/// How the schema step of a connect ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaStepOutcome {
    /// This connect applied the baseline migration to a database with no
    /// Perennial schema.
    Installed,
    /// The database held this build's chain: nothing was written.
    FoundInstalled,
    /// The process does not install: no schema statement ran.
    NotRun,
}

/// A connected process: its core pools, its listener, the installation id
/// of its database and the end of its schema step. Frozen facts but for
/// the pools, which [`ProcessConnection::close`] closes.
pub struct ProcessConnection {
    core: CoreHandle,
    listener: ProcessListener,
    installation: InstallationId,
    schema: SchemaStepOutcome,
    log: StatementLog,
}

impl ProcessConnection {
    /// The core pools of the process.
    pub fn core(&self) -> &CoreHandle {
        &self.core
    }

    /// The listener of the process on its session URL (none in
    /// `AssumeInitialized`). It holds the process listener of that URL for
    /// as long as the connection lives.
    pub fn listener(&self) -> &ProcessListener {
        &self.listener
    }

    /// The installation id that the connect read.
    pub fn installation(&self) -> InstallationId {
        self.installation
    }

    /// The end of the schema step.
    pub fn schema(&self) -> SchemaStepOutcome {
        self.schema
    }

    /// The statement log of the config (`echo`).
    pub fn statement_log(&self) -> StatementLog {
        self.log
    }

    /// Closes the core pools ([`CoreHandle::close`]) and drops the listener.
    pub async fn close(self) -> CloseOutcome {
        self.core.close().await
    }
}

/// What the connect could not read when it built the pools.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionSettingsSource {
    /// `PGPASSWORD` or another variable of the connection environment could
    /// not be read.
    #[error("reading the connection environment failed: {0}")]
    Environment(EnvironmentError),
    /// A TLS file, `~/.pgpass` or the process user name of the pool `role`
    /// could not be read.
    #[error("the connection plan of the {role} pool could not be loaded: {cause}")]
    Plan {
        role: PoolRole,
        cause: ConnectPlanError,
    },
}

/// Why a process did not connect: one variant per step and cause. The pools
/// that the connect built are closed. Nothing was written, except by an
/// install that committed before a later step failed.
#[derive(Debug, thiserror::Error)]
pub enum ProcessConnectError {
    /// A file or a variable that the settings name could not be read when the
    /// pools were built. The check of the settings reads no file and no
    /// variable, so only the connect finds this. Not retryable: the same files
    /// and variables are read again.
    #[error("the connection settings are unreadable: {source}")]
    ConnectionSettingsUnreadable { source: ConnectionSettingsSource },
    /// A set libpq variable would change the connections of the pool `role`,
    /// and the core does not apply it. The cause names the variable and what
    /// to do. Not retryable: the environment of the process stays the same.
    #[error("the {role} pool does not open: {cause}")]
    ConnectionVariableRefused { role: PoolRole, cause: UrlError },
    /// The pools were refused for a URL or a size that the check of the
    /// settings passed. A defect of the check, not a refusal of the caller.
    #[error("the check passed settings that the pools refuse: {0}")]
    SettingsRefusedAfterCheck(PoolSettingsError),
    /// The install of the schema failed: the database or its family refused
    /// it, or a statement failed. Retry rule:
    /// [`SchemaInstallError::is_retryable`].
    #[error("{0}")]
    SchemaInstall(SchemaInstallError),
    /// A process that does not install met a database of another family
    /// (`DATABASE_OF_OTHER_CLIENT_FAMILY`). Not retryable.
    #[error(
        "this database was installed by the {} client; this is the {} client, which writes only \
         into a database of its own family",
        .0.stored.as_str(),
        .0.own.as_str()
    )]
    FamilyRefused(FamilyMismatch),
    /// A process that does not install met a schema `perennial` that holds
    /// objects and records no client family: no `perennial_client_family`
    /// row, or no such table. An install writes the row with the chain, so
    /// the schema is not this build's chain (`DATABASE_SCHEMA_NOT_OWN_CHAIN`).
    /// Not retryable.
    #[error(
        "the schema perennial exists and does not hold the migration chain of this build: it \
         records no client family (no perennial_client_family row); an install writes that row in \
         the transaction that writes the chain"
    )]
    NoClientFamily,
    /// A process that does not install met a database with no schema
    /// `perennial`, or an empty one: the database was never installed
    /// (`DATABASE_SCHEMA_OBJECT_MISSING`). Not retryable: a worker must
    /// connect first.
    #[error(
        "the database holds no schema perennial, or an empty one: it was never installed; a \
         worker installs it"
    )]
    SchemaMissing,
    /// The chain of the database is a prefix of this build's chain
    /// (`DATABASE_SCHEMA_OLDER_THAN_CLIENT`). Not retryable: an app never
    /// migrates; a worker of this build does.
    #[error("the database schema version {stored} is older than this build requires ({own})")]
    SchemaOlder { stored: i64, own: i64 },
    /// The chain of the database holds a version above this build's newest,
    /// and a row above it has a `min_compatible_version` above this build's
    /// version (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`). Not retryable: only a
    /// newer build works on this database.
    #[error(
        "the database schema version {stored} is newer than this build supports ({own}); the \
         database serves builds of schema version {minimum} and newer"
    )]
    SchemaNewer { stored: i64, own: i64, minimum: i64 },
    /// A stored migration row has another checksum than the text of this build
    /// (`DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT`). Not retryable.
    #[error("schema migration {version} was applied from another text than this build ships")]
    SchemaEdited { version: i64 },
    /// An older release installed the schema, and no migration of this build
    /// starts at its version (`DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`). Not
    /// retryable.
    #[error(
        "an older release installed the schema perennial of this database (schema version \
         {stored}), and this release (schema version {own}) cannot upgrade it. Nothing changed"
    )]
    SchemaHasNoUpgradePath { stored: i64, own: i64 },
    /// The schema holds versions that are not a prefix of this build's chain,
    /// or no chain table (`DATABASE_SCHEMA_NOT_OWN_CHAIN`). Not retryable.
    #[error(
        "the schema perennial exists and does not hold the migration chain of this build: {content}"
    )]
    SchemaNotOwnChain { content: SchemaContent },
    /// A process that does not install waited for the install lock in share
    /// mode for all of `waited`: an install held it. Retryable: the install
    /// ends.
    #[error(
        "an install of the schema held the install lock for the whole wait of {} ms",
        waited.as_millis()
    )]
    InstallLockWaitExpired { waited: std::time::Duration },
    /// The read of the family row or the chain failed. Retryable by its cause.
    #[error("{0}")]
    FamilyReadFailed(FamilyCheckFailure),
    /// The read of the installation id failed. Retryable by its cause.
    #[error("the installation id read failed: {0}")]
    InstallationReadFailed(InstallationQueryFailure),
    /// The installation table holds no row: it was deleted outside Perennial.
    /// Not retryable.
    #[error(
        "the installation id is not recorded: perennial_installation holds no row (deleted \
         outside Perennial)"
    )]
    InstallationNotRecorded,
    /// The main URL reaches no `perennial_installation`: it names another
    /// database than the session URL, on which the install runs, or a
    /// database with no Perennial schema. Not retryable.
    #[error(
        "the database of database_url has no perennial_installation table: database_url names \
         another database than the session URL, or that database holds no Perennial schema"
    )]
    NoInstallationTable,
    /// The session check failed. Retry rule:
    /// [`SessionCheckFailure::is_retryable`].
    #[error("{0}")]
    SessionCheck(SessionCheckFailure),
}

impl ProcessConnectError {
    /// Whether a later connect with the same build and settings can pass.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::ConnectionSettingsUnreadable { .. }
            | Self::ConnectionVariableRefused { .. }
            | Self::SettingsRefusedAfterCheck(_)
            | Self::FamilyRefused(_)
            | Self::NoClientFamily
            | Self::SchemaMissing
            | Self::SchemaOlder { .. }
            | Self::SchemaNewer { .. }
            | Self::SchemaEdited { .. }
            | Self::SchemaHasNoUpgradePath { .. }
            | Self::SchemaNotOwnChain { .. }
            | Self::InstallationNotRecorded
            | Self::NoInstallationTable => false,
            Self::InstallLockWaitExpired { .. } => true,
            Self::SchemaInstall(error) => error.is_retryable(),
            Self::FamilyReadFailed(failure) => is_transient(failure.transience()),
            Self::InstallationReadFailed(failure) => is_transient(failure.transience()),
            Self::SessionCheck(failure) => failure.is_retryable(),
        }
    }
}

/// Whether `transience` may clear. Pure.
const fn is_transient(transience: Transience) -> bool {
    match transience {
        Transience::Transient => true,
        Transience::Permanent => false,
    }
}

/// The connect error of a pool settings refusal. A refusal of a URL or a size
/// is a defect of the check; an unreadable file or variable, or a set libpq
/// variable that the core does not apply, is a refusal of the environment of
/// the process. Pure.
fn settings_error(error: PoolSettingsError) -> ProcessConnectError {
    match error {
        PoolSettingsError::Environment(cause) => {
            ProcessConnectError::ConnectionSettingsUnreadable {
                source: ConnectionSettingsSource::Environment(cause),
            }
        }
        PoolSettingsError::Plan { role, cause } => {
            ProcessConnectError::ConnectionSettingsUnreadable {
                source: ConnectionSettingsSource::Plan { role, cause },
            }
        }
        PoolSettingsError::LibpqVariable { role, cause } => {
            ProcessConnectError::ConnectionVariableRefused { role, cause }
        }
        refused @ (PoolSettingsError::Url { .. } | PoolSettingsError::Sizing { .. }) => {
            ProcessConnectError::SettingsRefusedAfterCheck(refused)
        }
    }
}

/// The connect error of a chain that is not this build's. Pure.
fn chain_error(refusal: ChainRefusal) -> ProcessConnectError {
    match refusal {
        ChainRefusal::Older { stored, own } => ProcessConnectError::SchemaOlder { stored, own },
        ChainRefusal::Newer {
            stored,
            own,
            minimum,
        } => ProcessConnectError::SchemaNewer {
            stored,
            own,
            minimum,
        },
        ChainRefusal::Edited { version, .. } => ProcessConnectError::SchemaEdited { version },
        ChainRefusal::BeforeBaseline { stored, own } => {
            ProcessConnectError::SchemaHasNoUpgradePath { stored, own }
        }
        ChainRefusal::NotOwnChain { content } => ProcessConnectError::SchemaNotOwnChain { content },
    }
}

/// The connect error of a failed family admission. Pure.
pub fn family_error(error: FamilyCheckError) -> ProcessConnectError {
    match error {
        FamilyCheckError::ChainRefused(refusal) => chain_error(refusal),
        FamilyCheckError::Mismatch(mismatch) => ProcessConnectError::FamilyRefused(mismatch),
        FamilyCheckError::NoClientFamily => ProcessConnectError::NoClientFamily,
        FamilyCheckError::SchemaMissing => ProcessConnectError::SchemaMissing,
        FamilyCheckError::InstallLockWaitExpired { waited } => {
            ProcessConnectError::InstallLockWaitExpired { waited }
        }
        FamilyCheckError::ReadFailed(failure) => ProcessConnectError::FamilyReadFailed(failure),
    }
}

/// How a connect that a stop token can end ended.
pub enum ConnectEnd {
    /// The connect ran to its end.
    Connected(Box<ProcessConnection>),
    /// The stop token fired during the connect. The pools that the connect
    /// built are closed (`pools` is what their close found); nothing else
    /// was kept.
    Stopped { pools: CloseOutcome },
}

/// Connects the process `process` of client family `family` with the parsed
/// settings `inputs`: the five steps of the module, in order. Writes only
/// through the install of an installing process (the baseline, its
/// bookkeeping and the family row, under the install lock), and the probe's
/// one NOTIFY. Bounded: each statement by the caller work bound of its pool,
/// the install lock wait of an install by
/// [`crate::broker::migrations::INSTALL_LOCK_WAIT`], the shared install lock
/// wait of a process that does not install by one caller work bound, the
/// probe by [`SESSION_CAPABILITY_TIMEOUT`], for an app three times that.
///
/// The worker builder calls it with [`ConnectingProcess::Worker`] at the
/// worker start, and the app handle with [`ConnectingProcess::App`] at its
/// first operation.
///
/// `stop` ends the connect between two statements, and closes the pools that it
/// built, as a failure does.
///
/// Errors: [`ProcessConnectError`]; the pools are closed.
///
/// # Panics
///
/// When `inputs` were parsed for another pool profile than the process
/// uses, or when the family row holds a value that its table CHECK
/// refuses: defects, not refusals
/// ([`crate::broker::client_family::recorded_family_from`]).
pub async fn connect_until_stopped(
    inputs: &ConnectInputs,
    family: ClientFamily,
    process: ConnectingProcess,
    stop: &CancellationToken,
) -> Result<ConnectEnd, ProcessConnectError> {
    let plan = ProcessPlan::of(process);
    assert_eq!(
        inputs.profile(),
        plan.profile,
        "the settings were parsed for another pool profile than the process connects with"
    );
    let config = inputs.config();
    let core = CoreHandle::open(config, plan.profile, plan.loops).map_err(settings_error)?;
    let log = StatementLog::from_echo(config.echo);
    let listener = listener_of(config, plan);
    let checked = tokio::select! {
        biased;
        () = stop.cancelled() => None,
        found = check_session(&core, config, &listener, plan, log) => Some(found),
    };
    let core = match checked {
        None => {
            return Ok(ConnectEnd::Stopped {
                pools: core.close().await,
            })
        }
        Some(Ok(SessionFound::AsConfigured)) => core,
        Some(Ok(SessionFound::OnAStandby)) => {
            let _closed: CloseOutcome = core.close().await;
            tracing::warn!(
                "the database URL of the app leads to a standby, which takes no LISTEN, so its \
                 sessions cannot be checked; the app reads with statements that have no name, \
                 and the server plans each one again",
            );
            CoreHandle::open(
                &config.without_statement_names(),
                plan.profile,
                plan.loops,
            )
            .map_err(settings_error)?
        }
        Some(Err(error)) => {
            let _closed: CloseOutcome = core.close().await;
            return Err(error);
        }
    };
    finish_connect((core, listener), family, plan, log, stop).await
}

/// Steps 3 to 5 of a connect whose session check ended, on the pools of `core`. Ends and
/// fails as [`connect_until_stopped`], and closes the pools then.
async fn finish_connect(
    (core, listener): (CoreHandle, ProcessListener),
    family: ClientFamily,
    plan: ProcessPlan,
    log: StatementLog,
    stop: &CancellationToken,
) -> Result<ConnectEnd, ProcessConnectError> {
    let ended = tokio::select! {
        biased;
        () = stop.cancelled() => None,
        steps_ended = run_schema_and_installation_steps(&core, family, plan, log) => {
            Some(steps_ended)
        }
    };
    match ended {
        None => Ok(ConnectEnd::Stopped {
            pools: core.close().await,
        }),
        Some(Ok((installation, schema))) => {
            Ok(ConnectEnd::Connected(Box::new(ProcessConnection {
                core,
                listener,
                installation,
                schema,
                log,
            })))
        }
        Some(Err(error)) => {
            let _closed: CloseOutcome = core.close().await;
            Err(error)
        }
    }
}

/// [`connect_until_stopped`] with no stop, for the tests.
#[cfg(any(test, feature = "test-support"))]
pub async fn connect_process(
    inputs: &ConnectInputs,
    family: ClientFamily,
    process: ConnectingProcess,
) -> Result<ProcessConnection, ProcessConnectError> {
    let never_stopped = CancellationToken::new();
    match connect_until_stopped(inputs, family, process, &never_stopped).await? {
        ConnectEnd::Connected(connection) => Ok(*connection),
        ConnectEnd::Stopped { .. } => unreachable!("a token that nobody holds is never cancelled"),
    }
}

/// The listener of a process of `plan` with `config`: on the session URL,
/// with the socket settings of the config and the connect purpose of the
/// pools. Connects to nothing. Pure.
fn listener_of(config: &PostgresConfig, plan: ProcessPlan) -> ProcessListener {
    ProcessListener::on_session_url(
        config.effective_session_database_url(),
        config.socket_settings(),
        plan.profile.connect_purpose(),
    )
}

/// What the session check of a process found, when it does not refuse the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionFound {
    /// The pools of the config can serve: the sessions of the one URL keep their state, or
    /// the main pool uses no statement names.
    AsConfigured,
    /// The one URL leads to a standby, which takes no `LISTEN`: nothing can show whether its
    /// sessions keep their state, so no statement may have a name.
    OnAStandby,
}

/// Step 2 of the connect: the session check of the process, on the listener that
/// `plan` names. `kept` is the listener of the process.
///
/// Errors: [`ProcessConnectError::SessionCheck`], or the settings that the pools
/// refused.
async fn check_session(
    core: &CoreHandle,
    config: &PostgresConfig,
    kept: &ProcessListener,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<SessionFound, ProcessConnectError> {
    let open = core.pools().map_err(settings_error)?;
    let checked = match plan.session {
        SessionUse::CheckedOnTheKeptListener => check_worker_session(&open, kept, log)
            .await
            .map(|()| SessionFound::AsConfigured),
        SessionUse::CheckedOnItsOwnListener => check_app_session(&open, config, plan).await,
    };
    checked.map_err(ProcessConnectError::SessionCheck)
}

/// Step 2, the session check of an app: the LISTEN probe on a listener of its own,
/// which closes when this function ends. The listener connects with the plan of the
/// main pool when the session URL is the URL of that pool.
///
/// The proof that the session URL keeps no session state, or names another database,
/// refuses the app: the LISTEN was accepted, the NOTIFY was sent, and it did not arrive.
/// What another end of the probe means depends on the URLs ([`end_of_unfinished_check`]).
///
/// Bounded: the connection of the main pool by [`CorePool::first_checkout`]; then the
/// LISTEN, the NOTIFY and the wait for it by [`SESSION_CAPABILITY_TIMEOUT`] each, and
/// the probe ends at their sum. When the session URL is the main URL, the LISTEN also
/// has the time to dial each host of the URL. A separate session URL has no such time:
/// the app goes on, and its listener dials each host at its first wait.
///
/// Errors: [`SessionCheckFailure::NotCapable`]; for an app with one URL also the reason
/// why the check did not finish.
async fn check_app_session(
    open: &OpenPools,
    config: &PostgresConfig,
    plan: ProcessPlan,
) -> Result<SessionFound, SessionCheckFailure> {
    let listener = match &config.session_database {
        SessionDatabase::SameAsDatabaseUrl => {
            ProcessListener::on_loaded_plan(Arc::clone(open.main().connect_plan()))
        }
        SessionDatabase::Separate { .. } => listener_of(config, plan),
    };
    check_app_session_on(open, config, &listener).await
}

/// [`check_app_session`] on `listener`, which it starts when the main pool has a
/// connection.
async fn check_app_session_on(
    open: &OpenPools,
    config: &PostgresConfig,
    listener: &ProcessListener,
) -> Result<SessionFound, SessionCheckFailure> {
    match open.main().first_checkout(CheckoutClass::Batch).await {
        // Back to the pool: the NOTIFY of the probe takes it again.
        Ok(connection) => drop(connection),
        Err(cause) => {
            return match &config.session_database {
                SessionDatabase::SameAsDatabaseUrl => {
                    Err(SessionCheckFailure::Notify(StatementFailure::NotSent {
                        statement: SESSION_CHECK_NOTIFY,
                        cause: NotSentCause::Checkout(cause),
                    }))
                }
                // The next step of the connect meets the same fault and names it.
                SessionDatabase::Separate { .. } => Ok(SessionFound::AsConfigured),
            }
        }
    }
    let probe = probe_session_listen_capability(open.main(), listener, SESSION_CAPABILITY_TIMEOUT);
    // One bound for each of the three steps.
    let steps = SESSION_CAPABILITY_TIMEOUT * 3;
    let bound = match &config.session_database {
        SessionDatabase::SameAsDatabaseUrl => {
            steps.saturating_add(open.main().connect_plan().attempt_bound())
        }
        SessionDatabase::Separate { .. } => steps,
    };
    let failure = match tokio::time::timeout(bound, probe).await {
        Ok(Ok(())) => return Ok(SessionFound::AsConfigured),
        Ok(Err(failed)) => SessionCheckFailure::from(failed),
        Err(_elapsed) => SessionCheckFailure::NoAnswer { bound },
    };
    match failure {
        refused @ SessionCheckFailure::NotCapable { .. } => Err(refused),
        unfinished @ (SessionCheckFailure::PoolSettings(_)
        | SessionCheckFailure::SessionPool(_)
        | SessionCheckFailure::Subscribe(_)
        | SessionCheckFailure::Notify(_)
        | SessionCheckFailure::Interrupted(_)
        | SessionCheckFailure::NoAnswer { .. }) => end_of_unfinished_check(config, unfinished),
    }
}

/// What the session check of an app means that ended with `failure` and proved nothing.
///
/// With one URL the main pool prepares its statements by name, and only this check says that
/// its sessions keep them. So the connect fails, and the next call checks again. A standby
/// never lets the check finish: an app whose URL allows one (`target_session_attrs=any`)
/// reads there without names.
///
/// With a separate session URL the main pool uses no names. The app goes on, and its waits
/// poll until their listener connects.
///
/// Errors: `failure`, for an app with one URL.
fn end_of_unfinished_check(
    config: &PostgresConfig,
    failure: SessionCheckFailure,
) -> Result<SessionFound, SessionCheckFailure> {
    match &config.session_database {
        SessionDatabase::SameAsDatabaseUrl if listens_on_a_standby(&failure) => {
            Ok(SessionFound::OnAStandby)
        }
        SessionDatabase::SameAsDatabaseUrl => Err(failure),
        SessionDatabase::Separate { .. } => {
            tracing::warn!(
                error = %failure,
                "the session URL of the app could not be checked ({failure}); the app goes on, \
                 and its waits poll until their listener connects",
            );
            Ok(SessionFound::AsConfigured)
        }
    }
}

/// Whether the server refused the `LISTEN` of the check because it takes no writes
/// (`25006`). Pure.
fn listens_on_a_standby(failure: &SessionCheckFailure) -> bool {
    match failure {
        SessionCheckFailure::Subscribe(ListenError::Subscribe(SubscribeError::StartFailed {
            cause,
        })) => match cause.as_ref() {
            ListenerStartFailure::Listen(error) => {
                error.code() == Some(&SqlState::READ_ONLY_SQL_TRANSACTION)
            }
            ListenerStartFailure::Connect(_) | ListenerStartFailure::ListenTimedOut { .. } => false,
        },
        SessionCheckFailure::Subscribe(_)
        | SessionCheckFailure::NotCapable { .. }
        | SessionCheckFailure::PoolSettings(_)
        | SessionCheckFailure::SessionPool(_)
        | SessionCheckFailure::Notify(_)
        | SessionCheckFailure::Interrupted(_)
        | SessionCheckFailure::NoAnswer { .. } => false,
    }
}

/// Steps 3 to 5 of the connect on the pools of `core`.
///
/// Errors: the first [`ProcessConnectError`] of a step.
async fn run_schema_and_installation_steps(
    core: &CoreHandle,
    family: ClientFamily,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<(InstallationId, SchemaStepOutcome), ProcessConnectError> {
    let open = core.pools().map_err(settings_error)?;
    let schema = run_schema_step(&open, family, plan, log).await?;
    let installation = read_installation(&open, log).await?;
    Ok((installation, schema))
}

/// Steps 3 and 4: the install of a process that installs, on the
/// session-work pool under the fleet install lock (it admits the family);
/// the family and chain admission of any other, on the main pool.
///
/// Errors: [`ProcessConnectError::SchemaInstall`];
/// [`ProcessConnectError::FamilyRefused`],
/// [`ProcessConnectError::NoClientFamily`],
/// [`ProcessConnectError::SchemaMissing`],
/// [`ProcessConnectError::SchemaOlder`],
/// [`ProcessConnectError::SchemaNewer`],
/// [`ProcessConnectError::SchemaEdited`],
/// [`ProcessConnectError::SchemaHasNoUpgradePath`],
/// [`ProcessConnectError::SchemaNotOwnChain`],
/// [`ProcessConnectError::InstallLockWaitExpired`],
/// [`ProcessConnectError::FamilyReadFailed`].
async fn run_schema_step(
    open: &OpenPools,
    family: ClientFamily,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<SchemaStepOutcome, ProcessConnectError> {
    match plan.schema {
        SchemaStep::Install => {
            let ran = install_schema_on(
                open.pools().session_work(),
                family,
                InstallLockPlan::fleet(),
                log,
            )
            .await
            .map_err(ProcessConnectError::SchemaInstall)?;
            Ok(match ran {
                InstallRan::Migrations => SchemaStepOutcome::Installed,
                InstallRan::NoMigration => SchemaStepOutcome::FoundInstalled,
            })
        }
        SchemaStep::NoInstall => {
            let shipped: ShippedChain = shipped_chain();
            admit_family_on(open.main(), family, &shipped, log)
                .await
                .map_err(family_error)?;
            Ok(SchemaStepOutcome::NotRun)
        }
    }
}

/// Step 5: the installation id, read once on the main pool.
///
/// Errors: [`ProcessConnectError::InstallationReadFailed`],
/// [`ProcessConnectError::InstallationNotRecorded`],
/// [`ProcessConnectError::NoInstallationTable`].
async fn read_installation(
    open: &OpenPools,
    log: StatementLog,
) -> Result<InstallationId, ProcessConnectError> {
    log.log(&READ_INSTALLATION);
    let recorded = read_installation_on(open.main())
        .await
        .map_err(ProcessConnectError::InstallationReadFailed)?;
    match recorded {
        RecordedInstallation::Recorded(id) => Ok(id),
        RecordedInstallation::NotRecorded => Err(ProcessConnectError::InstallationNotRecorded),
        RecordedInstallation::NoInstallationTable => Err(ProcessConnectError::NoInstallationTable),
    }
}

/// Step 2, the session check of a worker on `open` and `listener`:
///
/// 1. the LISTEN probe: a LISTEN on `listener`, a NOTIFY on the main pool,
///    and a wait of at most [`SESSION_CAPABILITY_TIMEOUT`] for it
///    ([`probe_session_listen_capability`]);
/// 2. `SELECT 1` on the session pool when the session URL differs from the
///    main URL. It is a prepared statement, so it follows the probe.
///
/// The probe's subscription is dropped at the end. Writes nothing but the
/// NOTIFY.
///
/// Errors: [`SessionCheckFailure`]: `SessionPool` for the `SELECT 1`;
/// `NotCapable`, `Subscribe`, `Notify`, `Interrupted` for the probe.
pub(crate) async fn check_worker_session(
    open: &OpenPools,
    listener: &ProcessListener,
    log: StatementLog,
) -> Result<(), SessionCheckFailure> {
    probe_session_listen_capability(open.main(), listener, SESSION_CAPABILITY_TIMEOUT)
        .await
        .map_err(SessionCheckFailure::from)?;
    match open.pools().session() {
        SessionPool::SameAsMain => {}
        SessionPool::Separate { pool } => {
            let statement = &SESSION_POOL_CHECK;
            log.log(statement);
            let _selected: u64 = pool
                .execute(
                    CheckoutClass::Batch,
                    &statement.bind().finish(),
                    pool.caller_work_deadline(),
                )
                .await
                .map_err(SessionCheckFailure::SessionPool)?;
        }
    }
    Ok(())
}
