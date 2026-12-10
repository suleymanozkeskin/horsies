//! The connection of one process to its horsies database: the steps that a
//! worker parent and an app handle run once, before their first operation.
//!
//! [`connect_process`] runs, in order, and stops at the first failure:
//!
//! 1. the config check and the core pools ([`CoreHandle`]): no connection
//!    opens;
//! 2. the release line check at the first operation
//!    ([`check_line_at_first_operation`]): reads only; a process that
//!    installs reads on the session-work pool, any other on the main pool;
//! 3. the schema step ([`LineCheckMode`] of the process): the install of the
//!    baseline on the session-work pool ([`install_schema_on`]), which reads
//!    the line again under the install lock, settles this build's line in a
//!    new database, records the client family there and refuses a database
//!    of another family; or, for a process that does not install, no schema
//!    statement;
//! 4. the family admission of a process that does not install: one read of
//!    the family row on the main pool ([`admit_family_on`]); an install has
//!    admitted the family in step 3;
//! 5. the installation id: one read on the main pool;
//! 6. the session check of a worker ([`check_worker_session`]): `SELECT 1`
//!    on a separate session pool, then the LISTEN probe of the session URL
//!    ([`probe_session_listen_capability`]).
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

use crate::broker::client_family::{
    admit_family_on, ClientFamily, FamilyCheckError, FamilyCheckFailure, FamilyMismatch,
    UnknownStoredFamily,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::installation::{
    read_installation_on, InstallationId, InstallationQueryFailure, RecordedInstallation,
    READ_INSTALLATION,
};
use crate::broker::migrations::{
    install_schema_on, InstallLineRule, InstallLockPlan, InstallRan, SchemaInstallError,
};
use crate::broker::pools::{
    CloseOutcome, CoreHandle, OpenPools, PoolProfile, PoolSettingsError, SessionPool,
};
use crate::broker::process_listener::{
    probe_session_listen_capability, ProcessListener, SessionCheckFailure,
    SESSION_CAPABILITY_TIMEOUT,
};
use crate::broker::release_line::{
    check_line_at_first_operation, LineCheckError, LineCheckMode, LineRole, RELEASE_LINE,
};
use crate::core::{PostgresConfig, PostgresConfigError};
use crate::db::{CheckoutClass, LoopWork, Transience, TypedStatement};
use crate::manifest::SchemaMode;

#[cfg(test)]
mod tests;

/// `SELECT 1` on a separate session pool: the first step of the session
/// check of a worker.
static SESSION_POOL_CHECK: TypedStatement =
    TypedStatement::new("session_pool_check", "SELECT 1", &[]);

/// The process that connects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectingProcess {
    /// A worker parent, whose pools carry `loops`: the worker profile pools,
    /// the line rule of a worker, the install of the schema, a listener on
    /// the session URL and the session check.
    Worker { loops: LoopWork },
    /// An app handle of schema mode `schema`: producer pools, the line rule
    /// of every other process, the install only in `MigrateAndValidate`, a
    /// listener on the session URL except in `AssumeInitialized`, and no
    /// session check.
    App { schema: SchemaMode },
}

/// The listener of a process, and whether the connect checks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionUse {
    /// A listener on the session URL, which the session check proves (a
    /// worker: its claim loops wake on notices).
    CheckedListener,
    /// A listener on the session URL, not checked at the connect (an app
    /// handle: its waits subscribe on it).
    Listener,
    /// No listener (`AssumeInitialized`): every subscription is refused.
    NoListener,
}

/// What the kind of a connecting process decides. Only
/// [`ProcessPlan::of`] builds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ProcessPlan {
    profile: PoolProfile,
    loops: LoopWork,
    role: LineRole,
    schema: LineCheckMode,
    session: SessionUse,
}

impl ProcessPlan {
    /// The plan of `process`. Pure.
    const fn of(process: ConnectingProcess) -> ProcessPlan {
        match process {
            ConnectingProcess::Worker { loops } => ProcessPlan {
                profile: PoolProfile::Worker,
                loops,
                role: LineRole::Worker,
                schema: LineCheckMode::Install,
                session: SessionUse::CheckedListener,
            },
            ConnectingProcess::App { schema } => ProcessPlan {
                profile: PoolProfile::Producer,
                loops: LoopWork::NoLoops,
                role: LineRole::Other,
                schema: schema_step_of(schema),
                session: session_use_of(schema),
            },
        }
    }
}

/// The schema step of an app handle of schema mode `mode`: only
/// `MigrateAndValidate` installs. Pure.
pub(crate) const fn schema_step_of(mode: SchemaMode) -> LineCheckMode {
    match mode {
        SchemaMode::MigrateAndValidate => LineCheckMode::Install,
        SchemaMode::ObserveOnly | SchemaMode::AssumeInitialized => LineCheckMode::NoInstall,
    }
}

/// The listener of an app handle of schema mode `mode`: none in
/// `AssumeInitialized`. Pure.
const fn session_use_of(mode: SchemaMode) -> SessionUse {
    match mode {
        SchemaMode::MigrateAndValidate | SchemaMode::ObserveOnly => SessionUse::Listener,
        SchemaMode::AssumeInitialized => SessionUse::NoListener,
    }
}

/// How the schema step of a connect ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemaStepOutcome {
    /// This connect applied the baseline migration to a database with no
    /// horsies schema.
    Installed,
    /// The database held this build's baseline: nothing was migrated (a
    /// missing family row was recorded, a line that no install settled was
    /// settled, and nothing else was written).
    FoundInstalled,
    /// The process does not install: no schema statement ran.
    NotRun,
}

/// A connected process: its core pools, its listener, the installation id
/// of its database and the end of its schema step. Frozen facts but for
/// the pools, which [`ProcessConnection::close`] closes.
pub(crate) struct ProcessConnection {
    core: CoreHandle,
    listener: ProcessListener,
    installation: InstallationId,
    schema: SchemaStepOutcome,
    log: StatementLog,
}

impl ProcessConnection {
    /// The core pools of the process.
    pub(crate) fn core(&self) -> &CoreHandle {
        &self.core
    }

    /// The listener of the process on its session URL (none in
    /// `AssumeInitialized`). It holds the process listener of that URL for
    /// as long as the connection lives.
    pub(crate) fn listener(&self) -> &ProcessListener {
        &self.listener
    }

    /// The installation id that the connect read.
    pub(crate) fn installation(&self) -> InstallationId {
        self.installation
    }

    /// The end of the schema step.
    pub(crate) fn schema(&self) -> SchemaStepOutcome {
        self.schema
    }

    /// The statement log of the config (`echo`).
    pub(crate) fn statement_log(&self) -> StatementLog {
        self.log
    }

    /// Closes the core pools ([`CoreHandle::close`]) and drops the listener.
    pub(crate) async fn close(self) -> CloseOutcome {
        self.core.close().await
    }
}

/// Why a process did not connect: one variant per step and cause. The pools
/// that the connect built are closed. Nothing was written, except by an
/// install that committed before a later step failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ProcessConnectError {
    /// The config was refused before any pool was built. Not retryable.
    #[error("the connection settings are refused: {0}")]
    SettingsRefused(PostgresConfigError),
    /// The core pools could not be built (the connection environment, a
    /// URL, a TLS file, `~/.pgpass`, a pool size). Not retryable.
    #[error("the core pools could not be built: {0}")]
    PoolSettings(PoolSettingsError),
    /// The release line check before any install refused the process or
    /// could not read the line. Retry rule: [`LineCheckError::is_retryable`].
    #[error("{0}")]
    LineCheck(LineCheckError),
    /// The install of the schema failed: the database, its family or the
    /// line read under the install lock refused it, or a statement failed.
    /// Retry rule: [`SchemaInstallError::is_retryable`].
    #[error("{0}")]
    SchemaInstall(SchemaInstallError),
    /// A process that does not install met a database of another family,
    /// or a database with no family row. Not retryable.
    #[error(
        "this database records {}; this is the {} client, which writes only into a database \
         of its own family",
        .0.stored,
        .0.own.as_str()
    )]
    FamilyRefused(FamilyMismatch),
    /// A process that does not install met a family row whose value is not
    /// a family. Not retryable.
    #[error("{0}")]
    UnknownStoredFamily(UnknownStoredFamily),
    /// The read of the family row failed. Retryable by its cause.
    #[error("{0}")]
    FamilyReadFailed(FamilyCheckFailure),
    /// The read of the installation id failed. Retryable by its cause.
    #[error("the installation id read failed: {0}")]
    InstallationReadFailed(InstallationQueryFailure),
    /// The installation table holds no row: it was deleted outside horsies.
    /// Not retryable.
    #[error(
        "the installation id is not recorded: horsies_installation holds no row (deleted \
         outside horsies)"
    )]
    InstallationNotRecorded,
    /// The main URL reaches no `horsies_installation`: it names another
    /// database than the session URL, which the line check and the install
    /// read. Not retryable.
    #[error(
        "the database of database_url has no horsies_installation table: database_url names \
         another database than the session URL, or that database holds no horsies schema"
    )]
    NoInstallationTable,
    /// The session check of a worker failed. Retry rule:
    /// [`SessionCheckFailure::is_retryable`].
    #[error("{0}")]
    SessionCheck(SessionCheckFailure),
}

impl ProcessConnectError {
    /// Whether a later connect with the same build and settings can pass.
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::SettingsRefused(_)
            | Self::PoolSettings(_)
            | Self::FamilyRefused(_)
            | Self::UnknownStoredFamily(_)
            | Self::InstallationNotRecorded
            | Self::NoInstallationTable => false,
            Self::LineCheck(error) => error.is_retryable(),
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

/// The connect error of a failed family admission. Pure.
fn family_error(error: FamilyCheckError) -> ProcessConnectError {
    match error {
        FamilyCheckError::Mismatch(mismatch) => ProcessConnectError::FamilyRefused(mismatch),
        FamilyCheckError::UnknownStoredFamily(unknown) => {
            ProcessConnectError::UnknownStoredFamily(unknown)
        }
        FamilyCheckError::ReadFailed(failure) => ProcessConnectError::FamilyReadFailed(failure),
    }
}

/// Connects the process `process` of client family `family` with `config`:
/// the six steps of the module, in order. Writes only through the install
/// of an installing process (the baseline, its bookkeeping, the family row
/// and the settled line, under the install lock), and the probe's one
/// NOTIFY. Bounded: each statement by the caller work bound of its pool
/// (`pool_timeout_seconds`), the install lock wait by
/// [`crate::broker::migrations::INSTALL_LOCK_WAIT`], the probe by
/// [`SESSION_CAPABILITY_TIMEOUT`].
///
/// The worker builder calls it with [`ConnectingProcess::Worker`] at the
/// worker start, and the app handle with [`ConnectingProcess::App`] at its
/// first operation.
///
/// Errors: [`ProcessConnectError`]; the pools are closed.
pub(crate) async fn connect_process(
    config: &PostgresConfig,
    family: ClientFamily,
    process: ConnectingProcess,
) -> Result<ProcessConnection, ProcessConnectError> {
    let plan = ProcessPlan::of(process);
    config
        .validate()
        .map_err(ProcessConnectError::SettingsRefused)?;
    let core = CoreHandle::open(config, plan.profile, plan.loops)
        .map_err(ProcessConnectError::PoolSettings)?;
    let log = StatementLog::from_echo(config.echo);
    let listener = listener_of(config, plan);
    match run_connect_steps(&core, &listener, family, plan, log).await {
        Ok((installation, schema)) => Ok(ProcessConnection {
            core,
            listener,
            installation,
            schema,
            log,
        }),
        Err(error) => {
            let _closed: CloseOutcome = core.close().await;
            Err(error)
        }
    }
}

/// The listener of a process of `plan` with `config`: on the session URL,
/// with the socket settings of the config and the connect purpose of the
/// pools, or none. Connects to nothing. Pure.
fn listener_of(config: &PostgresConfig, plan: ProcessPlan) -> ProcessListener {
    match plan.session {
        SessionUse::CheckedListener | SessionUse::Listener => ProcessListener::on_session_url(
            config.effective_session_database_url(),
            config.socket_settings(),
            plan.profile.connect_purpose(),
        ),
        SessionUse::NoListener => ProcessListener::without_session_url(),
    }
}

/// Steps 2 to 6 of the connect on the pools of `core`.
///
/// Errors: the first [`ProcessConnectError`] of a step.
async fn run_connect_steps(
    core: &CoreHandle,
    listener: &ProcessListener,
    family: ClientFamily,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<(InstallationId, SchemaStepOutcome), ProcessConnectError> {
    let open = core.pools().map_err(ProcessConnectError::PoolSettings)?;
    check_line(&open, plan, log).await?;
    let schema = run_schema_step(&open, family, plan, log).await?;
    let installation = read_installation(&open, log).await?;
    match plan.session {
        SessionUse::CheckedListener => check_worker_session(&open, listener, log)
            .await
            .map_err(ProcessConnectError::SessionCheck)?,
        SessionUse::Listener | SessionUse::NoListener => {}
    }
    Ok((installation, schema))
}

/// Step 2: the release line check of `plan` on the session-work pool of a
/// process that installs, on the main pool of any other. Reads only.
///
/// Errors: [`ProcessConnectError::LineCheck`].
async fn check_line(
    open: &OpenPools,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<(), ProcessConnectError> {
    let pool = match plan.schema {
        LineCheckMode::Install => open.pools().session_work(),
        LineCheckMode::NoInstall => open.main(),
    };
    check_line_at_first_operation(
        pool,
        RELEASE_LINE,
        plan.role,
        plan.schema,
        InstallLockPlan::fleet(),
        log,
    )
    .await
    .map_err(ProcessConnectError::LineCheck)
}

/// Steps 3 and 4: the install of a process that installs, on the
/// session-work pool under the fleet install lock (it admits the family);
/// the family admission of any other, on the main pool.
///
/// Errors: [`ProcessConnectError::SchemaInstall`];
/// [`ProcessConnectError::FamilyRefused`],
/// [`ProcessConnectError::UnknownStoredFamily`],
/// [`ProcessConnectError::FamilyReadFailed`].
async fn run_schema_step(
    open: &OpenPools,
    family: ClientFamily,
    plan: ProcessPlan,
    log: StatementLog,
) -> Result<SchemaStepOutcome, ProcessConnectError> {
    match plan.schema {
        LineCheckMode::Install => {
            let ran = install_schema_on(
                open.pools().session_work(),
                family,
                InstallLineRule::FirstOperation(plan.role),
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
        LineCheckMode::NoInstall => {
            admit_family_on(open.main(), family, log)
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

/// Step 6, the session check of a worker on `open` and `listener`:
///
/// 1. `SELECT 1` on the session pool when the session URL differs from the
///    main URL (the main pool's first statement ran in an earlier step);
/// 2. the LISTEN probe: a LISTEN on `listener`, a NOTIFY on the main pool,
///    and a wait of at most [`SESSION_CAPABILITY_TIMEOUT`] for it
///    ([`probe_session_listen_capability`]).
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
    probe_session_listen_capability(open.main(), listener, SESSION_CAPABILITY_TIMEOUT)
        .await
        .map_err(SessionCheckFailure::from)
}
