//! The configuration of a client, as the core holds it.
//!
//! A client gives its v9 `Config` as boundary data ([`ClientConfigData`]).
//! The check ([`crate::check`]) turns it into a [`ClientConfig`]: the database
//! settings parsed once ([`ConnectInputs`]), so a refused URL or pool size never
//! reaches a connect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::time::Duration;

use crate::broker::pools::main_pool_plan;
use crate::broker::PoolProfile;
use crate::client::defaults::CLIENT_DEFAULTS;
use crate::client::give_up::GiveUpAfter;
use crate::client::worker_settings::{SchedulerSettings, WorkerSettings};
use crate::core::config::app_databases::{AppDatabaseManifest, AppDatabasesManifest};
use crate::core::config::socket::input::TcpUserTimeoutConfig;
use crate::core::PostgresConfig;
use crate::core::PostgresConfigError;
use crate::db::{
    parse_connection_url, ConnectionEnvironment, IdleClose, PoolRole, PoolSizingError, UrlError,
};
use crate::manifest::{DatabaseUrl, PoolIdleClose, PoolRecycle, WholeMicroseconds};
use crate::process_exit::ProcessExit;
use crate::worker::from_manifest::AppCodec;
use crate::worker_manifest::{MetricsEndpoint, WorkerManifest};

/// The most bytes of the OTLP trace endpoint of the telemetry settings.
pub const OTLP_ENDPOINT_MAXIMUM_BYTES: usize = 2_048;

/// Whether the client creates runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendsAndStarts {
    /// `send`, `start` and the other creating calls run.
    Allowed,
    /// The creating calls answer `DeployError(SENDS_AND_STARTS_TURNED_OFF)`.
    TurnedOff,
}

/// Whether the client has a worker (v9 `Config.worker`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerChoice {
    /// `serve` answers `InvalidCall(WORKER_CONFIG_MISSING)`.
    NoWorker,
    /// The worker that `serve` runs. The check builds its manifest.
    Worker(Box<WorkerSettings>),
}

/// The worker of a checked client: the manifest that the check built of
/// its settings, once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckedWorker {
    /// `serve` answers `InvalidCall(WORKER_CONFIG_MISSING)`.
    NoWorker,
    /// The manifest of the worker that `serve` runs.
    Worker(Box<WorkerManifest>),
}

/// The format of the log lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// Why a text is not an OTLP trace endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OtlpEndpointRefused {
    /// The text is empty.
    #[error("an OTLP trace endpoint is at least 1 byte")]
    Empty,
    /// The text is longer than the bound.
    #[error(
        "an OTLP trace endpoint is at most {OTLP_ENDPOINT_MAXIMUM_BYTES} bytes; the text has {given}"
    )]
    AboveMaximum { given: usize },
}

/// The OTLP trace endpoint: 1 to [`OTLP_ENDPOINT_MAXIMUM_BYTES`] bytes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OtlpEndpointText(String);

impl OtlpEndpointText {
    /// The endpoint `text`.
    ///
    /// Errors: [`OtlpEndpointRefused`] for an empty text or a text above the
    /// bound.
    pub fn new(text: String) -> Result<Self, OtlpEndpointRefused> {
        match text.len() {
            0 => Err(OtlpEndpointRefused::Empty),
            given if given > OTLP_ENDPOINT_MAXIMUM_BYTES => {
                Err(OtlpEndpointRefused::AboveMaximum { given })
            }
            _ => Ok(Self(text)),
        }
    }

    /// The endpoint text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OtlpEndpointText {
    type Error = OtlpEndpointRefused;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<OtlpEndpointText> for String {
    fn from(endpoint: OtlpEndpointText) -> Self {
        endpoint.0
    }
}

impl crate::manifest_schema::ManifestValue for OtlpEndpointText {
    const VALUE_TYPE: crate::manifest_schema::ValueType = crate::manifest_schema::ValueType::Str;
}

/// Where traces go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OtlpEndpoint {
    /// No trace export.
    Off,
    /// Traces go to this endpoint.
    Endpoint(OtlpEndpointText),
}

/// The v9 `Telemetry`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetrySettings {
    pub logs: LogFormat,
    pub metrics: MetricsEndpoint,
    pub otlp_trace: OtlpEndpoint,
}

/// Where the statements that need a session connect (advisory locks, the
/// notices, the schema work).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionConnection {
    /// No transaction pooler sits in front of the database: the session
    /// statements use the database URL.
    SameAsDatabaseUrl,
    /// A transaction pooler sits in front of the database; the database URL
    /// is the pooler, and this is a session-mode URL (v9
    /// `Database.pooler_session_url`).
    PoolerSessionUrl(DatabaseUrl),
}

/// The v9 `Database` of a client, as boundary data. [`ConnectInputs::parse`]
/// checks it; a client holds no rule of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseSettings {
    /// The database URL (with a pooler: the pooler URL). Build it with
    /// [`crate::manifest::core_database_url`].
    pub url: DatabaseUrl,
    pub session: SessionConnection,
    /// The connections that the pool of the client keeps.
    pub pool_size: u32,
    /// The longest a call waits for a free connection: whole microseconds.
    pub acquire_timeout: Duration,
    /// The age after which a connection is replaced at its next checkout:
    /// whole microseconds.
    pub recycle_after: Duration,
    /// When a pool closes a connection that no call takes: whole
    /// microseconds.
    pub close_idle_after: IdleClose,
    /// How long sent data may stay unacknowledged before the kernel closes
    /// the connection: whole microseconds.
    pub tcp_user_timeout: Duration,
    /// Whether the broker logs each core statement it runs on the
    /// `perennial.sql` logger (`PostgresConfig::echo`). Default: off.
    pub log_statements: bool,
}

impl DatabaseSettings {
    /// The settings of v9 `Database(url)`: every other value is its default
    /// ([`CLIENT_DEFAULTS`]).
    pub fn with_defaults(url: DatabaseUrl) -> DatabaseSettings {
        let defaults = CLIENT_DEFAULTS.database;
        DatabaseSettings {
            url,
            session: SessionConnection::SameAsDatabaseUrl,
            pool_size: defaults.pool_size,
            acquire_timeout: defaults.acquire_timeout,
            recycle_after: defaults.recycle_after,
            close_idle_after: IdleClose::After(defaults.close_idle_after),
            tcp_user_timeout: defaults.tcp_user_timeout,
            log_statements: false,
        }
    }
}

/// A length of time of [`DatabaseSettings`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseDurationField {
    AcquireTimeout,
    RecycleAfter,
    CloseIdleAfter,
    TcpUserTimeout,
}

impl DatabaseDurationField {
    /// The argument name of v9 `Database`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::AcquireTimeout => "acquire_timeout",
            Self::RecycleAfter => "recycle_after",
            Self::CloseIdleAfter => "close_idle_after",
            Self::TcpUserTimeout => "tcp_user_timeout",
        }
    }
}

/// Why a length of time of [`DatabaseSettings`] has no form in the settings
/// of the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DurationSettingRefused {
    /// The length has a part below a microsecond.
    #[error("it has a part below a microsecond")]
    NotWholeUnits,
    /// The length in microseconds is above its bound.
    #[error("it is above {maximum} microseconds")]
    AboveMaximum { maximum: u64 },
    /// The length is zero: no call could get a connection.
    #[error("it is not above zero")]
    NotAboveZero,
}

/// A named configuration part and the site of its declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedSite {
    pub name: String,
    pub site: crate::check::DefinitionSite,
}

/// The sites of the configuration parts of a client, as it captured them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSites {
    pub database: crate::check::DefinitionSite,
    pub worker: crate::check::DefinitionSite,
    pub scheduler: crate::check::DefinitionSite,
    pub telemetry: crate::check::DefinitionSite,
    pub codec: crate::check::DefinitionSite,
    pub app_databases: Vec<NamedSite>,
}

impl ConfigSites {
    /// The sites of a client that captured none: every part is
    /// [`crate::check::DefinitionSite::NotCaptured`]. Pure.
    pub fn not_captured() -> Self {
        Self {
            database: crate::check::DefinitionSite::NotCaptured,
            worker: crate::check::DefinitionSite::NotCaptured,
            scheduler: crate::check::DefinitionSite::NotCaptured,
            telemetry: crate::check::DefinitionSite::NotCaptured,
            codec: crate::check::DefinitionSite::NotCaptured,
            app_databases: Vec::new(),
        }
    }

    /// The site of the app database named `name`, or not captured when the
    /// client gave none. Pure.
    pub fn app_database(&self, name: &str) -> crate::check::DefinitionSite {
        self.app_databases
            .iter()
            .find(|entry| entry.name == name)
            .map_or(crate::check::DefinitionSite::NotCaptured, |entry| {
                entry.site.clone()
            })
    }
}

/// The v9 `Config` of a client, as boundary data. A client builds it; the
/// check parses it.
pub struct ClientConfigData {
    pub database: DatabaseSettings,
    /// The app databases by name, as the client declares them: a name of any
    /// text, a URL of any text and any number of entries. The check parses
    /// them.
    pub app_databases: BTreeMap<String, AppDatabaseManifest>,
    pub worker: WorkerChoice,
    /// Read when the config has a worker: a process with no worker runs no
    /// scheduler.
    pub scheduler: SchedulerSettings,
    pub telemetry: TelemetrySettings,
    pub codec: AppCodec,
    pub sends_and_starts: SendsAndStarts,
    /// How a self-stopping worker of this client ends its process. Default:
    /// [`ProcessExit::Standard`].
    pub process_exit: ProcessExit,
    /// How long one app call works on its retries and repairs before it
    /// answers with what it has. Default: [`GiveUpAfter::default`] (5 s).
    pub give_up_after: GiveUpAfter,
    /// The sites of the configuration parts.
    pub sites: ConfigSites,
}

/// Why the database settings are refused. The same settings are refused
/// again: a check refuses them before any connect.
#[derive(Debug, thiserror::Error)]
pub enum ConnectInputsRefused {
    /// A rule of the config (a pool field, a pooler setting, a socket setting).
    #[error("the database settings are refused: {0}")]
    Config(PostgresConfigError),
    /// The statement layer refuses the URL of a pool.
    #[error("the URL of the {role} pool is refused: {cause}")]
    Url { role: PoolRole, cause: UrlError },
    /// `pool_size + max_overflow` cannot carry the pool.
    #[error("the size of the {role} pool is refused: {cause}")]
    Sizing {
        role: PoolRole,
        cause: PoolSizingError,
    },
    /// A length of time has no form in the settings of the pool.
    #[error("the {} of the database settings is refused: {cause}", .field.name())]
    Duration {
        field: DatabaseDurationField,
        cause: DurationSettingRefused,
    },
}

/// `duration` in whole microseconds, as 64 bits. Pure.
///
/// Errors: [`DurationSettingRefused::NotWholeUnits`] for a part below one
/// microsecond; [`DurationSettingRefused::AboveMaximum`] above `u64::MAX`
/// microseconds.
fn whole_micros_u64(
    duration: Duration,
    field: DatabaseDurationField,
) -> Result<u64, ConnectInputsRefused> {
    let refuse = |cause| ConnectInputsRefused::Duration { field, cause };
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return Err(refuse(DurationSettingRefused::NotWholeUnits));
    }
    u64::try_from(duration.as_micros())
        .map_err(|_above| refuse(DurationSettingRefused::AboveMaximum { maximum: u64::MAX }))
}

/// The broker config of `settings`: the values of v9 `Database` on the
/// defaults of a config with that URL and session connection.
///
/// Errors: [`ConnectInputsRefused::Duration`] for a length of time with no
/// form in the config, and for an `acquire_timeout` of zero. Pure.
fn postgres_config_of(settings: &DatabaseSettings) -> Result<PostgresConfig, ConnectInputsRefused> {
    let url = settings.url.expose().to_owned();
    let mut config = match &settings.session {
        SessionConnection::SameAsDatabaseUrl => PostgresConfig::from_database_url(url),
        SessionConnection::PoolerSessionUrl(session) => {
            PostgresConfig::from_pgbouncer_urls(url, session.expose().to_owned())
        }
    };
    config.pool_size = settings.pool_size;
    if settings.acquire_timeout.is_zero() {
        return Err(ConnectInputsRefused::Duration {
            field: DatabaseDurationField::AcquireTimeout,
            cause: DurationSettingRefused::NotAboveZero,
        });
    }
    config.pool_timeout = WholeMicroseconds::from_micros(whole_micros_u64(
        settings.acquire_timeout,
        DatabaseDurationField::AcquireTimeout,
    )?);
    config.pool_recycle = PoolRecycle::after_micros(whole_micros_u64(
        settings.recycle_after,
        DatabaseDurationField::RecycleAfter,
    )?);
    config.pool_idle_close = match settings.close_idle_after {
        IdleClose::Never => PoolIdleClose::Never,
        IdleClose::After(wait) => PoolIdleClose::after_micros(whole_micros_u64(
            wait,
            DatabaseDurationField::CloseIdleAfter,
        )?),
    };
    config.tcp_user_timeout = TcpUserTimeoutConfig::After {
        microseconds: whole_micros_u64(
            settings.tcp_user_timeout,
            DatabaseDurationField::TcpUserTimeout,
        )?,
    };
    config.echo = settings.log_statements;
    Ok(config)
}

/// The database settings of a client that passed every check that needs no
/// file and no connection. Only [`ConnectInputs::parse`] builds one.
#[derive(Debug, Clone)]
pub struct ConnectInputs {
    config: PostgresConfig,
    profile: PoolProfile,
}

impl ConnectInputs {
    /// Parses the database settings of a client for the pools of `profile`:
    /// the forms of its lengths of time, the rules of the config, the syntax
    /// of its URLs and the size of its pools. Reads no file and no environment
    /// variable; the files and the password are read at the connect.
    ///
    /// Errors: [`ConnectInputsRefused`], the first refusal. Pure.
    pub fn parse(
        settings: &DatabaseSettings,
        profile: PoolProfile,
    ) -> Result<ConnectInputs, ConnectInputsRefused> {
        Self::parse_config(postgres_config_of(settings)?, profile)
    }

    /// Parses `config` for the pools of `profile`: the rules of the config, the
    /// syntax of its URLs and the size of its pools.
    ///
    /// Errors: [`ConnectInputsRefused`], the first refusal. Pure.
    pub(crate) fn parse_config(
        config: PostgresConfig,
        profile: PoolProfile,
    ) -> Result<ConnectInputs, ConnectInputsRefused> {
        config.validate().map_err(ConnectInputsRefused::Config)?;
        let environment = ConnectionEnvironment::isolated();
        parse_connection_url(&config.database_url, &environment).map_err(|cause| {
            ConnectInputsRefused::Url {
                role: PoolRole::Main,
                cause,
            }
        })?;
        let session_url = config.effective_session_database_url();
        parse_connection_url(session_url, &environment).map_err(|cause| {
            ConnectInputsRefused::Url {
                role: PoolRole::Session,
                cause,
            }
        })?;
        main_pool_plan(&config, profile).map_err(|cause| ConnectInputsRefused::Sizing {
            role: PoolRole::Main,
            cause,
        })?;
        Ok(ConnectInputs { config, profile })
    }

    /// The parsed config.
    pub(crate) fn config(&self) -> &PostgresConfig {
        &self.config
    }

    /// The pool profile that the settings were checked for.
    pub fn profile(&self) -> PoolProfile {
        self.profile
    }
}

/// The configuration of a client after the check: frozen after create.
pub struct ClientConfig {
    pub(crate) connect: ConnectInputs,
    pub(crate) app_databases: AppDatabasesManifest,
    pub(crate) worker: CheckedWorker,
    pub(crate) telemetry: TelemetrySettings,
    pub(crate) codec: AppCodec,
    pub(crate) sends_and_starts: SendsAndStarts,
    pub(crate) process_exit: ProcessExit,
    pub(crate) give_up_after: GiveUpAfter,
}

impl ClientConfig {
    /// The configuration of `data` with its database settings parsed as
    /// `connect`, its app databases parsed as `app_databases` and its worker
    /// built as `worker`.
    pub(crate) fn of_checked(
        data: ClientConfigData,
        connect: ConnectInputs,
        app_databases: AppDatabasesManifest,
        worker: CheckedWorker,
    ) -> ClientConfig {
        ClientConfig {
            connect,
            app_databases,
            worker,
            telemetry: data.telemetry,
            codec: data.codec,
            sends_and_starts: data.sends_and_starts,
            process_exit: data.process_exit,
            give_up_after: data.give_up_after,
        }
    }

    /// How long one app call works on its retries and repairs.
    pub fn give_up_after(&self) -> GiveUpAfter {
        self.give_up_after
    }

    /// The parsed database settings.
    pub fn connect(&self) -> &ConnectInputs {
        &self.connect
    }

    /// Whether the creating calls run.
    pub fn sends_and_starts(&self) -> SendsAndStarts {
        self.sends_and_starts
    }

    /// How a self-stopping worker of this client ends its process.
    pub fn process_exit(&self) -> &ProcessExit {
        &self.process_exit
    }

    /// Whether the client has a worker, with the manifest of its worker.
    pub(crate) fn worker(&self) -> &CheckedWorker {
        &self.worker
    }
}
