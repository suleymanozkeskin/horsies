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

use crate::broker::pools::main_pool_plan;
use crate::broker::PoolProfile;
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::PostgresConfig;
use crate::core::PostgresConfigError;
use crate::db::{parse_connection_url, ConnectionEnvironment, PoolRole, PoolSizingError, UrlError};
use crate::worker::from_manifest::AppCodec;
use crate::worker_manifest::{SchedulerChoice, WorkerManifest};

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

/// Whether the client has a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerChoice {
    /// `serve` answers `InvalidCall(WORKER_CONFIG_MISSING)`.
    NoWorker,
    /// The worker profile that `serve` runs.
    Worker(Box<WorkerManifest>),
}

/// The format of the log lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// The port of the Prometheus metrics endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricsPort {
    /// No endpoint.
    Off,
    /// The endpoint listens on localhost at this port.
    Port(std::num::NonZeroU16),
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
#[derive(Debug, Clone, PartialEq, Eq)]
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
    pub metrics: MetricsPort,
    pub otlp_trace: OtlpEndpoint,
}

/// The v9 `Config` of a client, as boundary data. A client builds it; the
/// check parses it.
pub struct ClientConfigData {
    pub database: PostgresConfig,
    pub app_databases: AppDatabasesManifest,
    pub worker: WorkerChoice,
    pub scheduler: SchedulerChoice,
    pub telemetry: TelemetrySettings,
    pub codec: AppCodec,
    pub sends_and_starts: SendsAndStarts,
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
}

/// The database settings of a client that passed every check that needs no
/// file and no connection. Only [`ConnectInputs::parse`] builds one.
#[derive(Debug, Clone)]
pub struct ConnectInputs {
    config: PostgresConfig,
    profile: PoolProfile,
}

impl ConnectInputs {
    /// Parses `config` for the pools of `profile`: the rules of the config, the
    /// syntax of its URLs and the size of its pools. Reads no file and no
    /// environment variable; the files and the password are read at the
    /// connect.
    ///
    /// Errors: [`ConnectInputsRefused`], the first refusal. Pure.
    pub fn parse(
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
    pub fn config(&self) -> &PostgresConfig {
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
    pub(crate) worker: WorkerChoice,
    pub(crate) scheduler: SchedulerChoice,
    pub(crate) telemetry: TelemetrySettings,
    pub(crate) codec: AppCodec,
    pub(crate) sends_and_starts: SendsAndStarts,
}

impl ClientConfig {
    /// The configuration of `data` with its database settings parsed as
    /// `connect`.
    pub(crate) fn of_checked(data: ClientConfigData, connect: ConnectInputs) -> ClientConfig {
        ClientConfig {
            connect,
            app_databases: data.app_databases,
            worker: data.worker,
            scheduler: data.scheduler,
            telemetry: data.telemetry,
            codec: data.codec,
            sends_and_starts: data.sends_and_starts,
        }
    }

    /// The parsed database settings.
    pub fn connect(&self) -> &ConnectInputs {
        &self.connect
    }

    /// Whether the creating calls run.
    pub fn sends_and_starts(&self) -> SendsAndStarts {
        self.sends_and_starts
    }

    /// Whether the client has a worker.
    pub fn worker(&self) -> &WorkerChoice {
        &self.worker
    }
}
