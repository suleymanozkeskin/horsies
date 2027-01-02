//! The settings that an app gives for its database, its telemetry and its creating calls,
//! and the sites of the parts of its configuration.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::check_words::problem::DefinitionSite;
use crate::client_settings::defaults::CLIENT_DEFAULTS;
use crate::core::config::idle_close::IdleClose;
use crate::manifest::DatabaseUrl;
use crate::worker_manifest::MetricsEndpoint;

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

/// A named configuration part and the site of its declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedSite {
    pub name: String,
    pub site: crate::check_words::problem::DefinitionSite,
}

/// The sites of the configuration parts of a client, as it captured them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSites {
    pub database: crate::check_words::problem::DefinitionSite,
    pub worker: crate::check_words::problem::DefinitionSite,
    pub scheduler: crate::check_words::problem::DefinitionSite,
    pub telemetry: crate::check_words::problem::DefinitionSite,
    pub codec: crate::check_words::problem::DefinitionSite,
    pub app_databases: Vec<NamedSite>,
}

impl ConfigSites {
    /// The sites of a client that captured none: every part is
    /// [`perennial_core::check::DefinitionSite::NotCaptured`]. Pure.
    pub fn not_captured() -> Self {
        Self {
            database: crate::check_words::problem::DefinitionSite::NotCaptured,
            worker: crate::check_words::problem::DefinitionSite::NotCaptured,
            scheduler: crate::check_words::problem::DefinitionSite::NotCaptured,
            telemetry: crate::check_words::problem::DefinitionSite::NotCaptured,
            codec: crate::check_words::problem::DefinitionSite::NotCaptured,
            app_databases: Vec::new(),
        }
    }

    /// The site of the app database named `name`, or not captured when the
    /// client gave none. Pure.
    pub fn app_database(&self, name: &str) -> crate::check_words::problem::DefinitionSite {
        self.app_databases
            .iter()
            .find(|entry| entry.name == name)
            .map_or(
                crate::check_words::problem::DefinitionSite::NotCaptured,
                |entry| entry.site.clone(),
            )
    }
}
