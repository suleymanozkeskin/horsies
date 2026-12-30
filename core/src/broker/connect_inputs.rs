//! The database settings of a process after their check: what its connect starts from.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::pools::main_pool_plan;
use crate::broker::PoolProfile;
use perennial_core_db::db::{
    parse_connection_url, ConnectionEnvironment, PoolRole, PoolSizingError, UrlError,
};
use perennial_core_model::client_settings::app_settings::{DatabaseSettings, SessionConnection};
use perennial_core_model::core::config::idle_close::IdleClose;
use perennial_core_model::core::config::socket::input::TcpUserTimeoutConfig;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::core::PostgresConfigError;
use perennial_core_model::manifest::{PoolIdleClose, PoolRecycle, WholeMicroseconds};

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
