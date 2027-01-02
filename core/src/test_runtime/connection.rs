//! One direct connection of a test runtime (the schema work: the install,
//! the clock install, the drop), with its driver as a task of the current
//! runtime.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::task::JoinHandle;
use tokio_postgres::Client;

use perennial_core_db::db::{
    open_connection, parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionEnvironment,
};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

/// Why a connection plan or a connection did not come. The text names the
/// step and the cause.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConnectionRefused {
    /// The URL or the connection environment does not read: no connection was
    /// tried.
    #[error("the test database connection settings failed at {step}: {cause}")]
    SettingsUnreadable { step: &'static str, cause: String },
    /// A libpq variable is set that the core does not apply: no connection was
    /// tried. The cause names the variable and what to do.
    #[error("the test database connection does not open: {cause}")]
    VariableRefused { cause: String },
    /// The server did not accept the connection.
    #[error("the test database connection failed: {cause}")]
    ConnectFailed { cause: String },
}

/// The connection plan for `url`: the process environment, the default
/// socket settings, writes.
///
/// Errors: [`ConnectionRefused`] for a URL the statement layer refuses or a
/// plan that does not load.
pub(crate) fn plan_of(url: &str) -> Result<ConnectPlan, ConnectionRefused> {
    let environment = ConnectionEnvironment::capture().map_err(|error| {
        ConnectionRefused::SettingsUnreadable {
            step: "read the connection environment",
            cause: error.to_string(),
        }
    })?;
    let settings = parse_connection_url(url, &environment).map_err(|error| {
        let cause = error.to_string();
        match error.names_a_variable() {
            true => ConnectionRefused::VariableRefused { cause },
            false => ConnectionRefused::SettingsUnreadable {
                step: "read the database URL",
                cause,
            },
        }
    })?;
    ConnectPlan::load(
        &settings,
        &environment,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .map_err(|error| ConnectionRefused::SettingsUnreadable {
        step: "load the connection plan",
        cause: error.to_string(),
    })
}

/// A connection whose driver task ends with the value.
pub(crate) struct DirectConnection {
    client: Client,
    driver: JoinHandle<()>,
}

impl DirectConnection {
    /// Opens one connection with `plan`.
    ///
    /// Errors: [`ConnectionRefused`].
    pub(crate) async fn open(plan: &ConnectPlan) -> Result<Self, ConnectionRefused> {
        let (client, connection) =
            open_connection(plan)
                .await
                .map_err(|error| ConnectionRefused::ConnectFailed {
                    cause: error.to_string(),
                })?;
        let driver = tokio::spawn(async move {
            // The end of the connection is seen by the next statement.
            let _ended = connection.await;
        });
        Ok(Self { client, driver })
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}

impl Drop for DirectConnection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}
