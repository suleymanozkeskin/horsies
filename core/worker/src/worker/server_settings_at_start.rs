//! The settings of the server at the start of a worker: a warning for each one that `check
//! --live` gives a problem or a finding for and that a worker feels.
//!
//! - `idle_in_transaction_session_timeout`: a frozen worker holds its locks until this timeout
//!   ends its transaction. A server with no timeout, or with one that is not below the wake-up
//!   time limit, gets a warning.
//! - The planner settings behind a transaction pooler: without them a claim can be slower.
//!
//! It also warns of a server that is not local and that no connection verifies, from the URLs
//! alone.
//!
//! It refuses nothing: the operator of the server and of the pooler sets the values.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_db::db::CorePool;
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;
use perennial_core_model::check_words::problem::{NoSourceCause, ProblemLocation};
use perennial_core_model::check_words::report::format_warning_line;
use perennial_core_model::core::config::app_databases::AppDatabases;
use perennial_core_model::core::config::broker::PostgresConfig;
use perennial_core_operations::client_calls::idle_timeout::idle_timeout_problem;
use perennial_core_operations::client_calls::planner_settings::planner_settings_problem;
use perennial_core_operations::client_calls::server_identity::{
    server_identity_problem, unverified_servers,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::server_settings::{
    read_server_settings, IdleTimeoutFinding, ServerSettings,
};

/// What the start of a worker logged about the settings of its server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServerSettingsAtStart {
    /// One warning for each text, none when a worker can run with every value: the line of the
    /// problem that the live check gives, and its remedy.
    Read { warnings: Vec<String> },
    /// A warning that the settings could not be read.
    NotRead(String),
}

/// The warnings of `settings` for a worker with `wake_up_time_limit`. Pure.
fn warnings_of(settings: &ServerSettings, wake_up_time_limit: WakeUpTimeLimit) -> Vec<String> {
    let idle =
        IdleTimeoutFinding::of(settings.idle_timeout, wake_up_time_limit).map(idle_timeout_problem);
    let planner = match settings.core_settings.lacking_for_the_planner() {
        [] => None,
        lacking => Some(planner_settings_problem(lacking)),
    };
    idle.iter()
        .chain(&planner)
        .map(format_warning_line)
        .collect()
}

/// Logs a warning for each URL of the worker whose server is not local and is not verified:
/// the line of the finding that the live check gives, and its remedy. Reads the URLs only,
/// and refuses nothing. Returns what it logged.
pub(crate) fn log_unverified_servers_at_start(
    database: &PostgresConfig,
    app_databases: &AppDatabases,
) -> Vec<String> {
    let not_captured = || ProblemLocation::no_source(NoSourceCause::NotCaptured);
    let warnings: Vec<String> = unverified_servers(database, app_databases)
        .iter()
        .map(|server| format_warning_line(&server_identity_problem(server, not_captured())))
        .collect();
    for text in &warnings {
        tracing::warn!("{text}");
    }
    warnings
}

/// Reads the settings on `main`, the main pool of the connected worker process, and logs a
/// warning for each one that a worker feels. Writes nothing; never refuses: settings that
/// cannot be read are a warning. Returns what it logged.
pub(crate) async fn log_server_settings_at_start(
    main: &CorePool,
    log: StatementLog,
    wake_up_time_limit: WakeUpTimeLimit,
) -> ServerSettingsAtStart {
    match read_server_settings(main, log).await {
        Ok(settings) => {
            let warnings = warnings_of(&settings, wake_up_time_limit);
            for text in &warnings {
                tracing::warn!("{text}");
            }
            ServerSettingsAtStart::Read { warnings }
        }
        Err(error) => {
            let text = format!("the settings of the server could not be read: {error}");
            tracing::warn!("{text}");
            ServerSettingsAtStart::NotRead(text)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_db::db::{CoreSettings, OtherSetting};
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    const LIMIT: Duration = Duration::from_secs(60);

    #[test]
    fn a_start_warns_of_a_remote_server_that_no_connection_verifies() {
        let logged = |url: &str| {
            log_unverified_servers_at_start(
                &PostgresConfig::from_database_url(url),
                &AppDatabases::none(),
            )
        };
        assert_eq!(logged("postgresql://u@localhost/d"), Vec::<String>::new());
        assert_eq!(
            logged("postgresql://u@db.example.com/d?sslmode=verify-full"),
            Vec::<String>::new()
        );
        let warnings = logged("postgresql://u@db.example.com/d");
        let [warning] = warnings.as_slice() else {
            panic!("one warning, not {warnings:?}");
        };
        assert!(
            warning.starts_with(
                "[FINDING] DATABASE_SERVER_IDENTITY_NOT_VERIFIED (database URL): "
            ),
            "{warning}"
        );
        assert!(warning.contains("sslmode=prefer"), "{warning}");
    }

    /// What a start logs on the database of `fx` when its sessions have `timeout`.
    async fn logged_with(fx: &TaskSendFixture, timeout: &str) -> ServerSettingsAtStart {
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        client
            .batch_execute(&format!(
                "DO $do$ BEGIN EXECUTE format( \
                     'ALTER DATABASE %I SET idle_in_transaction_session_timeout = %L', \
                     current_database(), '{timeout}'); END $do$"
            ))
            .await
            .expect("set the timeout of the database");
        // The timeout of a database holds for the sessions that start after the change.
        let fresh = session_core_pool_for_test_url(fx.pool.url(), 1);
        log_server_settings_at_start(&fresh, StatementLog::Off, WakeUpTimeLimit::OfWorker(LIMIT))
            .await
    }

    #[tokio::test]
    async fn a_start_warns_of_a_timeout_that_is_off_or_not_below_the_wake_up_time_limit() {
        let fx = TaskSendFixture::new().await;
        assert_eq!(
            logged_with(&fx, "0").await,
            ServerSettingsAtStart::Read {
                warnings: vec!["[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): \
                 idle_in_transaction_session_timeout is 0: a frozen client holds its locks. \
                 Fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up \
                 time limit."
                    .to_owned()]
            }
        );
        assert_eq!(
            logged_with(&fx, "60s").await,
            ServerSettingsAtStart::Read {
                warnings: vec![
                    "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT (server): \
                 idle_in_transaction_session_timeout is 60s; the wake-up time limit is 60s. \
                 Fix: Set `idle_in_transaction_session_timeout` of the server below the wake-up \
                 time limit."
                        .to_owned()
                ]
            }
        );
    }

    #[tokio::test]
    async fn a_start_logs_nothing_for_a_timeout_below_the_wake_up_time_limit() {
        let fx = TaskSendFixture::new().await;
        assert_eq!(
            logged_with(&fx, "30s").await,
            ServerSettingsAtStart::Read { warnings: vec![] }
        );
    }

    /// A worker behind a pooler without the planner settings logs the finding of the live
    /// check, beside the warning of the idle timeout.
    #[tokio::test]
    async fn a_start_warns_of_a_pooled_session_without_the_planner_settings() {
        let fx = TaskSendFixture::new().await;
        let pool = session_core_pool_for_test_url(fx.pool.url(), 1);
        let read = read_server_settings(&pool, StatementLog::Off)
            .await
            .expect("the settings of the server");
        let jit = OtherSetting {
            name: "jit",
            value: "on".to_owned(),
            source: "default".to_owned(),
        };
        let settings = ServerSettings {
            idle_timeout: Duration::from_secs(30),
            core_settings: CoreSettings::Lacking([jit].into()),
            ..read
        };
        let warnings = warnings_of(&settings, WakeUpTimeLimit::OfWorker(LIMIT));
        let [warning] = warnings.as_slice() else {
            panic!("one warning, not {warnings:?}");
        };
        assert!(
            warning.starts_with("[FINDING] POOLED_SESSION_LACKS_PLANNER_SETTINGS (server): "),
            "{warning}"
        );
        assert!(warning.contains("jit = on (default)"), "{warning}");
    }
}
