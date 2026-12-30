//! The `idle_in_transaction_session_timeout` of the server at the start of a
//! worker. A frozen worker holds its locks until this timeout ends its
//! transaction, so a server with no timeout, or with one that is not below the
//! wake-up time limit, gets a warning at each start. It refuses nothing: the
//! operator of the server sets the value.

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
use perennial_core_model::check_words::report::format_warning_line;
use perennial_core_operations::client_calls::idle_timeout::idle_timeout_problem;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::server_settings::{
    read_server_settings, IdleTimeoutFinding,
};

/// What the start of a worker logged about the timeout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IdleTimeoutAtStart {
    /// Nothing: a worker can run with the value of the server.
    NothingToSay,
    /// A warning with this text: the line of the problem that the live check
    /// gives, and its remedy.
    Warned(String),
    /// A warning that the setting could not be read.
    NotRead(String),
}

/// Reads the timeout on `main`, the main pool of the connected worker process,
/// and logs a warning when `check --live` gives a problem for it. Writes
/// nothing; never refuses: an unreadable setting is a warning. Returns what it
/// logged.
pub(crate) async fn log_idle_timeout_at_start(
    main: &CorePool,
    log: StatementLog,
    wake_up_time_limit: WakeUpTimeLimit,
) -> IdleTimeoutAtStart {
    let finding = read_server_settings(main, log)
        .await
        .map(|settings| IdleTimeoutFinding::of(settings.idle_timeout, wake_up_time_limit));
    match finding {
        Ok(None) => IdleTimeoutAtStart::NothingToSay,
        Ok(Some(finding)) => {
            let text = format_warning_line(&idle_timeout_problem(finding));
            tracing::warn!("{text}");
            IdleTimeoutAtStart::Warned(text)
        }
        Err(error) => {
            let text = format!(
                "the server setting idle_in_transaction_session_timeout could not be read: {error}"
            );
            tracing::warn!("{text}");
            IdleTimeoutAtStart::NotRead(text)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    const LIMIT: Duration = Duration::from_secs(60);

    /// What a start logs on the database of `fx` when its sessions have `timeout`.
    async fn logged_with(fx: &TaskSendFixture, timeout: &str) -> IdleTimeoutAtStart {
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
        log_idle_timeout_at_start(&fresh, StatementLog::Off, WakeUpTimeLimit::OfWorker(LIMIT)).await
    }

    #[tokio::test]
    async fn a_start_warns_of_a_timeout_that_is_off_or_not_below_the_wake_up_time_limit() {
        let fx = TaskSendFixture::new().await;
        assert_eq!(
            logged_with(&fx, "0").await,
            IdleTimeoutAtStart::Warned(
                "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): \
                 idle_in_transaction_session_timeout is 0: a frozen client holds its locks. \
                 Fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up \
                 time limit."
                    .to_owned()
            )
        );
        assert_eq!(
            logged_with(&fx, "60s").await,
            IdleTimeoutAtStart::Warned(
                "[PROBLEM] IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT (server): \
                 idle_in_transaction_session_timeout is 60s; the wake-up time limit is 60s. \
                 Fix: Set `idle_in_transaction_session_timeout` of the server below the wake-up \
                 time limit."
                    .to_owned()
            )
        );
    }

    #[tokio::test]
    async fn a_start_logs_nothing_for_a_timeout_below_the_wake_up_time_limit() {
        let fx = TaskSendFixture::new().await;
        assert_eq!(
            logged_with(&fx, "30s").await,
            IdleTimeoutAtStart::NothingToSay
        );
    }
}
